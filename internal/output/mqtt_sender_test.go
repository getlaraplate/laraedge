package output

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"

	"github.com/getlaraplate/laraedge/internal/mqttconn"
	"github.com/getlaraplate/laraedge/internal/mqttconn/mqtttest"
)

// shortTimeout is the time limit of the tests where nobody answers. They
// assert the outcome only, which is the same however late the limit comes.
const shortTimeout = 50 * time.Millisecond

const mqttTestPassword = "s3cr3t-value"

// resolverFunc is a SecretResolver.
type resolverFunc func(ref string) (string, error)

func (f resolverFunc) Resolve(_ context.Context, ref string) (string, error) { return f(ref) }

// syncBuffer is a log sink safe for concurrent use: a DISCONNECT of the broker
// is logged from a goroutine of the client.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// mqttFixture is a sender without a loop, driven by the test goroutine.
type mqttFixture struct {
	*mqttSender
	batcher *Batcher
	logs    *syncBuffer
}

func newMQTTFixture(t *testing.T, scheme, addr string) *mqttFixture {
	t.Helper()

	logs := &syncBuffer{}
	batcher := &Batcher{limits: BatchLimits{MaxSamples: 100, MaxBody: 1 << 20}}
	f := &mqttFixture{
		mqttSender: &mqttSender{
			id:       "out",
			clientID: "client-1",
			settings: mqttconn.Output{
				Broker: &url.URL{Scheme: scheme, Host: addr},
				Topic:  "plant/é/gw",
			},
			resolver: resolverFunc(func(string) (string, error) { return mqttTestPassword, nil }),
			limiter:  batcher,
			log:      slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			timeout:  mqttTimeout,
		},
		batcher: batcher,
		logs:    logs,
	}
	t.Cleanup(f.close)

	return f
}

// logged returns the log lines at level that contain text.
func (f *mqttFixture) logged(level, text string) []string {
	var lines []string
	for line := range strings.Lines(f.logs.String()) {
		if strings.Contains(line, "level="+level) && strings.Contains(line, text) {
			lines = append(lines, line)
		}
	}

	return lines
}

func (f *mqttFixture) mustPrepare(t *testing.T) {
	t.Helper()

	if out, ok := f.prepare(t.Context()); !ok {
		t.Fatalf("prepare: not ready: %+v", out)
	}
}

// mustFail prepares and checks the outcome of a sender that is not ready.
func (f *mqttFixture) mustFail(t *testing.T, kind OutcomeKind, reason string) Outcome {
	t.Helper()

	out, ok := f.prepare(t.Context())
	if ok {
		t.Fatal("prepare: ready")
	}
	if out.Kind != kind || !strings.Contains(out.Reason, reason) || out.Reason == "" {
		t.Fatalf("prepare: %+v, want kind %d and a reason with %q", out, kind, reason)
	}

	return out
}

func answerConnect(a mqtttest.Answer) mqtttest.Script {
	return mqtttest.Script{Connect: func(int, *packets.Connect) mqtttest.Answer { return a }}
}

func connack(code byte, p *packets.Properties) mqtttest.Answer {
	return mqtttest.Answer{Packet: &packets.Connack{ReasonCode: code, Properties: p}}
}

func TestMQTTConnectOutcomes(t *testing.T) {
	tests := []struct {
		name    string
		answer  mqtttest.Answer
		timeout time.Duration
		kind    OutcomeKind
		reason  string
		level   string
	}{
		{name: "bad user name or password", answer: connack(0x86, nil), kind: Suspend, reason: "0x86", level: "WARN"},
		{name: "not authorized", answer: connack(0x87, nil), kind: Suspend, reason: "0x87", level: "WARN"},
		{name: "banned", answer: connack(0x8A, nil), kind: Suspend, reason: "0x8A", level: "WARN"},
		{name: "bad authentication method", answer: connack(0x8C, nil), kind: Suspend, reason: "0x8C", level: "WARN"},
		{name: "unsupported protocol version", answer: connack(0x84, nil), kind: Retry, reason: "MQTT 5", level: "WARN"},
		{name: "3.1.1 refusal", answer: mqtttest.Answer{Raw: []byte{0x20, 0x02, 0x00, 0x01}}, kind: Retry, reason: "MQTT 5", level: "WARN"},
		{name: "3.1.1 code in an MQTT 5 packet", answer: connack(0x01, nil), kind: Retry, reason: "MQTT 5", level: "WARN"},
		{name: "closed before the CONNACK", answer: mqtttest.Answer{Close: true}, kind: Retry, reason: "MQTT 5", level: "WARN"},
		{name: "server unavailable", answer: connack(0x88, nil), kind: Retry, reason: "0x88", level: "WARN"},
		{name: "quota exceeded", answer: connack(0x97, nil), kind: Retry, reason: "0x97", level: "WARN"},
		{name: "no answer", timeout: shortTimeout, kind: Retry, reason: "time limit", level: "WARN"},
		{name: "maximum QoS 0", answer: connack(0, &packets.Properties{MaximumQOS: new(byte(0))}), kind: Retry, reason: "QoS 1", level: "ERROR"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			broker := mqtttest.StartScripted(t, answerConnect(tt.answer))
			f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
			f.settings.Auth = &mqttconn.Auth{User: "agent", Password: "secret://env/PW"}
			if tt.timeout > 0 {
				f.timeout = tt.timeout
			}

			out := f.mustFail(t, tt.kind, tt.reason)
			if strings.Contains(out.Reason, "certificate") {
				t.Errorf("reason %q names a certificate that is not configured", out.Reason)
			}
			if strings.Contains(out.Reason, mqttTestPassword) || strings.Contains(f.logs.String(), mqttTestPassword) {
				t.Error("the password is in the reason or in the logs")
			}
			if f.conn != nil {
				t.Error("the sender kept a refused connection")
			}
			if len(f.logged(tt.level, "output=out")) != 1 {
				t.Errorf("want one %s line, got:\n%s", tt.level, f.logs)
			}
			if tt.timeout == 0 {
				broker.WaitClosed()
			}
		})
	}
}

// closedAddr is an address of this host where nothing listens.
func closedAddr(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	return ln.Addr().String()
}

func TestMQTTConnectNetworkError(t *testing.T) {
	f := newMQTTFixture(t, mqttconn.SchemePlain, closedAddr(t))
	out := f.mustFail(t, Retry, "network error")
	if strings.Contains(out.Reason, "MQTT 5") {
		t.Errorf("reason %q blames the protocol of a broker that was not reached", out.Reason)
	}
}

// TestMQTTBrokerTextOnlyAtDebug: the reason string of the broker reaches the
// debug log and nothing else.
func TestMQTTBrokerTextOnlyAtDebug(t *testing.T) {
	const text = "words-of-the-broker"

	for _, code := range []byte{0x87, 0x88} {
		broker := mqtttest.StartScripted(t, answerConnect(connack(code, &packets.Properties{ReasonString: text})))
		f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())

		out, ok := f.prepare(t.Context())
		if ok || strings.Contains(out.Reason, text) {
			t.Errorf("0x%02X: prepare: %+v, %t", code, out, ok)
		}
		if n := strings.Count(f.logs.String(), text); n != 1 || len(f.logged("DEBUG", text)) != 1 {
			t.Errorf("0x%02X: want the text once, at debug:\n%s", code, f.logs)
		}
	}
}

func TestMQTTConnectPacket(t *testing.T) {
	tests := []struct {
		name string
		auth *mqttconn.Auth
	}{
		{name: "user and password", auth: &mqttconn.Auth{User: "agent", Password: "secret://env/PW"}},
		{name: "anonymous"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := make(chan *packets.Connect, 1)
			broker := mqtttest.StartScripted(t, mqtttest.Script{Connect: func(_ int, p *packets.Connect) mqtttest.Answer {
				got <- p

				return connack(0, nil)
			}})
			f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
			f.settings.Auth = tt.auth
			f.resolver = resolverFunc(func(ref string) (string, error) {
				if ref != "secret://env/PW" {
					return "", fmt.Errorf("unexpected reference %s", ref)
				}

				return mqttTestPassword, nil
			})
			f.mustPrepare(t)

			p := <-got
			if p.ProtocolVersion != 5 || !p.CleanStart || p.KeepAlive != 30 || p.ClientID != "client-1" || p.WillFlag {
				t.Errorf("CONNECT: version %d, clean start %t, keepalive %d, client id %q, will %t", p.ProtocolVersion, p.CleanStart, p.KeepAlive, p.ClientID, p.WillFlag)
			}
			if e := p.Properties.SessionExpiryInterval; e != nil && *e != 0 {
				t.Errorf("session expiry %d, want 0", *e)
			}
			if m := p.Properties.ReceiveMaximum; m == nil || *m != 1 {
				t.Error("the CONNECT does not set the receive maximum to 1")
			}
			// Absent means 1; with 0 the broker may omit its reason strings.
			if i := p.Properties.RequestProblemInfo; i != nil && *i != 1 {
				t.Errorf("request problem information %d, want 1", *i)
			}
			if tt.auth == nil {
				if p.UsernameFlag || p.PasswordFlag {
					t.Error("an anonymous CONNECT carries a user or password flag")
				}

				return
			}
			if !p.UsernameFlag || !p.PasswordFlag || p.Username != "agent" || string(p.Password) != mqttTestPassword {
				t.Error("the CONNECT does not carry the user and the resolved password")
			}
			if strings.Contains(f.logs.String(), mqttTestPassword) {
				t.Error("the password is in the logs")
			}
		})
	}
}

func TestMQTTAuthMethodDoesNotPanic(t *testing.T) {
	t.Run("CONNACK with a method", func(t *testing.T) {
		broker := mqtttest.StartScripted(t, answerConnect(connack(0, &packets.Properties{AuthMethod: "SCRAM"})))
		f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
		f.mustPrepare(t)
	})

	t.Run("AUTH before the CONNACK", func(t *testing.T) {
		auth := &packets.Auth{ReasonCode: packets.AuthContinueAuthentication, Properties: &packets.Properties{AuthMethod: "SCRAM"}}
		broker := mqtttest.StartScripted(t, answerConnect(mqtttest.Answer{Packet: auth, Close: true}))
		f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
		f.mustFail(t, Retry, "MQTT 5")
		broker.WaitClosed()
	})
}

func TestMQTTBodyLimit(t *testing.T) {
	const (
		topicBytes = 11 // "plant/é/gw": é is two bytes
		configured = 1 << 20
	)

	announce := func(m uint32) mqtttest.Answer { return connack(0, &packets.Properties{MaximumPacketSize: &m}) }

	t.Run("announced", func(t *testing.T) {
		tests := []struct {
			name    string
			answer  mqtttest.Answer
			want    int
			lowered bool
		}{
			{"none", connack(0, nil), configured, false},
			{"below the configured limit", announce(100_000), 100_000 - 10 - topicBytes, true},
			{"least room accepted", announce(4096 + 10 + topicBytes), 4096, true},
			{"room of exactly the configured limit", announce(configured + 10 + topicBytes), configured, false},
			{"largest value", announce(math.MaxUint32), configured, false},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				broker := mqtttest.StartScripted(t, answerConnect(tt.answer))
				f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
				f.mustPrepare(t)
				f.mustPrepare(t)

				if got := f.batcher.MaxBody(); got != tt.want {
					t.Errorf("MaxBody() = %d, want %d", got, tt.want)
				}

				want := 0
				if tt.lowered {
					want = 1
				}
				if got := f.logged("WARN", fmt.Sprintf("limit=%d", tt.want)); len(got) != want {
					t.Errorf("%d warnings naming the limit, want %d:\n%s", len(got), want, f.logs)
				}
			})
		}
	})

	t.Run("too small", func(t *testing.T) {
		for _, m := range []uint32{4095 + 10 + topicBytes, 1, 0} {
			broker := mqtttest.StartScripted(t, answerConnect(announce(m)))
			f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
			f.mustFail(t, Retry, "maximum packet size")
			if len(f.logged("ERROR", "output=out")) != 1 {
				t.Errorf("%d: want one error line:\n%s", m, f.logs)
			}
			broker.WaitClosed()
		}
	})

	t.Run("set again at every connection", func(t *testing.T) {
		broker := mqtttest.StartScripted(t, mqtttest.Script{Connect: func(attempt int, _ *packets.Connect) mqtttest.Answer {
			if attempt == 3 {
				return connack(0, nil)
			}

			return announce(100_000)
		}})
		f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
		for range 3 {
			f.ReloadCredentials()
			f.mustPrepare(t)
		}

		if got := f.batcher.MaxBody(); got != configured {
			t.Errorf("MaxBody() = %d after a connection without a limit, want %d", got, configured)
		}
		if got := f.logged("WARN", "limit="); len(got) != 2 {
			t.Errorf("%d warnings, want one for each of the two limited connections:\n%s", len(got), f.logs)
		}
	})
}

func TestMQTTUnresolvedPasswordSuspends(t *testing.T) {
	f := newMQTTFixture(t, mqttconn.SchemePlain, closedAddr(t))
	f.settings.Auth = &mqttconn.Auth{User: "agent", Password: "secret://env/PW"}
	f.resolver = resolverFunc(func(ref string) (string, error) { return "", errors.New(ref + ": not set") })

	// An attempted connection would end in a Retry.
	f.mustFail(t, Suspend, "password")
}

// TestMQTTUnreadableCASuspends covers the client certificate files too.
func TestMQTTUnreadableCASuspends(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.pem")
	tests := []struct {
		name     string
		settings mqttconn.TLS
		reason   string
	}{
		{"CA", mqttconn.TLS{CAFile: missing}, "ca_file"},
		{"client certificate", mqttconn.TLS{CertFile: missing, KeyFile: missing}, "cert_file"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			broker := mqtttest.StartScripted(t, mqtttest.Script{})
			f := newMQTTFixture(t, mqttconn.SchemeTLS, broker.Addr())
			f.settings.TLS = &tt.settings

			// An attempted connection would end in a Retry.
			out := f.mustFail(t, Suspend, tt.reason)
			if strings.Contains(out.Reason, missing) || strings.Contains(f.logs.String(), missing) {
				t.Error("the value of the setting is in the reason or in the logs")
			}
		})
	}
}

func TestMQTTTLS(t *testing.T) {
	broker := mqtttest.Start(t, mqtttest.Options{TLS: true})

	t.Run("trusted CA", func(t *testing.T) {
		f := newMQTTFixture(t, mqttconn.SchemeTLS, broker.Addr())
		f.settings.TLS = &mqttconn.TLS{CAFile: broker.CA()}
		f.mustPrepare(t)
		if n := len(broker.Connects()); n != 1 {
			t.Errorf("%d CONNECT packets, want 1", n)
		}
	})

	t.Run("unknown CA", func(t *testing.T) {
		f := newMQTTFixture(t, mqttconn.SchemeTLS, broker.Addr())
		f.mustFail(t, Retry, "certificate of the broker")
	})
}

// TestMQTTSilentTLSPeer: the time limit covers the TLS handshake too.
func TestMQTTSilentTLSPeer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)

		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		// Ends when the client gives up.
		_, _ = io.Copy(io.Discard, conn)
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-served
	})

	f := newMQTTFixture(t, mqttconn.SchemeTLS, ln.Addr().String())
	f.timeout = shortTimeout
	f.mustFail(t, Retry, "time limit")
}

// testAuthority is a CA that issues certificates for a test.
type testAuthority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestAuthority(t *testing.T) *testAuthority {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}

	return &testAuthority{cert: cert, key: key}
}

func (a *testAuthority) pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(a.cert)

	return pool
}

// issue returns the DER of a certificate for 127.0.0.1 and its key.
func (a *testAuthority) issue(t *testing.T) ([]byte, *ecdsa.PrivateKey) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	if err != nil {
		t.Fatal(err)
	}

	return der, key
}

func writePEM(t *testing.T, name, kind string, der []byte) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}

	return path
}

// TestMQTTRefusedClientCertificate: under TLS 1.3 the broker refuses the
// certificate after the client has finished its handshake, under TLS 1.2 during
// it. Both name the certificate.
func TestMQTTRefusedClientCertificate(t *testing.T) {
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		t.Run(tls.VersionName(version), func(t *testing.T) {
			trusted, other := newTestAuthority(t), newTestAuthority(t)
			serverDER, serverKey := trusted.issue(t)
			clientDER, clientKey := other.issue(t)
			clientKeyDER, err := x509.MarshalECPrivateKey(clientKey)
			if err != nil {
				t.Fatal(err)
			}

			ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
				MinVersion:   version,
				MaxVersion:   version,
				Certificates: []tls.Certificate{{Certificate: [][]byte{serverDER}, PrivateKey: serverKey}},
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    trusted.pool(),
			})
			if err != nil {
				t.Fatal(err)
			}
			refused := make(chan error, 1)
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					refused <- nil

					return
				}
				refused <- conn.(*tls.Conn).Handshake()
				_ = conn.Close()
			}()
			t.Cleanup(func() { _ = ln.Close() })

			f := newMQTTFixture(t, mqttconn.SchemeTLS, ln.Addr().String())
			f.settings.TLS = &mqttconn.TLS{
				CAFile:   writePEM(t, "ca.pem", "CERTIFICATE", trusted.cert.Raw),
				CertFile: writePEM(t, "client.pem", "CERTIFICATE", clientDER),
				KeyFile:  writePEM(t, "client.key", "EC PRIVATE KEY", clientKeyDER),
			}
			f.mustFail(t, Retry, "client certificate")

			if <-refused == nil {
				t.Error("the listener did not refuse the client certificate")
			}
		})
	}
}

func TestMQTTReloadReconnects(t *testing.T) {
	passwords := make(chan string, 2)
	broker := mqtttest.StartScripted(t, mqtttest.Script{Connect: func(_ int, p *packets.Connect) mqtttest.Answer {
		passwords <- string(p.Password)

		return connack(0, nil)
	}})
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	f.settings.Auth = &mqttconn.Auth{User: "agent", Password: "secret://env/PW"}
	current := "first"
	f.resolver = resolverFunc(func(string) (string, error) { return current, nil })

	f.mustPrepare(t)
	current = "second"
	f.mustPrepare(t)
	if n := broker.Connects(); n != 1 {
		t.Fatalf("%d CONNECT packets for two prepare calls, want 1", n)
	}
	first := f.conn

	f.ReloadCredentials()
	f.mustPrepare(t)
	f.mustPrepare(t)
	if n := broker.Connects(); n != 2 {
		t.Fatalf("%d CONNECT packets after a reload, want 2", n)
	}
	if a, b := <-passwords, <-passwords; a != "first" || b != "second" {
		t.Errorf("passwords %q and %q, want first and second", a, b)
	}
	select {
	case <-first.client.Done():
	default:
		t.Error("the first connection is still open")
	}
}

// TestMQTTPrepareReplacesALostConnection: a connection the broker closed
// between two batches is not taken for a live one.
func TestMQTTPrepareReplacesALostConnection(t *testing.T) {
	broker := mqtttest.StartScripted(t, mqtttest.Script{Connect: func(attempt int, _ *packets.Connect) mqtttest.Answer {
		a := connack(0, nil)
		a.Close = attempt == 1

		return a
	}})
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	f.mustPrepare(t)
	<-f.conn.client.Done()

	f.mustPrepare(t)
	if n := broker.Connects(); n != 2 {
		t.Errorf("%d CONNECT packets, want 2", n)
	}
}

// TestMQTTConnectionEndCause: the DISCONNECT of the broker is kept for the
// sender, also when a ping fails at the same moment.
func TestMQTTConnectionEndCause(t *testing.T) {
	broker := mqtttest.StartScripted(t, mqtttest.Script{})
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	f.mustPrepare(t)

	broker.Send(&packets.Disconnect{ReasonCode: packets.DisconnectSessionTakenOver})
	end := <-f.conn.ended
	for end.disconnect == nil {
		end = <-f.conn.ended
	}
	if end.disconnect.ReasonCode != packets.DisconnectSessionTakenOver {
		t.Errorf("DISCONNECT 0x%02X, want 0x8E", end.disconnect.ReasonCode)
	}
}

func TestMQTTDisconnectReplacesAnError(t *testing.T) {
	failure, taken := mqttEnd{err: errors.New("ping")}, mqttEnd{disconnect: &paho.Disconnect{}}
	for _, order := range [][]mqttEnd{{failure, taken}, {taken, failure}} {
		c := &mqttConn{ended: make(chan mqttEnd, 1)}
		for _, e := range order {
			c.end(e)
		}
		if got := <-c.ended; got.disconnect == nil {
			t.Errorf("end %+v, want the DISCONNECT", got)
		}
	}
}

func TestMQTTCancelledConnect(t *testing.T) {
	arrived := make(chan struct{})
	broker := mqtttest.StartScripted(t, mqtttest.Script{Connect: func(int, *packets.Connect) mqtttest.Answer {
		close(arrived)

		return mqtttest.Answer{}
	}})
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-arrived
		cancel()
	}()

	if out, ok := f.prepare(ctx); ok || out != (Outcome{Kind: Retry}) {
		t.Errorf("prepare: %+v, %t, want a Retry without a reason", out, ok)
	}
	broker.WaitClosed()
	if f.logs.String() != "" {
		t.Errorf("a cancelled connect logged:\n%s", f.logs)
	}
}

// acceptConnect answers the CONNECT read from conn with p and reads nothing
// more.
func acceptConnect(conn net.Conn, p *packets.Properties) error {
	if _, err := packets.ReadPacket(conn); err != nil {
		return err
	}
	_, err := (&packets.Connack{Properties: p}).WriteTo(conn)

	return err
}

// TestMQTTStalledPeer: a peer that reads nothing blocks a write, which the
// library does not interrupt. A pipe has no buffer, so the first write blocks.
// Once connected, no keepalive: a failed ping would end the write too.
func TestMQTTStalledPeer(t *testing.T) {
	t.Run("while connecting", func(t *testing.T) {
		client, server := net.Pipe()
		defer server.Close()
		f := newMQTTFixture(t, mqttconn.SchemePlain, "unused")
		ctx, cancel := context.WithTimeout(t.Context(), shortTimeout)
		defer cancel()

		if out, ok := f.open(ctx, client, ""); ok || out.Kind != Retry || !strings.Contains(out.Reason, "time limit") {
			t.Errorf("open: %+v, %t, want a Retry for the time limit", out, ok)
		}
	})

	t.Run("while publishing", func(t *testing.T) {
		client, server := net.Pipe()
		defer server.Close()
		answered := make(chan error, 1)
		go func() { answered <- acceptConnect(server, &packets.Properties{ServerKeepAlive: new(uint16(0))}) }()
		f := newMQTTFixture(t, mqttconn.SchemePlain, "unused")
		if out, ok := f.open(t.Context(), client, ""); !ok {
			t.Fatalf("open: %+v", out)
		}
		if err := <-answered; err != nil {
			t.Fatal(err)
		}

		f.timeout = shortTimeout
		out := f.Send(t.Context(), testBatch(10))
		if out.Kind != Retry || !strings.Contains(out.Reason, "time limit") {
			t.Errorf("Send: %+v, want a Retry for the time limit", out)
		}
		if f.conn != nil {
			t.Error("the connection is kept after an unanswered publish")
		}
	})

	t.Run("while closing", func(t *testing.T) {
		client, server := net.Pipe()
		defer server.Close()
		answered := make(chan error, 1)
		go func() { answered <- acceptConnect(server, &packets.Properties{ServerKeepAlive: new(uint16(0))}) }()
		f := newMQTTFixture(t, mqttconn.SchemePlain, "unused")
		if out, ok := f.open(t.Context(), client, ""); !ok {
			t.Fatalf("open: %+v", out)
		}
		if err := <-answered; err != nil {
			t.Fatal(err)
		}

		f.timeout = shortTimeout
		f.close()
		if f.conn != nil {
			t.Error("the connection is kept after close")
		}
	})
}

func TestMQTTCloseWithoutConnection(t *testing.T) {
	f := newMQTTFixture(t, mqttconn.SchemePlain, "unused")
	f.close()
	f.close()
}

// TestMQTTCloseSendsADisconnect has no keepalive: the library pings right after
// connecting, and an answer that finds the socket closed can reset the
// connection and discard the DISCONNECT.
func TestMQTTCloseSendsADisconnect(t *testing.T) {
	broker := mqtttest.StartScripted(t, answerConnect(connack(0, &packets.Properties{ServerKeepAlive: new(uint16(0))})))
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	f.mustPrepare(t)
	f.close()
	broker.WaitClosed()

	if got := broker.Disconnects(); len(got) != 1 || got[0] != packets.DisconnectNormalDisconnection {
		t.Errorf("DISCONNECT reason codes %v, want one normal", got)
	}
}

const (
	mqttTestPayload = "payload-marker"
	mqttBrokerText  = "words-of-the-broker"
)

// testBatch is a batch whose body starts with mqttTestPayload and has size
// bytes, or is that text alone when it is longer.
func testBatch(size int) *Batch {
	body := []byte(mqttTestPayload)
	if n := size - len(body); n > 0 {
		body = append(body, bytes.Repeat([]byte("x"), n)...)
	}

	return &Batch{MessageID: "message-1", Seq: 7, Body: body}
}

// mustSend publishes b and checks the outcome.
func (f *mqttFixture) mustSend(t *testing.T, b *Batch, kind OutcomeKind, reason string) {
	t.Helper()

	out := f.Send(t.Context(), b)
	if out.Kind != kind || !strings.Contains(out.Reason, reason) || (out.Reason == "") != (kind == Confirmed) {
		t.Fatalf("Send: %+v, want kind %d and a reason with %q\n%s", out, kind, reason, f.logs)
	}
	if out.Status != 0 {
		t.Errorf("status %d, want none", out.Status)
	}
	for _, secret := range []string{mqttTestPayload, mqttTestPassword} {
		if strings.Contains(out.Reason, secret) || strings.Contains(f.logs.String(), secret) {
			t.Errorf("%q is in the reason or in the logs", secret)
		}
	}
	if strings.Contains(out.Reason, mqttBrokerText) || strings.Count(f.logs.String(), mqttBrokerText) != len(f.logged("DEBUG", mqttBrokerText)) {
		t.Errorf("the words of the broker are in %q or above the debug level:\n%s", out.Reason, f.logs)
	}
}

// problems is how many lines are at warn or above.
func (f *mqttFixture) problems() int {
	return len(f.logged("WARN", "")) + len(f.logged("ERROR", ""))
}

// answerPublish answers the first PUBLISH with a, made from its packet id, and
// accepts the others.
func answerPublish(a func(id uint16) mqtttest.Answer) mqtttest.Script {
	return mqtttest.Script{Publish: func(attempt int, p *packets.Publish) mqtttest.Answer {
		if attempt == 1 {
			return a(p.PacketID)
		}

		return mqtttest.Answer{Packet: &packets.Puback{PacketID: p.PacketID}}
	}}
}

func TestMQTTPublishOutcomes(t *testing.T) {
	puback := func(code byte) func(uint16) mqtttest.Answer {
		return func(id uint16) mqtttest.Answer {
			return mqtttest.Answer{Packet: &packets.Puback{PacketID: id, ReasonCode: code, Properties: &packets.Properties{ReasonString: mqttBrokerText}}}
		}
	}

	tests := []struct {
		name    string
		answer  func(id uint16) mqtttest.Answer
		timeout time.Duration
		kind    OutcomeKind
		reason  string
		open    bool
		level   string // of the one line logged; empty for none
	}{
		{name: "success", answer: puback(0x00), kind: Confirmed, open: true},
		{name: "no matching subscribers", answer: puback(0x10), kind: Retry, reason: "no bridge is subscribed", open: true, level: "WARN"},
		{name: "not authorized", answer: puback(0x87), kind: Suspend, reason: "plant/é/gw", level: "WARN"},
		{name: "packet too large", answer: puback(0x95), kind: Split, reason: "0x95", open: true},
		{name: "quota exceeded", answer: puback(0x97), kind: Retry, reason: "0x97", open: true, level: "WARN"},
		{name: "topic name invalid", answer: puback(0x90), kind: Retry, reason: "0x90", level: "ERROR"},
		{name: "payload format invalid", answer: puback(0x99), kind: Retry, reason: "0x99", level: "ERROR"},
		{name: "implementation specific error", answer: puback(0x83), kind: Retry, reason: "0x83", level: "ERROR"},
		{name: "code that is no PUBACK code", answer: puback(0x01), kind: Retry, reason: "0x01", level: "ERROR"},
		{name: "no answer", answer: func(uint16) mqtttest.Answer { return mqtttest.Answer{} }, timeout: shortTimeout, kind: Retry, reason: "time limit", level: "WARN"},
		{name: "dropped connection", answer: func(uint16) mqtttest.Answer { return mqtttest.Answer{Close: true} }, kind: Retry, reason: "connection ended", level: "WARN"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			broker := mqtttest.StartScripted(t, answerPublish(tt.answer))
			f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
			f.settings.Auth = &mqttconn.Auth{User: "agent", Password: "secret://env/PW"}
			f.mustPrepare(t)
			if tt.timeout > 0 {
				f.timeout = tt.timeout
			}

			f.mustSend(t, testBatch(100), tt.kind, tt.reason)

			lines := 0
			if tt.level != "" {
				lines = 1
				if len(f.logged(tt.level, "seq=7")) != 1 {
					t.Errorf("want a %s line naming the batch:\n%s", tt.level, f.logs)
				}
			}
			if got := f.problems(); got != lines {
				t.Errorf("%d lines at warn or above, want %d:\n%s", got, lines, f.logs)
			}

			if (f.conn != nil) != tt.open {
				t.Fatalf("connection held: %t, want %t", f.conn != nil, tt.open)
			}
			if !tt.open {
				broker.WaitClosed()

				return
			}
			f.mustSend(t, testBatch(100), Confirmed, "")
			if n := broker.Connects(); n != 1 {
				t.Errorf("%d CONNECT packets, want the connection reused", n)
			}
		})
	}
}

// TestMQTTReceiveMaximumZero: a broker that leaves no room for a publish, a
// protocol error, ends in the time limit.
func TestMQTTReceiveMaximumZero(t *testing.T) {
	broker := mqtttest.StartScripted(t, answerConnect(connack(0, &packets.Properties{ReceiveMaximum: new(uint16(0))})))
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	f.mustPrepare(t)
	f.timeout = shortTimeout

	f.mustSend(t, testBatch(100), Retry, "time limit")
	broker.WaitClosed()
	if n := len(broker.Bodies()); f.conn != nil || n != 0 {
		t.Errorf("connection held: %t, %d publishes; want neither", f.conn != nil, n)
	}
}

// TestMQTTDisconnectWhilePublishing repeats each case: the publish fails
// before the cause arrives, from another goroutine.
func TestMQTTDisconnectWhilePublishing(t *testing.T) {
	tests := []struct {
		code   byte
		kind   OutcomeKind
		errors int
	}{
		{0x87, Suspend, 0},
		{0x95, Split, 0},
		{0x8B, Retry, 0},
		{0x8E, Retry, 1},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("0x%02X", tt.code), func(t *testing.T) {
			for range 50 {
				broker := mqtttest.StartScripted(t, answerPublish(func(uint16) mqtttest.Answer {
					return mqtttest.Answer{
						Packet: &packets.Disconnect{ReasonCode: tt.code, Properties: &packets.Properties{ReasonString: mqttBrokerText}},
						Close:  true,
					}
				}))
				f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
				f.mustPrepare(t)

				f.mustSend(t, testBatch(100), tt.kind, fmt.Sprintf("0x%02X", tt.code))
				if f.conn != nil {
					t.Fatal("the sender kept an ended connection")
				}
				if n := len(f.logged("ERROR", "client_id=client-1")); n != tt.errors || len(f.logged("ERROR", "")) != tt.errors {
					t.Fatalf("%d errors naming the client id, want %d and no other:\n%s", n, tt.errors, f.logs)
				}
			}
		})
	}
}

func TestMQTTPublishPacket(t *testing.T) {
	got := make(chan *packets.Publish, 1)
	broker := mqtttest.StartScripted(t, mqtttest.Script{Publish: func(_ int, p *packets.Publish) mqtttest.Answer {
		got <- p

		return mqtttest.Answer{Packet: &packets.Puback{PacketID: p.PacketID}}
	}})
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	b := testBatch(100)
	f.mustPrepare(t)
	f.mustSend(t, b, Confirmed, "")

	p := <-got
	if p.QoS != 1 || p.Retain || p.Duplicate || p.Topic != "plant/é/gw" {
		t.Errorf("PUBLISH: QoS %d, retain %t, duplicate %t, topic %q", p.QoS, p.Retain, p.Duplicate, p.Topic)
	}
	if p.Properties != nil && !reflect.DeepEqual(p.Properties, &packets.Properties{}) {
		t.Errorf("the PUBLISH carries properties: %+v", p.Properties)
	}
	if !bytes.Equal(p.Payload, b.Body) {
		t.Error("the payload is not the body of the batch")
	}
}

func TestMQTTBodyAtTheLimit(t *testing.T) {
	const announced = 5000

	wire := make(chan int64, 1)
	broker := mqtttest.StartScripted(t, mqtttest.Script{
		Connect: func(int, *packets.Connect) mqtttest.Answer {
			return connack(0, &packets.Properties{MaximumPacketSize: new(uint32(announced))})
		},
		Publish: func(_ int, p *packets.Publish) mqtttest.Answer {
			n, _ := p.WriteTo(io.Discard)
			wire <- n

			return mqtttest.Answer{Packet: &packets.Puback{PacketID: p.PacketID}}
		},
	})
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	f.mustPrepare(t)
	limit := f.batcher.MaxBody()

	f.mustSend(t, testBatch(limit), Confirmed, "")
	if n := <-wire; n <= int64(limit) || n > announced {
		t.Errorf("a packet of %d bytes for a body of %d, announced %d", n, limit, announced)
	}

	f.mustSend(t, testBatch(limit+1), Split, fmt.Sprint(limit))
	f.mustSend(t, testBatch(limit), Confirmed, "")
	if n := len(broker.Bodies()); n != 2 {
		t.Errorf("%d publishes, want only the two that fit", n)
	}
	if n := broker.Connects(); n != 1 {
		t.Errorf("%d CONNECT packets, want the connection kept", n)
	}
}

// TestMQTTIdleConnectionLost: a connection lost between prepare and Send is
// replaced within the same Send, on the terms of the new one.
func TestMQTTIdleConnectionLost(t *testing.T) {
	tests := []struct {
		name   string
		second mqtttest.Answer
		kind   OutcomeKind
		reason string
		bodies int
	}{
		{"accepted", connack(0, nil), Confirmed, "", 1},
		{"refused", connack(0x87, nil), Suspend, "CONNACK 0x87", 0},
		{"smaller limit", connack(0, &packets.Properties{MaximumPacketSize: new(uint32(5000))}), Split, "larger", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			broker := mqtttest.StartScripted(t, mqtttest.Script{Connect: func(attempt int, _ *packets.Connect) mqtttest.Answer {
				if attempt == 1 {
					a := connack(0, nil)
					a.Close = true

					return a
				}

				return tt.second
			}})
			f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
			f.mustPrepare(t)
			<-f.conn.client.Done()

			f.mustSend(t, testBatch(6000), tt.kind, tt.reason)
			if n := broker.Connects(); n != 2 {
				t.Errorf("%d CONNECT packets, want 2", n)
			}
			if n := len(broker.Bodies()); n != tt.bodies {
				t.Errorf("%d publishes, want %d", n, tt.bodies)
			}
			if tt.kind == Confirmed && f.problems() != 0 {
				t.Errorf("an idle connection replaced is no problem to log:\n%s", f.logs)
			}
		})
	}
}

func TestMQTTTakenOverWhileIdle(t *testing.T) {
	broker := mqtttest.StartScripted(t, mqtttest.Script{})
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	f.mustPrepare(t)

	broker.Send(&packets.Disconnect{ReasonCode: packets.DisconnectSessionTakenOver})
	for end := (mqttEnd{}); end.disconnect == nil; {
		end = <-f.conn.ended
	}
	if n := len(f.logged("ERROR", "client_id=client-1")); n != 1 {
		t.Errorf("%d errors naming the client id, want 1:\n%s", n, f.logs)
	}

	f.mustSend(t, testBatch(100), Confirmed, "")
	if n := f.problems(); n != 1 {
		t.Errorf("%d lines at warn or above, want only the error:\n%s", n, f.logs)
	}
}

func TestMQTTCancelledPublish(t *testing.T) {
	arrived := make(chan struct{})
	broker := mqtttest.StartScripted(t, answerPublish(func(uint16) mqtttest.Answer {
		close(arrived)

		return mqtttest.Answer{}
	}))
	f := newMQTTFixture(t, mqttconn.SchemePlain, broker.Addr())
	f.mustPrepare(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-arrived
		cancel()
	}()

	if out := f.Send(ctx, testBatch(100)); out != (Outcome{Kind: Retry}) {
		t.Errorf("Send: %+v, want a Retry without a reason", out)
	}
	broker.WaitClosed()
	if f.conn != nil || f.problems() != 0 {
		t.Errorf("connection held: %t, logs:\n%s", f.conn != nil, f.logs)
	}
}

// failingPinger is a keepalive that fails, after before.
type failingPinger struct {
	paho.Pinger
	before func()
}

func (p failingPinger) Run(context.Context, net.Conn, uint16) error {
	p.before()

	return errors.New("ping")
}

// TestMQTTPingCutShortIsNoCause: a ping that fails because the client has
// ended reports nothing, any other failure is reported.
func TestMQTTPingCutShortIsNoCause(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	if err := (quietPinger{failingPinger{before: func() {}}}).Run(ctx, nil, mqttKeepAlive); err == nil {
		t.Error("Run() = nil for a failed ping")
	}
	if err := (quietPinger{failingPinger{before: cancel}}).Run(ctx, nil, mqttKeepAlive); err != nil {
		t.Errorf("Run() = %v after the end of the client, want nil", err)
	}
}
