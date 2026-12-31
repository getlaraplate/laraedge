package output

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"

	"github.com/getlaraplate/laraedge/internal/mqttconn"
	"github.com/getlaraplate/laraedge/internal/secrets"
)

const (
	// mqttTimeout bounds a connection, TLS and CONNACK included, and a
	// publish, PUBACK included.
	mqttTimeout = 30 * time.Second
	// mqttKeepAlive is the keepalive of a connection, in seconds.
	mqttKeepAlive = 30
	// mqttCloseTimeout bounds the DISCONNECT of a connection being closed.
	mqttCloseTimeout = 2 * time.Second
	// mqttPublishOverhead is the most bytes of a PUBLISH packet besides topic
	// and body: fixed header 1, remaining length 4, topic length 2, packet id
	// 2, properties length 1.
	mqttPublishOverhead = 10
	// mqttMinBody is the least room for a body a broker must leave: with less,
	// almost every record would be dropped as too large.
	mqttMinBody = 4096
)

// bodyLimiter takes the body limit that follows from the maximum packet size
// of the broker (*Batcher).
type bodyLimiter interface {
	LimitBody(n int) bool
	MaxBody() int
}

// mqttSender is the Sender of an MQTT output: it keeps one MQTT 5 connection
// open between the batches.
type mqttSender struct {
	id       string
	clientID string
	settings mqttconn.Output
	resolver SecretResolver
	limiter  bodyLimiter
	log      *slog.Logger
	// timeout is mqttTimeout; tests shorten it.
	timeout time.Duration

	reloadPending atomic.Bool

	// Owned by the Run goroutine; nil without a connection.
	conn *mqttConn
}

var (
	_ Sender   = (*mqttSender)(nil)
	_ preparer = (*mqttSender)(nil)
)

// mqttConn is an accepted connection to the broker. Its client owns the
// goroutines that read it and keep it alive; close ends them. It does not wait
// for the callbacks of the client that report the end of the connection, each on
// a goroutine of its own: one may still log just after MQTT.Run has returned.
type mqttConn struct {
	raw    net.Conn
	client *paho.Client
	// ended carries the cause of the end of the connection. The client sends
	// it after client.Done is closed, from another goroutine.
	ended chan mqttEnd
}

// end records why the connection ended, without blocking. The first error is
// kept, and a DISCONNECT replaces an error nobody has read yet: a ping that
// fails while the broker hangs up is reported beside it, in any order.
func (c *mqttConn) end(e mqttEnd) {
	for {
		select {
		case c.ended <- e:
			return
		default:
		}

		if e.disconnect == nil {
			return
		}

		select {
		case <-c.ended:
		default:
		}
	}
}

// mqttEnd is why a connection ended: the DISCONNECT of the broker, or an
// error.
type mqttEnd struct {
	disconnect *paho.Disconnect
	err        error
}

// noAuth is the extended authentication of a client that has none. The library
// calls it whenever a broker names a method, asked or not, and panics without
// it.
type noAuth struct{}

func (noAuth) Authenticate(*paho.Auth) *paho.Auth {
	return &paho.Auth{ReasonCode: packets.AuthContinueAuthentication, Properties: &paho.AuthProperties{}}
}

func (noAuth) Authenticated() {}

// quietPinger is the keepalive of the library without the error of a ping cut
// short by the end of the client itself: it would compete with the DISCONNECT
// that ended it for the cause of the end.
type quietPinger struct{ paho.Pinger }

func (p quietPinger) Run(ctx context.Context, conn net.Conn, keepAlive uint16) error {
	err := p.Pinger.Run(ctx, conn, keepAlive)
	if ctx.Err() != nil {
		return nil
	}

	return err
}

// prepare connects to the broker before the next batch is sealed, unless a
// live connection is held; after ReloadCredentials it always connects again.
func (s *mqttSender) prepare(ctx context.Context) (Outcome, bool) {
	if !s.reloadPending.Swap(false) && s.connected() {
		return Outcome{}, true
	}

	return s.connect(ctx)
}

// connected reports whether a connection is held that is not known to have
// ended.
func (s *mqttSender) connected() bool {
	if s.conn == nil {
		return false
	}

	select {
	case <-s.conn.client.Done():
		return false
	default:
		return true
	}
}

// Send publishes b and waits for its PUBACK. A connection lost since prepare
// is replaced once, before publishing. The connection stays open only after an
// answer that leaves no doubt about the next one; otherwise it is closed, so a
// late PUBACK is never taken for the answer to another batch.
func (s *mqttSender) Send(ctx context.Context, b *Batch) Outcome {
	if !s.connected() {
		if out, ok := s.connect(ctx); !ok {
			return out
		}
	}

	// A batch sealed under a larger limit, before this connection.
	if limit := s.limiter.MaxBody(); len(b.Body) > limit {
		return Outcome{Kind: Split, Reason: fmt.Sprintf("the batch is larger than the limit of %d bytes", limit)}
	}

	pctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// The library does not interrupt a blocked write when its context ends. A
	// shutdown takes this path too: the socket closes without a DISCONNECT,
	// which is harmless with no will and a session that expires at once.
	raw := s.conn.raw
	stop := context.AfterFunc(pctx, func() { _ = raw.Close() })
	out, keep := s.publish(pctx, b)
	if expired := !stop(); expired || !keep {
		s.close()
	}

	return out
}

// publish publishes b on the connection held, within ctx, and returns the
// outcome and whether the connection can be used again.
func (s *mqttSender) publish(ctx context.Context, b *Batch) (Outcome, bool) {
	// No property: a broker may copy them into its PUBACK.
	resp, err := s.conn.client.Publish(ctx, &paho.Publish{QoS: 1, Topic: s.settings.Topic, Payload: b.Body})
	if resp != nil {
		// The library returns an error too for a code of 0x80 or more.
		return s.answered(b, resp)
	}

	// The publish fails before the cause of the end of the connection is known.
	var end mqttEnd
	if ctx.Err() == nil {
		select {
		case end = <-s.conn.ended:
		case <-ctx.Done():
		}
	}

	var out Outcome
	switch {
	case end.disconnect != nil:
		out = disconnectOutcome(end.disconnect.ReasonCode)
	case end.err != nil:
		err = end.err
		out = Outcome{Kind: Retry, Reason: "the connection ended before the PUBACK: " + err.Error()}
	case errors.Is(ctx.Err(), context.Canceled):
		// A shutdown, not a failure.
		return Outcome{Kind: Retry}, false
	default:
		out = Outcome{Kind: Retry, Reason: "no PUBACK from the broker within the time limit"}
	}

	// The Loop logs a split.
	if out.Kind != Split {
		s.log.Warn("output: the batch was not confirmed; "+nextStep(out.Kind), "output", s.id, "topic", s.settings.Topic, "seq", b.Seq, "reason", out.Reason, "error", err)
	}

	return out, false
}

// answered logs the PUBACK of b unless it confirms or splits it, which the
// Loop logs, and returns its outcome and whether the connection can be used
// again.
func (s *mqttSender) answered(b *Batch, resp *paho.PublishResponse) (Outcome, bool) {
	out := pubackOutcome(resp.ReasonCode, s.settings.Topic)
	s.brokerText(resp.Properties.ReasonString)

	level, keep := slog.LevelError, false
	switch resp.ReasonCode {
	case packets.PubackSuccess, packets.DisconnectPacketTooLarge:
		return out, true
	case packets.PubackNoMatchingSubscribers, packets.PubackQuotaExceeded:
		level, keep = slog.LevelWarn, true
	case packets.PubackNotAuthorized:
		level = slog.LevelWarn
	}

	s.log.Log(context.Background(), level, "output: the broker did not take the batch; "+nextStep(out.Kind), "output", s.id, "topic", s.settings.Topic, "seq", b.Seq, "reason", out.Reason)

	return out, keep
}

// disconnected records the DISCONNECT of the broker as the end of c. It runs
// on a goroutine of the client, also while no batch is being sent.
func (s *mqttSender) disconnected(c *mqttConn, d *paho.Disconnect) {
	if d.ReasonCode == packets.DisconnectSessionTakenOver {
		s.log.Error("output: another client took over the session; the client id must be unique on the broker", "output", s.id, "client_id", s.clientID)
	} else {
		s.log.Debug("output: the broker ended the connection", "output", s.id, "code", fmt.Sprintf("0x%02X", d.ReasonCode))
	}
	s.brokerText(d.Properties.ReasonString)

	c.end(mqttEnd{disconnect: d})
}

// brokerText logs the words of the broker, which go to the debug level only.
func (s *mqttSender) brokerText(text string) {
	if text != "" {
		s.log.Debug("output: reason given by the broker", "output", s.id, "text", text)
	}
}

// nextStep says in a log what the Loop does after an outcome of kind.
func nextStep(kind OutcomeKind) string {
	if kind == Suspend {
		return "sending suspended"
	}

	return "backing off"
}

// ReloadCredentials makes the next prepare open a new connection, with the
// password and the TLS files read again.
func (s *mqttSender) ReloadCredentials() {
	s.reloadPending.Store(true)
}

// connect closes the connection held, if any, and opens a new one. It reports
// whether the sender is connected, or the outcome that says why not.
func (s *mqttSender) connect(ctx context.Context) (Outcome, bool) {
	s.close()

	password, out, ok := s.resolvePassword(ctx)
	if !ok {
		return out, false
	}

	var tlsConf *tls.Config
	if s.settings.Broker.Scheme == mqttconn.SchemeTLS {
		var err error
		if tlsConf, err = mqttconn.TLSConfig(s.settings.TLS); err != nil {
			reason := tlsFilesReason(err)
			s.log.Warn("output: cannot load the TLS files; sending suspended", "output", s.id, "reason", reason)

			return Outcome{Kind: Suspend, Reason: reason}, false
		}
	}

	cctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	conn, err := dialBroker(cctx, s.settings.Broker.Host, tlsConf)
	if err != nil {
		return s.connectFailed(cctx, err), false
	}

	return s.open(cctx, conn, password)
}

// resolvePassword resolves the password reference; without auth there is none.
// Errors name the reference, never a value.
func (s *mqttSender) resolvePassword(ctx context.Context) (string, Outcome, bool) {
	if s.settings.Auth == nil {
		return "", Outcome{}, true
	}

	password, err := s.resolver.Resolve(ctx, s.settings.Auth.Password)
	if err == nil {
		return password, Outcome{}, true
	}

	if ctx.Err() != nil {
		return "", Outcome{Kind: Retry}, false
	}

	level := slog.LevelWarn
	if errors.Is(err, secrets.ErrUnavailable) {
		level = slog.LevelError
	}

	s.log.Log(ctx, level, "output: cannot resolve the password; sending suspended", "output", s.id, "error", err)

	return "", Outcome{Kind: Suspend, Reason: "password unavailable: " + err.Error()}, false
}

// tlsFilesReason is an error of mqttconn.TLSConfig with the path of the
// output's settings.
func tlsFilesReason(err error) string {
	switch {
	case errors.Is(err, mqttconn.ErrCAFile):
		return "config.tls.ca_file: cannot be read as PEM certificates"
	case errors.Is(err, mqttconn.ErrClientCertificate):
		return "config.tls.cert_file, key_file: cannot be loaded as a certificate and key pair"
	default:
		return "config.tls: cannot be loaded"
	}
}

// dialBroker opens the network connection, with the TLS handshake when conf is
// set.
func dialBroker(ctx context.Context, addr string, conf *tls.Config) (net.Conn, error) {
	if conf == nil {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}

	return (&tls.Dialer{Config: conf}).DialContext(ctx, "tcp", addr)
}

// open performs the MQTT handshake on raw, which it owns from here on, within
// ctx, and holds the connection when the broker accepted it on usable terms.
func (s *mqttSender) open(ctx context.Context, raw net.Conn, password string) (Outcome, bool) {
	c := &mqttConn{raw: raw, ended: make(chan mqttEnd, 1)}
	c.client = paho.NewClient(paho.ClientConfig{
		Conn:        packets.NewThreadSafeConn(raw),
		AuthHandler: noAuth{},
		PingHandler: quietPinger{paho.NewDefaultPinger()},
		// Longer than the limits of the sender, which close the connection.
		PacketTimeout:      2 * s.timeout,
		OnServerDisconnect: func(d *paho.Disconnect) { s.disconnected(c, d) },
		OnClientError:      func(err error) { c.end(mqttEnd{err: err}) },
	})

	packet := &paho.Connect{
		ClientID:   s.clientID,
		CleanStart: true,
		KeepAlive:  mqttKeepAlive,
		Properties: &paho.ConnectProperties{
			// Nothing is ever received: the library allocates a queue of this
			// many packets, 65535 without it.
			ReceiveMaximum: new(uint16(1)),
			// With Properties set, false would ask the broker for no reason
			// strings.
			RequestProblemInfo: true,
		},
	}
	if auth := s.settings.Auth; auth != nil {
		packet.UsernameFlag, packet.Username = true, auth.User
		packet.PasswordFlag, packet.Password = true, []byte(password)
	}

	// The library does not interrupt a blocked write when its context ends.
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	connack, err := c.client.Connect(ctx, packet)
	expired := !stop()

	out, ok := Outcome{}, false
	switch {
	case connack != nil && connack.ReasonCode != packets.ConnackSuccess:
		out = s.refused(connack)
	case expired:
		out = s.connectFailed(ctx, ctx.Err())
	case err != nil:
		out = s.connectFailed(ctx, fmt.Errorf("%w: %w", errNoConnack, err))
	default:
		out, ok = s.accept(connack)
	}

	if ok {
		s.conn = c

		return Outcome{}, true
	}

	// After an error the library has closed the connection itself.
	if err == nil {
		c.close(s.closeTimeout())
	}

	return out, false
}

// connectFailed logs a connection that failed without a CONNACK and returns
// its outcome. ctx is the context of the attempt; its end is the cause of
// whatever err says. A cancelled attempt is a shutdown, not a failure.
func (s *mqttSender) connectFailed(ctx context.Context, err error) Outcome {
	if cause := ctx.Err(); cause != nil {
		err = cause
	}

	if errors.Is(err, context.Canceled) {
		return Outcome{Kind: Retry}
	}

	out := connectErrorOutcome(err, s.settings.TLS != nil && s.settings.TLS.CertFile != "")
	s.log.Warn("output: cannot connect to the broker; backing off", "output", s.id, "reason", out.Reason, "error", err)

	return out
}

// refused logs a CONNACK that refuses the connection and returns its outcome.
// The words of the broker go to the debug level only.
func (s *mqttSender) refused(connack *paho.Connack) Outcome {
	out := connackOutcome(connack.ReasonCode)

	s.log.Warn("output: the broker refused the connection; "+nextStep(out.Kind), "output", s.id, "reason", out.Reason)
	s.brokerText(connack.Properties.ReasonString)

	return out
}

// accept checks what the broker announced in the CONNACK and sets the body
// limit of the next batches. ok false refuses the connection.
func (s *mqttSender) accept(connack *paho.Connack) (Outcome, bool) {
	if qos := connack.Properties.MaximumQoS; qos != nil && *qos == 0 {
		s.log.Error("output: the broker does not accept QoS 1, without which no batch can be confirmed; backing off", "output", s.id)

		return Outcome{Kind: Retry, Reason: "the broker does not accept QoS 1"}, false
	}

	limit := 0
	if size := connack.Properties.MaximumPacketSize; size != nil {
		room := int64(*size) - mqttPublishOverhead - int64(len(s.settings.Topic))
		if room < mqttMinBody {
			s.log.Error("output: the maximum packet size of the broker is too small for a batch; backing off", "output", s.id, "max_packet_size", *size, "min_body", mqttMinBody)

			return Outcome{Kind: Retry, Reason: fmt.Sprintf("the maximum packet size of the broker, %d bytes, is too small", *size)}, false
		}

		limit = int(min(room, math.MaxInt32))
	}

	if s.limiter.LimitBody(limit) {
		s.log.Warn("output: the broker accepts smaller packets than batch.max_body; batches are limited to fit", "output", s.id, "limit", s.limiter.MaxBody())
	}

	return Outcome{}, true
}

// closeTimeout is mqttCloseTimeout, or timeout when a test made it shorter.
func (s *mqttSender) closeTimeout() time.Duration {
	return min(mqttCloseTimeout, s.timeout)
}

// close ends the connection held, if any, with a normal DISCONNECT and waits
// for the goroutines of its client.
func (s *mqttSender) close() {
	if s.conn == nil {
		return
	}

	s.conn.close(s.closeTimeout())
	s.conn = nil
}

// close sends a normal DISCONNECT within timeout, closes the connection and
// waits for the end of the client. The connection may have ended already, so
// the error of the write says nothing.
func (c *mqttConn) close(timeout time.Duration) {
	_ = c.raw.SetWriteDeadline(time.Now().Add(timeout))
	_ = c.client.Disconnect(&paho.Disconnect{ReasonCode: packets.DisconnectNormalDisconnection})
}
