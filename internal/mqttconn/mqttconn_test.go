package mqttconn_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/getlaraplate/laraedge/internal/mqttconn"
	"github.com/getlaraplate/laraedge/internal/mqttconn/mqtttest"
)

// prefixes are the document paths the parsers are called with: the input's
// connection and an output's config.
var prefixes = []string{"connection.", "outputs.0.config."}

func TestParseBrokerNamesThePrefix(t *testing.T) {
	const shape = "broker: want mqtt://<host>[:<port>] or mqtts://<host>[:<port>]"
	tests := []struct {
		name    string
		fields  string
		want    string
		wantErr string
	}{
		{name: "missing", fields: `{}`, wantErr: "broker: required"},
		{name: "not a string", fields: `{"broker":null}`, wantErr: "broker: must be a string"},
		{name: "wrong scheme", fields: `{"broker":"http://b"}`, wantErr: shape},
		{name: "port zero", fields: `{"broker":"mqtt://b:0"}`, wantErr: shape},
		{name: "port too large", fields: `{"broker":"mqtt://b:65536"}`, wantErr: shape},
		{name: "credentials", fields: `{"broker":"mqtt://u:p@b"}`, wantErr: "broker: must not contain credentials"},
		{name: "path", fields: `{"broker":"mqtt://b/x"}`, wantErr: "broker: must not contain a path or query"},
		{name: "empty port", fields: `{"broker":"mqtt://b:"}`, wantErr: "broker: empty port"},
		{name: "default TLS port", fields: `{"broker":"mqtts://b"}`, want: "b:8883"},
		{name: "default plain port", fields: `{"broker":"mqtt://[::1]"}`, want: "[::1]:1883"},
		{name: "explicit port", fields: `{"broker":"mqtt://b:2000"}`, want: "b:2000"},
	}
	for _, prefix := range prefixes {
		for _, tt := range tests {
			t.Run(prefix+tt.name, func(t *testing.T) {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal([]byte(tt.fields), &fields); err != nil {
					t.Fatal(err)
				}
				u, err := mqttconn.ParseBroker(fields, prefix)
				if tt.wantErr != "" {
					assertError(t, err, prefix+tt.wantErr)
					return
				}
				if err != nil {
					t.Fatalf("ParseBroker: %v", err)
				}
				if u.Host != tt.want {
					t.Errorf("host = %q, want %q", u.Host, tt.want)
				}
			})
		}
	}
}

func TestParseAuthNamesThePrefix(t *testing.T) {
	const shape = `auth: want "anonymous" or {user, password}`
	tests := []struct {
		name    string
		raw     string
		want    *mqttconn.Auth
		wantErr string
	}{
		{name: "anonymous", raw: `"anonymous"`},
		{name: "identity", raw: `{"user":"u","password":"secret://p"}`, want: &mqttconn.Auth{User: "u", Password: "secret://p"}},
		{name: "wrong shape", raw: `1`, wantErr: shape},
		{name: "unknown key", raw: `{"token":"x"}`, wantErr: "auth.token: unknown field"},
		{name: "no user", raw: `{"password":"secret://p"}`, wantErr: "auth.user: required"},
		{name: "no password", raw: `{"user":"u"}`, wantErr: "auth.password: required"},
		{name: "plain password", raw: `{"user":"u","password":"hunter2"}`, wantErr: "auth.password: must be a secret:// reference"},
	}
	for _, prefix := range prefixes {
		for _, tt := range tests {
			t.Run(prefix+tt.name, func(t *testing.T) {
				got, err := mqttconn.ParseAuth(json.RawMessage(tt.raw), prefix)
				if tt.wantErr != "" {
					assertError(t, err, prefix+tt.wantErr)
					return
				}
				if err != nil {
					t.Fatalf("ParseAuth: %v", err)
				}
				if fmt.Sprint(got) != fmt.Sprint(tt.want) {
					t.Errorf("auth = %v, want %v", got, tt.want)
				}
			})
		}
	}
}

func TestParseTLSNamesThePrefix(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    mqttconn.TLS
		wantErr string
	}{
		{name: "all", raw: `{"ca_file":"a","cert_file":"b","key_file":"c","server_name":"d"}`,
			want: mqttconn.TLS{CAFile: "a", CertFile: "b", KeyFile: "c", ServerName: "d"}},
		{name: "not an object", raw: `[]`, wantErr: "tls: must be an object"},
		{name: "cert alone", raw: `{"cert_file":"b"}`, wantErr: "tls.cert_file: needs key_file"},
		{name: "key alone", raw: `{"key_file":"c"}`, wantErr: "tls.key_file: needs cert_file"},
		{name: "not a string", raw: `{"ca_file":1}`, wantErr: "tls.ca_file: must be a string"},
		{name: "unknown key", raw: `{"insecure":true}`, wantErr: "tls.insecure: unknown field"},
	}
	for _, prefix := range prefixes {
		for _, tt := range tests {
			t.Run(prefix+tt.name, func(t *testing.T) {
				got, err := mqttconn.ParseTLS(json.RawMessage(tt.raw), prefix)
				if tt.wantErr != "" {
					assertError(t, err, prefix+tt.wantErr)
					return
				}
				if err != nil {
					t.Fatalf("ParseTLS: %v", err)
				}
				if *got != tt.want {
					t.Errorf("tls = %+v, want %+v", *got, tt.want)
				}
			})
		}
	}
}

func TestTLSConfig(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.pem")
	notPEM := filepath.Join(t.TempDir(), "not.pem")
	if err := os.WriteFile(notPEM, []byte("text"), 0o600); err != nil {
		t.Fatal(err)
	}
	ca := mqtttest.Start(t, mqtttest.Options{TLS: true}).CA()
	certFile, keyFile, certDER := clientPair(t)

	tests := []struct {
		name     string
		settings *mqttconn.TLS
		wantErr  error
	}{
		{name: "system defaults"},
		{name: "empty", settings: &mqttconn.TLS{}},
		{name: "CA file and server name", settings: &mqttconn.TLS{CAFile: ca, ServerName: "broker"}},
		{name: "client certificate", settings: &mqttconn.TLS{CertFile: certFile, KeyFile: keyFile}},
		{name: "missing CA file", settings: &mqttconn.TLS{CAFile: missing}, wantErr: mqttconn.ErrCAFile},
		{name: "CA file without a certificate", settings: &mqttconn.TLS{CAFile: notPEM}, wantErr: mqttconn.ErrCAFile},
		{name: "missing client certificate", settings: &mqttconn.TLS{CertFile: missing, KeyFile: missing}, wantErr: mqttconn.ErrClientCertificate},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := mqttconn.TLSConfig(tt.settings)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}
			if conf.MinVersion != tls.VersionTLS12 || conf.InsecureSkipVerify {
				t.Errorf("MinVersion = %x, InsecureSkipVerify = %v", conf.MinVersion, conf.InsecureSkipVerify)
			}
			if tt.settings != nil && conf.ServerName != tt.settings.ServerName {
				t.Errorf("ServerName = %q", conf.ServerName)
			}
			if wantPool := tt.settings != nil && tt.settings.CAFile != ""; wantPool != (conf.RootCAs != nil) {
				t.Errorf("RootCAs set = %v, want %v", conf.RootCAs != nil, wantPool)
			}
			if tt.settings == nil || tt.settings.CertFile == "" {
				if len(conf.Certificates) != 0 {
					t.Errorf("%d client certificates, want none", len(conf.Certificates))
				}

				return
			}
			if len(conf.Certificates) != 1 || len(conf.Certificates[0].Certificate) != 1 || !bytes.Equal(conf.Certificates[0].Certificate[0], certDER) || conf.Certificates[0].PrivateKey == nil {
				t.Error("Certificates does not hold the client certificate and its key")
			}
		})
	}
}

// clientPair writes a self-signed certificate and its key as PEM files and
// returns their paths and the DER of the certificate.
func clientPair(t *testing.T) (certFile, keyFile string, der []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	if der, err = x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key); err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "client.pem"), filepath.Join(dir, "client.key")
	for path, block := range map[string]*pem.Block{
		certFile: {Type: "CERTIFICATE", Bytes: der},
		keyFile:  {Type: "EC PRIVATE KEY", Bytes: keyDER},
	} {
		if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	return certFile, keyFile, der
}

func TestIsVerificationError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "verification", err: &tls.CertificateVerificationError{Err: errors.New("x")}, want: true},
		{name: "unknown authority", err: x509.UnknownAuthorityError{}, want: true},
		{name: "hostname", err: x509.HostnameError{}, want: true},
		{name: "invalid", err: x509.CertificateInvalidError{}, want: true},
		{name: "wrapped", err: fmt.Errorf("dial: %w", x509.UnknownAuthorityError{}), want: true},
		{name: "other", err: errors.New("x")},
		{name: "nil"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mqttconn.IsVerificationError(tt.err); got != tt.want {
				t.Errorf("IsVerificationError = %v, want %v", got, tt.want)
			}
		})
	}
}

func assertError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || err.Error() != want {
		t.Errorf("error = %v, want %q", err, want)
	}
}
