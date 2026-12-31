// Package mqttconn holds the settings of a connection to an MQTT broker that
// the mqtt input and the laraplate-mqtt output share: the broker URL, the auth
// and tls objects and the TLS configuration.
//
// The parsers take the path prefix of the object holding the field, such as
// "connection." or "outputs.0.config.". Every error is a fixed message: it
// names the field, never the value, so a broker address, a user name or a
// rejected setting cannot reach a log.
package mqttconn

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/getlaraplate/laraedge/internal/docrules"
)

// Schemes of the broker URL and their default ports.
const (
	// SchemePlain is a TCP connection without TLS.
	SchemePlain = "mqtt"
	// SchemeTLS is a TCP connection with TLS.
	SchemeTLS = "mqtts"
	// DefaultPortPlain is the port of SchemePlain without an explicit one.
	DefaultPortPlain = "1883"
	// DefaultPortTLS is the port of SchemeTLS without an explicit one.
	DefaultPortTLS = "8883"
	// SecretScheme starts the reference of a secret.
	SecretScheme = "secret://"
)

// Auth is a user name identity.
type Auth struct {
	// User is the user name.
	User string
	// Password is the secret:// reference: it is resolved at every connect,
	// the value never passes through the configuration.
	Password string
}

// TLS holds the TLS settings of an mqtts:// connection.
type TLS struct {
	// CAFile is a PEM file of trusted authorities; empty: the system pool.
	CAFile string
	// CertFile and KeyFile are the client certificate and key (mutual TLS),
	// both set or both empty.
	CertFile string
	KeyFile  string
	// ServerName overrides the name the server certificate is checked for.
	ServerName string
}

// Errors of TLSConfig. A caller reports them with the path of its own settings.
var (
	ErrCAFile            = errors.New("mqttconn: tls.ca_file: cannot be read as PEM certificates")
	ErrClientCertificate = errors.New("mqttconn: tls.cert_file, key_file: cannot be loaded as a certificate and key pair")
)

var (
	authFields = []string{"user", "password"}
	tlsFields  = []string{"ca_file", "cert_file", "key_file", "server_name"}
)

// ParseBroker decodes the `broker` field, required, and fills in the default
// port when the URL has none; a colon without a port (mqtt://b:) is refused.
func ParseBroker(fields map[string]json.RawMessage, prefix string) (*url.URL, error) {
	name := prefix + "broker"
	shape := name + ": want mqtt://<host>[:<port>] or mqtts://<host>[:<port>]"

	var text string
	if err := StringField(fields, name, "broker", &text); err != nil {
		return nil, err
	}
	if text == "" {
		return nil, errors.New(name + ": required")
	}
	u, err := url.Parse(text)
	if err != nil || (u.Scheme != SchemePlain && u.Scheme != SchemeTLS) || u.Hostname() == "" || u.Opaque != "" {
		return nil, errors.New(shape)
	}
	if u.User != nil {
		return nil, errors.New(name + ": must not contain credentials")
	}
	if u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsAny(text, "?#") {
		return nil, errors.New(name + ": must not contain a path or query")
	}
	if strings.HasSuffix(u.Host, ":") {
		return nil, errors.New(name + ": empty port")
	}
	port := u.Port()
	switch {
	case port == "" && u.Scheme == SchemeTLS:
		port = DefaultPortTLS
	case port == "":
		port = DefaultPortPlain
	default:
		// ParseUint accepts any number of leading zeros: the length keeps a
		// long zero-padded port refused.
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 || len(port) > 10 {
			return nil, errors.New(shape)
		}
	}
	u.Host = net.JoinHostPort(u.Hostname(), port)

	return u, nil
}

// ParseTLS decodes a `tls` object of file paths and a server name. A client
// certificate needs its key and the other way round. There is no option to
// skip the verification of the server certificate.
func ParseTLS(raw json.RawMessage, prefix string) (*TLS, error) {
	name := prefix + "tls"
	fields, err := ObjectFields(raw, name)
	if err != nil {
		return nil, err
	}
	for _, key := range SortedKeys(fields) {
		if !slices.Contains(tlsFields, key) {
			return nil, docrules.UnknownKey(name+".", key)
		}
	}
	var t TLS
	for _, f := range []struct {
		key string
		dst *string
	}{{"ca_file", &t.CAFile}, {"cert_file", &t.CertFile}, {"key_file", &t.KeyFile}, {"server_name", &t.ServerName}} {
		if err := StringField(fields, name+"."+f.key, f.key, f.dst); err != nil {
			return nil, err
		}
	}
	switch {
	case t.CertFile != "" && t.KeyFile == "":
		return nil, errors.New(name + ".cert_file: needs key_file")
	case t.KeyFile != "" && t.CertFile == "":
		return nil, errors.New(name + ".key_file: needs cert_file")
	}

	return &t, nil
}

// ParseAuth decodes an `auth` value: the string "anonymous" (nil result), or an
// object holding a user and the secret:// reference of its password.
func ParseAuth(raw json.RawMessage, prefix string) (*Auth, error) {
	name := prefix + "auth"
	shape := name + `: want "anonymous" or {user, password}`

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New(shape)
	}
	switch trimmed[0] {
	case '"':
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil || text != "anonymous" {
			return nil, errors.New(shape)
		}

		return nil, nil
	case '{':
	default:
		return nil, errors.New(shape)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil || fields == nil {
		return nil, errors.New(shape)
	}
	for _, key := range SortedKeys(fields) {
		if !slices.Contains(authFields, key) {
			return nil, docrules.UnknownKey(name+".", key)
		}
	}
	var a Auth
	if err := StringField(fields, name+".user", "user", &a.User); err != nil {
		return nil, err
	}
	if a.User == "" {
		return nil, errors.New(name + ".user: required")
	}
	if err := StringField(fields, name+".password", "password", &a.Password); err != nil {
		return nil, err
	}
	if a.Password == "" {
		return nil, errors.New(name + ".password: required")
	}
	if rest, ok := strings.CutPrefix(a.Password, SecretScheme); !ok || rest == "" {
		return nil, errors.New(name + ".password: must be a secret:// reference")
	}

	return &a, nil
}

// ObjectFields decodes raw as a JSON object; name is the path the error names.
func ObjectFields(raw json.RawMessage, name string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, errors.New(name + ": must be an object")
	}

	return fields, nil
}

// StringField decodes the JSON string at key into dst when the key is present;
// name is the path the error names. A JSON null is not a string: encoding/json
// would leave dst as it was.
func StringField(fields map[string]json.RawMessage, name, key string, dst *string) error {
	v, ok := fields[key]
	if !ok {
		return nil
	}
	if string(bytes.TrimSpace(v)) == "null" || json.Unmarshal(v, dst) != nil {
		return errors.New(name + ": must be a string")
	}

	return nil
}

// SortedKeys is the keys of m in order, so the first refused key is stable.
func SortedKeys(m map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	return keys
}

// TLSConfig is the TLS configuration of settings, which may be nil: the system
// pool unless a CA file is set, the client certificate when both files are set,
// the server name when set, TLS 1.2 at least. It returns ErrCAFile or
// ErrClientCertificate.
func TLSConfig(settings *TLS) (*tls.Config, error) {
	conf := &tls.Config{MinVersion: tls.VersionTLS12}
	if settings == nil {
		return conf, nil
	}

	if settings.CAFile != "" {
		pemBytes, err := os.ReadFile(settings.CAFile)
		if err != nil {
			return nil, ErrCAFile
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, ErrCAFile
		}
		conf.RootCAs = pool
	}

	if settings.CertFile != "" && settings.KeyFile != "" {
		pair, err := tls.LoadX509KeyPair(settings.CertFile, settings.KeyFile)
		if err != nil {
			return nil, ErrClientCertificate
		}
		conf.Certificates = []tls.Certificate{pair}
	}

	conf.ServerName = settings.ServerName

	return conf, nil
}

// IsVerificationError reports whether err says that a server certificate failed
// verification.
func IsVerificationError(err error) bool {
	var verification *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalid x509.CertificateInvalidError

	return errors.As(err, &verification) || errors.As(err, &unknownAuthority) || errors.As(err, &hostname) || errors.As(err, &invalid)
}
