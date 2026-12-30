package mqttconn_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/getlaraplate/laraedge/internal/mqttconn"
)

const outputPrefix = "outputs.0.config."

// outputConfig is a config object with a valid broker and topic, then the
// given fields set over them; a nil value removes the field.
func outputConfig(t *testing.T, fields map[string]any) json.RawMessage {
	t.Helper()

	config := map[string]any{"broker": "mqtts://broker.plant.example", "topic": "laraplate/laraplate-machine/1/gw-1"}
	for key, value := range fields {
		if value == nil {
			delete(config, key)

			continue
		}
		config[key] = value
	}
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}

	return raw
}

// TestParseOutputSpecExample reads the example of spec section 5.
func TestParseOutputSpecExample(t *testing.T) {
	raw := json.RawMessage(`{
		"broker": "mqtts://broker.plant.example:8883",
		"topic": "laraplate/laraplate-machine/1/gw-1",
		"client_id": "gw-1-out",
		"auth": {"user": "agent-gw-1", "password": "secret://env/BROKER_PASSWORD"},
		"tls": {"ca_file": "/etc/laraplate-edge/plant-ca.crt", "cert_file": "/c.crt", "key_file": "/c.key", "server_name": "broker"}
	}`)

	got, err := mqttconn.ParseOutput(raw, outputPrefix)
	if err != nil {
		t.Fatalf("ParseOutput: %v", err)
	}

	if got.Broker.Scheme != mqttconn.SchemeTLS || got.Broker.Host != "broker.plant.example:8883" {
		t.Errorf("broker = %v", got.Broker)
	}
	got.Broker = nil
	want := mqttconn.Output{
		Topic:    "laraplate/laraplate-machine/1/gw-1",
		ClientID: "gw-1-out",
		Auth:     &mqttconn.Auth{User: "agent-gw-1", Password: "secret://env/BROKER_PASSWORD"},
		TLS:      &mqttconn.TLS{CAFile: "/etc/laraplate-edge/plant-ca.crt", CertFile: "/c.crt", KeyFile: "/c.key", ServerName: "broker"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ParseOutput = %+v, want %+v", got, want)
	}
}

func TestParseOutput(t *testing.T) {
	const loopback = "must use mqtts (mqtt is accepted only for a loopback host)"

	tests := []struct {
		name    string
		fields  map[string]any
		wantErr string
	}{
		{name: "anonymous", fields: map[string]any{"auth": "anonymous"}},
		{name: "no broker", fields: map[string]any{"broker": nil}, wantErr: "broker: required"},
		{name: "no topic", fields: map[string]any{"topic": nil}, wantErr: "topic: required"},
		{name: "empty topic", fields: map[string]any{"topic": ""}, wantErr: "topic: required"},
		{name: "topic not a string", fields: map[string]any{"topic": 1}, wantErr: "topic: must be a string"},
		{name: "topic with +", fields: map[string]any{"topic": "a/+/b"}, wantErr: "topic: must not contain + or #"},
		{name: "topic with #", fields: map[string]any{"topic": "a/#"}, wantErr: "topic: must not contain + or #"},
		{name: "topic with NUL", fields: map[string]any{"topic": "a\x00b"}, wantErr: "topic: must not contain a NUL character"},
		{name: "system topic", fields: map[string]any{"topic": "$SYS/x"}, wantErr: "topic: must not start with $"},
		{name: "longest topic", fields: map[string]any{"topic": strings.Repeat("a", 65535)}},
		{name: "topic too long", fields: map[string]any{"topic": strings.Repeat("a", 65536)}, wantErr: "topic: must not exceed 65535 bytes"},
		{name: "topic too long in bytes", fields: map[string]any{"topic": strings.Repeat("è", 32768)}, wantErr: "topic: must not exceed 65535 bytes"},
		{name: "plain to a remote host", fields: map[string]any{"broker": "mqtt://broker.plant.example"}, wantErr: "broker: " + loopback},
		{name: "plain to localhost", fields: map[string]any{"broker": "mqtt://localhost"}},
		{name: "plain to IPv4 loopback", fields: map[string]any{"broker": "mqtt://127.0.0.1"}},
		{name: "plain to IPv6 loopback", fields: map[string]any{"broker": "mqtt://[::1]"}},
		{name: "tls without mqtts", fields: map[string]any{"broker": "mqtt://localhost", "tls": map[string]any{}}, wantErr: "tls: needs an mqtts:// broker"},
		{name: "bad tls", fields: map[string]any{"tls": map[string]any{"cert_file": "c"}}, wantErr: "tls.cert_file: needs key_file"},
		{name: "plain password", fields: map[string]any{"auth": map[string]any{"user": "u", "password": "p"}}, wantErr: "auth.password: must be a secret:// reference"},
		{name: "empty client id", fields: map[string]any{"client_id": ""}, wantErr: "client_id: must not be empty"},
		{name: "client id not a string", fields: map[string]any{"client_id": 1}, wantErr: "client_id: must be a string"},
		{name: "unknown field", fields: map[string]any{"qos": 0}, wantErr: "qos: unknown field"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := mqttconn.ParseOutput(outputConfig(t, tt.fields), outputPrefix)
			if tt.wantErr != "" {
				assertError(t, err, outputPrefix+tt.wantErr)

				return
			}
			if err != nil {
				t.Fatalf("ParseOutput: %v", err)
			}
		})
	}
}

func TestParseOutputRefusesANonObject(t *testing.T) {
	for _, raw := range []string{`null`, `[]`, `"x"`, ``} {
		_, err := mqttconn.ParseOutput(json.RawMessage(raw), outputPrefix)
		assertError(t, err, "outputs.0.config: must be an object")
	}
}

func TestOutputEffectiveClientID(t *testing.T) {
	if got := (mqttconn.Output{}).EffectiveClientID("agent-7", "main"); got != "laraplate-edge-agent-7-OUT-main" {
		t.Errorf("default client id = %q", got)
	}
	if got := (mqttconn.Output{ClientID: "gw"}).EffectiveClientID("agent-7", "main"); got != "gw" {
		t.Errorf("explicit client id = %q", got)
	}
}
