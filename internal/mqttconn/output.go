package mqttconn

import (
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"

	"github.com/getlaraplate/laraedge/internal/docrules"
)

// ClientIDPrefix starts the default client id of an mqtt input and of a
// laraplate-mqtt output.
const ClientIDPrefix = "laraplate-edge-"

// outputClientIDPart is between the agent id and the output id in the default
// client id of an output. It is upper case, so it cannot occur in the id of an
// input or of an output and the default never equals that of an mqtt input.
const outputClientIDPart = "-OUT-"

// maxTopicBytes is the largest topic name MQTT can carry.
const maxTopicBytes = 1<<16 - 1

var outputFields = []string{"broker", "topic", "client_id", "auth", "tls"}

// Output is the parsed `config` of a laraplate-mqtt output.
type Output struct {
	// Broker is the broker URL with the port filled in.
	Broker *url.URL
	// Topic is the topic the batches are published on.
	Topic string
	// ClientID is the document's client_id; empty when not set.
	ClientID string
	// Auth is the user name identity; nil for anonymous.
	Auth *Auth
	// TLS holds the TLS settings; nil for the system defaults.
	TLS *TLS
}

// EffectiveClientID is the client id output outputID of agent agentID connects
// with: the document's client_id, else
// laraplate-edge-<agent_id>-OUT-<output_id>.
func (o Output) EffectiveClientID(agentID, outputID string) string {
	if o.ClientID != "" {
		return o.ClientID
	}

	return ClientIDPrefix + agentID + outputClientIDPart + outputID
}

// ParseOutput validates the `config` object of a laraplate-mqtt output; prefix
// is its path followed by a dot. A plain mqtt:// broker is accepted only on a
// loopback host, since the output carries the machine data.
func ParseOutput(raw json.RawMessage, prefix string) (Output, error) {
	fields, err := ObjectFields(raw, strings.TrimSuffix(prefix, "."))
	if err != nil {
		return Output{}, err
	}
	for _, key := range SortedKeys(fields) {
		if !slices.Contains(outputFields, key) {
			return Output{}, docrules.UnknownKey(prefix, key)
		}
	}

	var out Output
	if out.Broker, err = ParseBroker(fields, prefix); err != nil {
		return Output{}, err
	}
	if out.Broker.Scheme == SchemePlain && !docrules.IsLoopbackHost(out.Broker.Hostname()) {
		return Output{}, errors.New(prefix + "broker: must use mqtts (mqtt is accepted only for a loopback host)")
	}
	if v, ok := fields["tls"]; ok {
		if out.Broker.Scheme != SchemeTLS {
			return Output{}, errors.New(prefix + "tls: needs an mqtts:// broker")
		}
		if out.TLS, err = ParseTLS(v, prefix); err != nil {
			return Output{}, err
		}
	}
	if v, ok := fields["auth"]; ok {
		if out.Auth, err = ParseAuth(v, prefix); err != nil {
			return Output{}, err
		}
	}
	if _, ok := fields["client_id"]; ok {
		if err := StringField(fields, prefix+"client_id", "client_id", &out.ClientID); err != nil {
			return Output{}, err
		}
		if out.ClientID == "" {
			return Output{}, errors.New(prefix + "client_id: must not be empty")
		}
	}
	if out.Topic, err = parseTopic(fields, prefix+"topic"); err != nil {
		return Output{}, err
	}

	return out, nil
}

// parseTopic decodes the `topic` field, required: a topic name a message can
// be published on. It is valid UTF-8 as decoded from JSON.
func parseTopic(fields map[string]json.RawMessage, name string) (string, error) {
	var topic string
	if err := StringField(fields, name, "topic", &topic); err != nil {
		return "", err
	}
	switch {
	case topic == "":
		return "", errors.New(name + ": required")
	case strings.ContainsAny(topic, "+#"):
		return "", errors.New(name + ": must not contain + or #")
	case strings.ContainsRune(topic, 0):
		return "", errors.New(name + ": must not contain a NUL character")
	case strings.HasPrefix(topic, "$"):
		return "", errors.New(name + ": must not start with $")
	case len(topic) > maxTopicBytes:
		return "", errors.New(name + ": must not exceed 65535 bytes")
	}

	return topic, nil
}
