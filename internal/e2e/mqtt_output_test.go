//go:build e2e && unix

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/getlaraplate/laraedge/internal/mqttconn/mqtttest"
)

const (
	// outputTopic is the topic of the laraplate-mqtt output.
	outputTopic = "plant/laraplate/batches"
	// outputClientID is the default client id of the output "laraplate" of
	// the agent "e2e-mqtt-out".
	outputClientID = "laraplate-edge-e2e-mqtt-out-OUT-laraplate"
	// outputUser is the user name the broker expects.
	outputUser = "edge"
)

// TestMQTTOutput: the built binary publishes its batches over TLS, with a
// user name and a password, to a broker that is stopped and started again. A
// relay posts what the broker received to the fake backend, as a bridge
// would. Every source_seq from 0 arrives, no sample is lost or repeated, no
// batch carries a loss marker, and no log holds the broker password.
func TestMQTTOutput(t *testing.T) {
	b := newBackend(t)
	broker := mqtttest.Start(t, mqtttest.Options{TLS: true, Users: map[string]string{outputUser: brokerPassword}})
	dir := t.TempDir()
	boot := writeMQTTOutputSetup(t, dir, broker)
	bridge := newRelay(t, broker, b.url()+ingestPath)

	a := startAgent(t, boot)
	b.waitFor(t, a, "5 batches relayed", func() bool {
		bridge.forward(t)

		return b.acceptedCount() >= 5
	})
	addr := a.statusAddr(t)

	broker.Stop()
	b.waitFor(t, a, "the output in backoff", func() bool { return outputState(t, addr, "laraplate") == "backoff" })
	// No connection is left, so nothing more is received until Restart. The
	// count is of distinct batches: a resend does not add to it.
	bridge.forward(t)
	before := b.acceptedCount()
	broker.Restart()
	b.waitFor(t, a, "5 new batches relayed after the restart", func() bool {
		bridge.forward(t)

		return b.acceptedCount() >= before+5
	})

	a.stop(t)
	bridge.forward(t)

	b.checkDelivery(t, []*agent{a})
	a.checkOutput(t, false)
}

// writeMQTTOutputSetup writes into dir the file provider setup of the presses
// of configDocument with a laraplate-mqtt output to the broker, and returns
// the bootstrap path.
func writeMQTTOutputSetup(t *testing.T, dir string, broker *mqtttest.Broker) string {
	t.Helper()

	var doc map[string]any
	if err := json.Unmarshal(configDocument(t, 1, "", "200ms"), &doc); err != nil {
		t.Fatal(err)
	}
	doc["outputs"] = []any{map[string]any{
		"id":   "laraplate",
		"type": "laraplate-mqtt",
		"config": map[string]any{
			"broker": "mqtts://" + broker.Addr(),
			"topic":  outputTopic,
			"auth":   map[string]any{"user": outputUser, "password": "secret://env/" + brokerPasswordEnv},
			"tls":    map[string]any{"ca_file": broker.CA()},
		},
		"batch": map[string]any{"max_samples": 40, "max_wait": "200ms"},
	}}
	// JSON is YAML for the file provider.
	writeFile(t, filepath.Join(dir, "config.json"), string(marshal(t, doc)))

	boot := filepath.Join(dir, "bootstrap.yaml")
	writeFile(t, boot, fmt.Sprintf("agent_id: e2e-mqtt-out\nconfig:\n  provider: file\n  file: %s\ndata_dir: %s\nstatus_listen: 127.0.0.1:0\n",
		filepath.Join(dir, "config.json"), filepath.Join(dir, "data")))

	return boot
}

// relay plays the bridge between the broker and the backend: it posts the
// batches the broker received to the ingest route, in the order of arrival.
type relay struct {
	broker *mqtttest.Broker
	url    string
	client *http.Client
	// next is the index of the first message not posted yet.
	next int
}

// newRelay returns a relay from broker to url; the end of the test closes its
// idle connections.
func newRelay(t *testing.T, broker *mqtttest.Broker, url string) *relay {
	t.Helper()

	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 10 * time.Second}
	t.Cleanup(client.CloseIdleConnections)

	return &relay{broker: broker, url: url, client: client}
}

// forward posts the messages received since the last call. A message resent
// by the agent is posted again and answered as a duplicate.
func (r *relay) forward(t *testing.T) {
	t.Helper()

	messages := r.broker.Published(outputClientID)
	for _, m := range messages[r.next:] {
		if m.Topic != outputTopic || m.QoS != 1 || m.Retain {
			t.Errorf("published on %q with QoS %d, retain %v, want %q, 1, false", m.Topic, m.QoS, m.Retain, outputTopic)
		}
		req, err := http.NewRequest(http.MethodPost, r.url, bytes.NewReader(m.Payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+agentToken)
		req.Header.Set("Content-Type", "application/json")
		resp, err := r.client.Do(req)
		if err != nil {
			t.Fatalf("relay: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
			t.Errorf("relay: the backend answered %d", resp.StatusCode)
		}
	}
	r.next = len(messages)
}

// outputState returns the state of the output id from /status.
func outputState(t *testing.T, addr, id string) string {
	t.Helper()

	code, body := getStatus(t, addr, "/status")
	var st struct {
		Outputs []struct {
			ID    string `json:"id"`
			State string `json:"state"`
		} `json:"outputs"`
	}
	if err := json.Unmarshal([]byte(body), &st); code != http.StatusOK || err != nil {
		t.Fatalf("/status = %d %q (%v), want 200 JSON", code, body, err)
	}
	for _, out := range st.Outputs {
		if out.ID == id {
			return out.State
		}
	}
	t.Fatalf("/status lacks the output %s: %s", id, body)

	return ""
}
