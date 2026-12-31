package supervisor

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/eclipse/paho.golang/packets"

	"github.com/getlaraplate/laraedge/internal/config"
	"github.com/getlaraplate/laraedge/internal/mqttconn/mqtttest"
	"github.com/getlaraplate/laraedge/internal/output"
)

const (
	mqttTestAgent  = "agent-7"
	mqttTestClient = "laraplate-edge-agent-7-OUT-main"
	mqttTestTopic  = "laraplate/laraplate-machine/1/gw-1"
)

func withAgentID(c *Config) { c.AgentID = mqttTestAgent }

// mqttDocument is one input of device a1 and the laraplate-mqtt output main
// on the broker at addr; a topic of "" leaves the output out.
func (f *fixture) mqttDocument(version int64, addr, topic string) config.Document {
	f.t.Helper()

	doc := f.document(version, []inSpec{{id: "a", devices: []string{"a1"}}}, nil)
	var tree map[string]any
	if err := json.Unmarshal(doc.Raw, &tree); err != nil {
		f.t.Fatal(err)
	}
	if topic != "" {
		tree["outputs"] = []any{map[string]any{
			"id": "main", "type": config.OutputLaraplateMQTT,
			"config": map[string]any{"broker": "mqtt://" + addr, "topic": topic},
			"route":  map[string]any{"include": []string{"*"}},
			"batch":  map[string]any{"max_samples": 1, "max_wait": "1s"},
		}}
	}

	return f.parse(tree)
}

// mqttBody is what the tests read of a published envelope.
type mqttBody struct {
	MessageID string `json:"message_id"`
	Devices   []struct {
		Device string `json:"device"`
		Type   string `json:"type"`
	} `json:"devices"`
}

func decodeMQTTBody(t *testing.T, payload []byte) mqttBody {
	t.Helper()

	var b mqttBody
	if err := json.Unmarshal(payload, &b); err != nil || len(b.Devices) == 0 {
		t.Fatalf("payload is not an envelope with devices: %v", err)
	}

	return b
}

func TestMQTTOutputDelivers(t *testing.T) {
	broker := mqtttest.Start(t, mqtttest.Options{})
	f := newFixture(t, withAgentID)

	f.mustApply(f.mqttDocument(1, broker.Addr(), mqttTestTopic))
	birth := broker.WaitPublished(mqttTestClient, 1)[0]
	f.drv.instance(t, "a").send("a1", "state")
	sample := broker.WaitPublished(mqttTestClient, 2)[1]

	for i, m := range []mqtttest.Message{birth, sample} {
		if m.Topic != mqttTestTopic || m.QoS != 1 || m.Retain {
			t.Errorf("publish %d on %q qos %d retain %v, want %q qos 1", i, m.Topic, m.QoS, m.Retain, mqttTestTopic)
		}
	}
	if got := decodeMQTTBody(t, birth.Payload).Devices[0]; got.Device != "a1" || got.Type != "birth" {
		t.Errorf("first envelope = %+v, want the birth of a1", got)
	}
	if got := decodeMQTTBody(t, sample.Payload).Devices[0]; got.Device != "a1" || got.Type == "birth" {
		t.Errorf("second envelope = %+v, want the sample of a1", got)
	}

	f.waitStatus("main confirmed", func(s Status) bool {
		return len(s.Outputs) == 1 && !s.Outputs[0].LastConfirmation.IsZero() && s.Outputs[0].Buffer.Records == 0
	})
	st := f.sup.Status().Outputs[0]
	if st.Type != config.OutputLaraplateMQTT || st.State != "sending" || st.HasClockOffset {
		t.Errorf("Status() output = %+v, want laraplate-mqtt sending without a clock offset", st)
	}
}

func TestMQTTOutputUnreachableBrokerApplies(t *testing.T) {
	broker := mqtttest.Start(t, mqtttest.Options{})
	broker.Stop()
	f := newFixture(t, withAgentID)

	f.mustApply(f.mqttDocument(1, broker.Addr(), mqttTestTopic))

	f.waitStatus("main backing off", outputState("main", "backoff"))
}

// TestMQTTOutputTopicChangeKeepsTheBatch is the Review Focus case: the
// operator corrects the topic of a refused batch, which then goes out on the
// new topic with the same message_id.
func TestMQTTOutputTopicChangeKeepsTheBatch(t *testing.T) {
	const denied = "laraplate/laraplate-machine/1/wrong"
	broker := mqtttest.Start(t, mqtttest.Options{DenyPublish: []string{denied}})
	f := newFixture(t, withAgentID)

	f.mustApply(f.mqttDocument(1, broker.Addr(), denied))
	f.waitStatus("main suspended", outputState("main", "suspended_auth"))
	refused, _, err := output.NewInflight(f.output("main").dir).Load()
	if err != nil || refused == nil {
		t.Fatalf("Inflight.Load() = %v, %v; want the refused batch", refused, err)
	}

	f.mustApply(f.mqttDocument(2, broker.Addr(), mqttTestTopic))

	got := broker.WaitPublished(mqttTestClient, 1)[0]
	if got.Topic != mqttTestTopic {
		t.Errorf("published on %q, want %q", got.Topic, mqttTestTopic)
	}
	if id := decodeMQTTBody(t, got.Payload).MessageID; id != refused.MessageID {
		t.Errorf("message_id = %q, want that of the refused batch %q", id, refused.MessageID)
	}
}

// TestMQTTOutputRemovedClosesTheConnection has no keepalive: the library pings
// right after connecting, and an answer that finds the socket closed can reset
// the connection and discard the DISCONNECT.
func TestMQTTOutputRemovedClosesTheConnection(t *testing.T) {
	broker := mqtttest.StartScripted(t, mqtttest.Script{Connect: func(int, *packets.Connect) mqtttest.Answer {
		return mqtttest.Answer{Packet: &packets.Connack{Properties: &packets.Properties{ServerKeepAlive: new(uint16(0))}}}
	}})
	f := newFixture(t, withAgentID)
	f.mustApply(f.mqttDocument(1, broker.Addr(), mqttTestTopic))
	waitFor(t, "the birth published and confirmed", func() bool {
		st := f.sup.Status()

		return len(broker.Bodies()) == 1 && !st.Outputs[0].LastConfirmation.IsZero()
	})

	f.mustApply(f.mqttDocument(2, broker.Addr(), ""))

	broker.WaitClosed()
	// 0x00 is a normal disconnection.
	if got := broker.Disconnects(); !slices.Equal(got, []byte{0}) {
		t.Errorf("DISCONNECT reason codes = %v, want one normal disconnection", got)
	}
	if st := f.sup.Status(); len(st.Outputs) != 0 {
		t.Errorf("Status().Outputs = %+v, want none", st.Outputs)
	}
}
