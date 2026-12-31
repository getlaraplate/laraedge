package output_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"

	"github.com/getlaraplate/laraedge/internal/model"
	"github.com/getlaraplate/laraedge/internal/mqttconn"
	"github.com/getlaraplate/laraedge/internal/mqttconn/mqtttest"
	"github.com/getlaraplate/laraedge/internal/output"
	"github.com/getlaraplate/laraedge/internal/secrets"
)

const (
	mqttClientID    = "client-1"
	mqttTopic       = "laraplate/laraplate-machine/1/gw-1"
	mqttPasswordEnv = "BROKER_PASSWORD"
	mqttPassword    = "s3cr3t-value"
)

// mqttRun is one MQTT output against a test broker, with the real buffer,
// inflight and batcher in a temporary directory and a fake clock.
type mqttRun struct {
	t          *testing.T
	h          *harness
	addr       string
	auth       *mqttconn.Auth
	env        *envStore
	logs       *lockedBuffer
	reconnects atomic.Int32

	out *output.MQTT
	run *runner
}

// newMQTTRun opens the harness; start runs the output.
func newMQTTRun(t *testing.T, addr string, limits output.BatchLimits) *mqttRun {
	t.Helper()

	return &mqttRun{
		t:    t,
		h:    newHarness(t, limits).open(),
		addr: addr,
		env:  &envStore{vars: map[string]string{mqttPasswordEnv: mqttPassword}},
		logs: &lockedBuffer{},
	}
}

func (r *mqttRun) config() output.MQTTConfig {
	return output.MQTTConfig{
		ID:       "laraplate",
		ClientID: mqttClientID,
		Settings: mqttconn.Output{
			Broker: &url.URL{Scheme: mqttconn.SchemePlain, Host: r.addr},
			Topic:  mqttTopic,
			Auth:   r.auth,
		},
		Resolver:    secrets.NewResolver(secrets.WithLookupEnv(r.env.lookup)),
		Batcher:     r.h.bt,
		Clock:       r.h.clk,
		Logger:      slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		OnReconnect: func() { r.reconnects.Add(1) },
		Rand:        func() float64 { return 1 },
	}
}

func (r *mqttRun) start() {
	r.t.Helper()

	out, err := output.NewMQTT(r.config())
	if err != nil {
		r.t.Fatalf("NewMQTT() = %v", err)
	}
	r.out = out
	r.run = startRun(r.t, out)
}

// waitDelivered waits until the buffer holds no record and the output has
// recorded a confirmation at the current fake time.
func (r *mqttRun) waitDelivered() {
	r.t.Helper()

	waitFor(r.t, "the last batch to be confirmed", func() bool {
		return r.h.buf.Stats().Records == 0 && r.out.State() == output.Sending && r.out.LastConfirmation().Equal(r.h.clk.Now())
	})
}

// waitState waits until the output pauses in state.
func (r *mqttRun) waitState(state output.State) {
	r.t.Helper()

	waitFor(r.t, "the state "+state.String(), func() bool { return r.out.State() == state })
	waitTimers(r.t, r.h.clk, 1)
}

// inflight reads the inflight file afresh.
func (r *mqttRun) inflight() *output.Batch {
	r.t.Helper()

	b, _, err := output.NewInflight(r.h.dir).Load()
	if err != nil {
		r.t.Fatalf("Inflight.Load() = %v", err)
	}

	return b
}

// mqttEnvelope is what the tests read of a published body.
type mqttEnvelope struct {
	MessageID string            `json:"message_id"`
	SourceSeq uint64            `json:"source_seq"`
	Losses    []json.RawMessage `json:"losses"`
}

func decodeEnvelope(t *testing.T, body []byte) mqttEnvelope {
	t.Helper()

	var env mqttEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("body is not an envelope: %v", err)
	}

	return env
}

func TestMQTTDeliversAndConfirms(t *testing.T) {
	broker := mqtttest.Start(t, mqtttest.Options{})
	r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 2, MaxBody: 1 << 20})
	r.h.append(bulk(0), bulk(1), bulk(2), bulk(3), bulk(4), bulk(5))
	first := r.h.next()
	r.start()

	got := broker.WaitPublished(mqttClientID, 3)
	r.waitDelivered()

	if !bytes.Equal(got[0].Payload, first.Body) {
		t.Error("the published body is not the sealed one")
	}
	var values []string
	for i, m := range got {
		if m.Topic != mqttTopic || m.QoS != 1 || m.Retain {
			t.Errorf("publish %d: topic %q, QoS %d, retain %t", i, m.Topic, m.QoS, m.Retain)
		}
		if env := decodeEnvelope(t, m.Payload); env.SourceSeq != first.Seq+uint64(i) {
			t.Errorf("publish %d has source_seq %d, want %d", i, env.SourceSeq, first.Seq+uint64(i))
		}
		values = append(values, bodySamples(t, m.Payload)...)
	}
	if want := []string{"temp=10", "temp=11", "temp=12", "temp=13", "temp=14", "temp=15"}; !slices.Equal(values, want) {
		t.Errorf("samples %v, want %v", values, want)
	}

	if n := len(broker.Published(mqttClientID)); n != 3 {
		t.Errorf("%d publishes, want 3", n)
	}
	if n := len(broker.Connects()); n != 1 {
		t.Errorf("%d connections, want one for all the batches", n)
	}
	if msg, _ := r.out.LastError(); msg != "" || r.reconnects.Load() != 0 || r.out.SettleFailures() != 0 {
		t.Errorf("LastError() = %q, %d reconnects, %d settle failures; want none", msg, r.reconnects.Load(), r.out.SettleFailures())
	}
}

func TestMQTTResendsTheSameBatch(t *testing.T) {
	broker := mqtttest.Start(t, mqtttest.Options{})
	r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 2, MaxBody: 1 << 20, MaxWait: time.Second})
	r.start()

	// The timer is the wait for a second record: the output is connected.
	r.h.append(bulk(0))
	waitTimers(t, r.h.clk, 1)
	broker.Stop()
	r.h.append(bulk(1))
	r.waitState(output.Backoff)

	sealed := r.inflight()
	if sealed == nil {
		t.Fatal("no batch in flight")
	}
	broker.Restart()
	r.h.clk.Advance(time.Second)

	got := broker.WaitPublished(mqttClientID, 1)
	r.waitDelivered()
	if len(got) != 1 || !bytes.Equal(got[0].Payload, sealed.Body) || decodeEnvelope(t, got[0].Payload).MessageID != sealed.MessageID {
		t.Error("the batch was not resent identical")
	}
	if n := r.reconnects.Load(); n != 1 {
		t.Errorf("OnReconnect called %d times, want 1", n)
	}
}

func TestMQTTDeniedTopicSuspends(t *testing.T) {
	broker := mqtttest.Start(t, mqtttest.Options{DenyPublish: []string{mqttTopic}})
	r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 2, MaxBody: 1 << 20})
	r.h.append(bulk(0), bulk(1))
	sealed := r.h.next()
	r.start()

	r.waitState(output.SuspendedAuth)
	if msg, _ := r.out.LastError(); !strings.Contains(msg, mqttTopic) {
		t.Errorf("LastError() = %q, want the topic", msg)
	}
	if n := len(broker.Published(mqttClientID)); n != 0 {
		t.Errorf("%d publishes accepted on a denied topic", n)
	}
	if losses := r.h.buf.PendingLosses(); len(losses) != 0 {
		t.Errorf("loss markers of a denied topic: %+v", losses)
	}

	broker.SetPublishDenied()
	r.out.ReloadCredentials()
	got := broker.WaitPublished(mqttClientID, 1)
	r.waitDelivered()
	if !bytes.Equal(got[0].Payload, sealed.Body) {
		t.Error("the batch was not resent identical")
	}
	if losses := r.h.buf.PendingLosses(); len(losses) != 0 {
		t.Errorf("loss markers after the delivery: %+v", losses)
	}
}

// TestMQTTWaitsForASubscriber: a batch nobody is subscribed to is kept, and
// delivered once a bridge is.
func TestMQTTWaitsForASubscriber(t *testing.T) {
	var subscribed atomic.Bool
	broker := mqtttest.StartScripted(t, mqtttest.Script{Publish: func(_ int, p *packets.Publish) mqtttest.Answer {
		code := byte(packets.PubackNoMatchingSubscribers)
		if subscribed.Load() {
			code = packets.PubackSuccess
		}

		return mqtttest.Answer{Packet: &packets.Puback{PacketID: p.PacketID, ReasonCode: code}}
	}})
	r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 2, MaxBody: 1 << 20})
	r.h.append(bulk(0), bulk(1))
	sealed := r.h.next()
	r.start()

	r.waitState(output.Backoff)
	if msg, _ := r.out.LastError(); !strings.Contains(msg, "0x10") {
		t.Errorf("LastError() = %q, want the reason code", msg)
	}
	if n := r.h.buf.Records(); n != 2 {
		t.Errorf("the buffer holds %d records, want the 2 of the batch", n)
	}

	subscribed.Store(true)
	r.h.clk.Advance(time.Second)
	r.waitDelivered()

	bodies := broker.Bodies()
	if len(bodies) != 2 {
		t.Fatalf("%d publishes, want 2", len(bodies))
	}
	for i, body := range bodies {
		if !bytes.Equal(body, sealed.Body) {
			t.Errorf("publish %d is not the sealed batch", i)
		}
	}
	if losses := r.h.buf.PendingLosses(); len(losses) != 0 {
		t.Errorf("pending loss markers: %+v", losses)
	}
}

func TestMQTTWrongPasswordSuspends(t *testing.T) {
	const wrong = "wr0ng-value"

	broker := mqtttest.Start(t, mqtttest.Options{Users: map[string]string{"agent": mqttPassword}})
	r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 1, MaxBody: 1 << 20})
	r.auth = &mqttconn.Auth{User: "agent", Password: "secret://env/" + mqttPasswordEnv}
	r.env.set(mqttPasswordEnv, wrong)
	r.h.append(bulk(0))
	r.start()

	r.waitState(output.SuspendedAuth)
	msg, _ := r.out.LastError()
	if msg == "" {
		t.Error("LastError() is empty")
	}

	r.env.set(mqttPasswordEnv, mqttPassword)
	r.out.ReloadCredentials()
	r.waitDelivered()
	r.run.stop(t)

	for _, password := range []string{wrong, mqttPassword} {
		if strings.Contains(msg, password) || strings.Contains(r.logs.String(), password) {
			t.Error("the password is in LastError or in the logs")
		}
	}
}

// TestMQTTRunStops: Run returns whatever it waits for, closes the connection
// and settles nothing the broker did not confirm.
func TestMQTTRunStops(t *testing.T) {
	t.Run("idle", func(t *testing.T) {
		broker := mqtttest.StartScripted(t, mqtttest.Script{})
		r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 1, MaxBody: 1 << 20})
		r.h.append(bulk(0))
		r.start()
		r.waitDelivered()

		r.run.stop(t)
		broker.WaitClosed()
		if b := r.inflight(); b != nil {
			t.Errorf("batch seq %d in flight after its confirmation", b.Seq)
		}
	})

	for _, tt := range []struct {
		name   string
		script func(arrived chan<- struct{}) mqtttest.Script
	}{
		{"during a connect", func(arrived chan<- struct{}) mqtttest.Script {
			return mqtttest.Script{Connect: func(int, *packets.Connect) mqtttest.Answer {
				arrived <- struct{}{}

				return mqtttest.Answer{}
			}}
		}},
		{"during a publish", func(arrived chan<- struct{}) mqtttest.Script {
			return mqtttest.Script{Publish: func(int, *packets.Publish) mqtttest.Answer {
				arrived <- struct{}{}

				return mqtttest.Answer{}
			}}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			arrived := make(chan struct{}, 1)
			broker := mqtttest.StartScripted(t, tt.script(arrived))
			r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 1, MaxBody: 1 << 20})
			r.h.append(bulk(0))
			sealed := r.h.next()
			r.start()

			<-arrived
			r.run.stop(t)
			broker.WaitClosed()

			r.h.restart()
			if b := r.h.next(); b.MessageID != sealed.MessageID || !bytes.Equal(b.Body, sealed.Body) {
				t.Errorf("batch %q in flight after the stop, want %q unchanged", b.MessageID, sealed.MessageID)
			}
		})
	}
}

// TestMQTTLimitLoweredBetweenConnections: a batch sealed without a limit is
// split to fit the one the next connection announces, and nothing is lost.
func TestMQTTLimitLoweredBetweenConnections(t *testing.T) {
	records := make([]model.Record, 4)
	for i := range records {
		records[i] = bulk(i)
		records[i].Sample.Value = model.StringValue(strings.Repeat(string(rune('a'+i)), 2500))
	}

	var announced atomic.Uint32
	broker := mqtttest.StartScripted(t, mqtttest.Script{
		Connect: func(attempt int, _ *packets.Connect) mqtttest.Answer {
			if attempt == 1 {
				return mqtttest.Answer{Packet: &packets.Connack{}}
			}

			return mqtttest.Answer{Packet: &packets.Connack{Properties: &packets.Properties{MaximumPacketSize: new(announced.Load())}}}
		},
		Publish: func(attempt int, p *packets.Publish) mqtttest.Answer {
			if attempt == 1 {
				return mqtttest.Answer{Close: true}
			}

			return mqtttest.Answer{Packet: &packets.Puback{PacketID: p.PacketID}}
		},
	})
	r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 4, MaxBody: 1 << 20})
	// Room for two records, not for three; the slack is for longer numbers.
	limit := envelopeSize(t, r.h, records[:2]...) + 100
	if three := envelopeSize(t, r.h, records[:3]...); three <= limit {
		t.Fatalf("three records take %d bytes, within the limit of %d", three, limit)
	}
	announced.Store(uint32(limit + 10 + len(mqttTopic)))

	r.h.append(records...)
	r.start()
	r.waitState(output.Backoff)
	r.h.clk.Advance(time.Second)
	r.waitDelivered()
	r.run.stop(t)

	bodies := broker.Bodies()
	if len(bodies) != 3 {
		t.Fatalf("%d publishes, want the refused one and its two parts", len(bodies))
	}
	if n := len(bodySamples(t, bodies[0])); n != 4 {
		t.Errorf("the first publish has %d records, want 4", n)
	}
	var parts []string
	for i, body := range bodies[1:] {
		if len(body) > limit {
			t.Errorf("part %d has %d bytes, above the limit of %d", i, len(body), limit)
		}
		if env := decodeEnvelope(t, body); len(env.Losses) != 0 {
			t.Errorf("part %d carries %d loss markers", i, len(env.Losses))
		}
		parts = append(parts, bodySamples(t, body)...)
	}
	if !slices.Equal(parts, bodySamples(t, bodies[0])) {
		t.Error("the parts do not hold the four records in order")
	}
	if losses := r.h.buf.PendingLosses(); len(losses) != 0 {
		t.Errorf("pending loss markers: %+v", losses)
	}
}

// TestMQTTBirthAboveTheLimitOfTheBroker: the drop of a birth that cannot fit
// is in the last error, and the samples after it are delivered.
func TestMQTTBirthAboveTheLimitOfTheBroker(t *testing.T) {
	const limit = 4096
	broker := mqtttest.StartScripted(t, mqtttest.Script{Connect: func(int, *packets.Connect) mqtttest.Answer {
		return mqtttest.Answer{Packet: &packets.Connack{Properties: &packets.Properties{MaximumPacketSize: new(uint32(limit + 10 + len(mqttTopic)))}}}
	}})
	r := newMQTTRun(t, broker.Addr(), output.BatchLimits{MaxSamples: 2, MaxBody: 1 << 20})
	r.h.append(largeBirth(), bulk(0))
	r.start()
	r.waitDelivered()

	bodies := broker.Bodies()
	if len(bodies) != 1 || !slices.Equal(bodySamples(t, bodies[0]), []string{"temp=10"}) {
		t.Errorf("%d publishes, want one with the sample", len(bodies))
	}
	assertOneError(t, r.h.logs, "kind=birth", "device=press-07", "limit=4096")
	if msg, _ := r.out.LastError(); !containsAll(msg, "birth", "press-07", "4096") {
		t.Errorf("LastError() = %q, want the dropped birth and the limit", msg)
	}
}

func TestNewMQTTValidatesTheConfig(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(c *output.MQTTConfig)
		ok     bool
	}{
		{name: "complete", mutate: func(*output.MQTTConfig) {}, ok: true},
		{name: "defaults", mutate: func(c *output.MQTTConfig) { c.Clock, c.Logger, c.OnReconnect, c.Rand = nil, nil, nil, nil }, ok: true},
		{name: "no id", mutate: func(c *output.MQTTConfig) { c.ID = "" }},
		{name: "no client id", mutate: func(c *output.MQTTConfig) { c.ClientID = "" }},
		{name: "no resolver", mutate: func(c *output.MQTTConfig) { c.Resolver = nil }},
		{name: "no batcher", mutate: func(c *output.MQTTConfig) { c.Batcher = nil }},
		{name: "no broker", mutate: func(c *output.MQTTConfig) { c.Settings.Broker = nil }},
		{name: "no topic", mutate: func(c *output.MQTTConfig) { c.Settings.Topic = "" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := newMQTTRun(t, "127.0.0.1:1883", output.BatchLimits{MaxSamples: 1, MaxBody: 1 << 20}).config()
			tt.mutate(&cfg)

			out, err := output.NewMQTT(cfg)
			if (err == nil) != tt.ok || (out != nil) != tt.ok {
				t.Errorf("NewMQTT() = %v, %v, want ok %t", out, err, tt.ok)
			}
		})
	}
}
