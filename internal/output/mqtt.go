package output

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/getlaraplate/laraedge/internal/clock"
	"github.com/getlaraplate/laraedge/internal/mqttconn"
)

// MQTTConfig configures an MQTT output. There is deliberately no way to
// disable TLS certificate verification.
type MQTTConfig struct {
	// ID is the output id, used in logs.
	ID string
	// ClientID is the client id on the broker
	// (mqttconn.Output.EffectiveClientID).
	ClientID string
	// Settings are the parsed settings of the output.
	Settings mqttconn.Output
	// Resolver resolves the password at every connection.
	Resolver SecretResolver
	// Batcher seals the batches of this output.
	Batcher *Batcher
	// Clock times the backoff and the suspension; nil means clock.Real().
	Clock clock.Clock
	// Logger receives the output's logs; nil means slog.Default().
	Logger *slog.Logger
	// OnReconnect is called, from Run, on the first confirmation after
	// Backoff or SuspendedAuth (ruling R5). It must not block for long.
	OnReconnect func()
	// Rand returns the jitter in [0, 1); nil means math/rand/v2.
	Rand func() float64
	// Timeout bounds a connection and a publish; zero means 30 seconds. Only
	// tests set it.
	Timeout time.Duration
}

// MQTT is the laraplate-mqtt output: a Loop over the sealed batches of its
// Batcher whose Sender publishes each one to an MQTT 5 broker at QoS 1 and
// maps the answer to an Outcome.
type MQTT struct {
	sender *mqttSender
	loop   *Loop
}

var _ Output = (*MQTT)(nil)

// NewMQTT validates cfg and returns the output. Nothing is sent, and no
// connection opened, before Run.
func NewMQTT(cfg MQTTConfig) (*MQTT, error) {
	if cfg.ID == "" {
		return nil, errors.New("output: mqtt output without id")
	}

	missing := ""
	switch {
	case cfg.ClientID == "":
		missing = "client id"
	case cfg.Settings.Broker == nil:
		missing = "broker"
	case cfg.Settings.Topic == "":
		missing = "topic"
	case cfg.Resolver == nil:
		missing = "secret resolver"
	case cfg.Batcher == nil:
		missing = "batcher"
	}

	if missing != "" {
		return nil, fmt.Errorf("output %s: no %s", cfg.ID, missing)
	}

	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = mqttTimeout
	}

	s := &mqttSender{
		id:       cfg.ID,
		clientID: cfg.ClientID,
		settings: cfg.Settings,
		resolver: cfg.Resolver,
		limiter:  cfg.Batcher,
		log:      log,
		timeout:  timeout,
	}

	loop := NewLoop(LoopConfig{
		ID:          cfg.ID,
		Sender:      s,
		Batcher:     cfg.Batcher,
		Clock:       cfg.Clock,
		Logger:      log,
		OnReconnect: cfg.OnReconnect,
		Rand:        cfg.Rand,
	})

	return &MQTT{sender: s, loop: loop}, nil
}

// Run sends the batches of the output until ctx is done, then closes the
// connection to the broker and returns nil; call it once. A batch is
// confirmed only by a PUBACK with reason 0x00; one cut short by the end of
// ctx stays in flight and is resent identical after a restart. A callback of
// the library that reports the end of the connection may still log just after
// Run has returned.
func (m *MQTT) Run(ctx context.Context) error {
	defer m.sender.close()

	return m.loop.Run(ctx)
}

// ReloadCredentials makes the output connect again, with the password and the
// TLS files read again, the next time it prepares to seal a batch, and ends a
// suspension at once (bootstrap reload, SIGHUP). An output that already waits
// for the records of a batch still sends that one on the current connection.
func (m *MQTT) ReloadCredentials() {
	m.loop.ReloadCredentials()
}

// State returns the current sending state.
func (m *MQTT) State() State {
	return m.loop.State()
}

// LastConfirmation returns when the last batch was confirmed, zero before any.
func (m *MQTT) LastConfirmation() time.Time {
	return m.loop.LastConfirmation()
}

// SettleFailures returns how many times settling a batch failed
// (Loop.SettleFailures).
func (m *MQTT) SettleFailures() uint64 {
	return m.loop.SettleFailures()
}

// LastError returns the last error, a short text without secrets, and when
// it happened; empty before any.
func (m *MQTT) LastError() (string, time.Time) {
	return m.loop.LastError()
}
