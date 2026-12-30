---
status: completed
created_on: 2026-12-30
---
# MQTT Output Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax. Tick each step when it is done, in the same work block.

**Goal:** the built-in output `laraplate-mqtt`: it publishes the sealed `laraplate-machine/1` batches to an MQTT 5 broker at QoS 1 and confirms a batch only when the broker says it took it.

**Architecture:** the broker, `auth` and `tls` parsing of the `mqtt` input moves to a package both sides import, `internal/mqttconn`, which also parses the output's `config`. `internal/output` gains an `mqttSender` (`Sender` + `preparer`) on `paho.golang`, wrapped by `MQTT` as `httpSender` is by `HTTP`; the delivery loop is unchanged. The `Batcher` gains an effective body limit the sender lowers to what the broker announces.

**Tech Stack:** Go 1.27; `github.com/eclipse/paho.golang` v0.24.0, packages `paho` and `packets`; `mochi-mqtt` v2.7.9 in tests (already a dependency).

**Spec:** `../specs/2026-12-30-mqtt-output-design.md` (approved 2026-12-30).

## Delivery status (2026-12-30): shipped

The `laraplate-mqtt` output is delivered on branch `feat/mqtt-output`: the broker settings shared with the `mqtt`
input in `internal/mqttconn`, the output's configuration, the batcher's body limit, the MQTT 5 sender on
`paho.golang` v0.24.0, the supervisor, the documentation and the example in `examples/mqtt-output`. Every check of
Task 8 Step 5 passes. The end-to-end test `TestMQTTOutput` runs the real binary against a TLS broker that stops and
restarts: no gap, no sample lost or repeated.

**Manual run (2026-12-30).** Mosquitto 2.0.23 in Docker with TLS, one user per side and an ACL; the agent with the
`simulated` input (sped up, `batch.max_wait: 1s`); `mes:machine-bridge` on a Laraplate with a throwaway SQLite
database.

| Situation | Result |
|---|---|
| Bridge never started | `PUBACK 0x10`, `backoff`, records kept; delivery resumed 7 s after the bridge started |
| Write rule removed from the ACL, broker reloaded | `PUBACK 0x87`, `suspended_auth`, nothing dropped; resumed after the rule was restored and the agent got `SIGHUP` |
| `message_size_limit 20000`, 22 s of backlog | `PUBACK 0x95` for packets of 36887 and 20819 bytes; batches split from 374 to 187 records and from 202 to 101 |
| `max_packet_size 20000`, 22 s of backlog | announced to the agent: bodies limited to 19956 bytes, none refused |

In all 43 messages stored, `source_seq` 0 to 42 without a gap, 1481 samples, piece counters without a jump, no loss
marker.

- **Divergences and rulings.**
  - The manual run used the `simulated` example with the new output instead of `examples/mqtt-output` as it is: its
    broker, user and CA file are placeholders.
  - `TestLimitBodyWithManyLossMarkers` appends records while markers remain: markers travel only with records, so
    the four records planned cannot carry 200 markers.
  - The CONNECT announces Receive Maximum 1: the client never subscribes, and the library otherwise allocates about
    512 KiB per connection.
  - A shutdown during a publish closes the socket without a `DISCONNECT`. There is no Will and the session does not
    outlive the connection, so nothing depends on it.
  - A device event (`birth`, `death`) too large for the broker is dropped with an error log line and no loss marker:
    the losses of the protocol count samples only. The change is in the shared batcher, so the HTTP and plugin
    outputs log it too.
  - Test fixes outside the feature: a fake backend that answered an implicit `200` to a cancelled request
    (`TestHTTPRunReturnsOnCancel`), and, through their own pull requests, two Sparkplug tests.
- **Left as they are.** The library allocates the length a packet declares (up to 256 MiB) before reading it, so a
  hostile broker the operator configured can exhaust the memory. The password and token resolution of the MQTT and
  HTTP senders stay two similar functions.

**Documented in:** `docs/CONFIGURATION.md` ("MQTT output"), `docs/USAGE.md` ("Network" and the troubleshooting
table), `README.md`, `examples/mqtt-output`.

## Global Constraints

- AGPL-3.0 repo, no CGO. Branch `feat/mqtt-output`, worktree `.worktrees/mqtt-output`; the user merges the pull request.
- One new dependency: `github.com/eclipse/paho.golang` v0.24.0, approved with the spec, taken under the EDL-1.0 (BSD-3-Clause). Never `autopaho`.
- Before every commit: `gofmt -l .` empty, `go vet ./...`, `go vet -tags e2e ./...`, `go test -race` on the packages touched. Before the end of a task: `go test -race ./...`, `GOARCH=386 CGO_ENABLED=0 go test ./internal/...`, `GOOS=windows go vet ./...`.
- Tests wait for events (channels, `clock.Fake.BlockUntil`, the broker's `Wait*`), never for a duration, and assert no duration. A test of a time limit injects a short one and asserts only the outcome. No assertion on operating system error texts: they differ on Windows.
- QoS 1, retain off, no message expiry, one batch in flight; clean start, session expiry 0; keepalive 30 seconds; 30 seconds to connect and 30 for a publish; TLS 1.2 or later, always verified, no option to skip it.
- The PUBLISH carries no property at all (R3).
- Secrets only as `secret://`. No log, error or status text holds the password or the payload; a refused setting is named by its path, never with its value; the broker's reason string is logged at `debug` only.
- No `Co-Authored-By` trailer in commits. Never bump the stack's submodule pointer.

## Decisions taken in this plan

- **R1. Aliases keep the input unchanged.** `internal/input/mqtt` keeps its exported names (`Auth`, `TLS`, `SchemePlain`, ...) as aliases of `mqttconn`, so its tests stay as they are except for the import path of `mqtttest`: they prove the move changed nothing.
- **R2. The output's `config` is parsed in `mqttconn`,** not in `config` or `output`: `internal/config`, `internal/input/mqtt` (client ids) and `internal/supervisor` all need it, and `mqttconn` imports only `docrules`.
- **R3. No property on the PUBLISH.** Mochi copies the properties of a PUBLISH into its `PUBACK` and then sends its internal code `0x01`, which is no success under O5; without properties it sends the short form, `0x00`.
- **R4. `CheckBuild` accepts the type only in Task 6,** together with the code that runs it. Until then a document with `laraplate-mqtt` stays refused.
- **R5. The supervisor learns the agent id** (`supervisor.Config.AgentID`), which it lacks today and the default client id needs.
- **R6. Body limit.** The largest body for an announced packet size `m` is `m - 10 - len(topic)` in bytes: fixed header 1, remaining length at most 4, topic length 2, packet id 2, properties length 1. Less than 4096 is refused (spec section 6).

## Review Focus

- The broker closes an idle connection overnight: the next batch goes out in one `Send`, on a new connection, with no backoff. Test in Task 5.
- A broker that refuses the client certificate under TLS 1.3 answers after the handshake, so it looks like a connection closed before the `CONNACK`: the reason must name the certificate too, not only MQTT 5. Test in Task 4.
- The operator corrects the topic while a refused batch is in flight: the same batch, same `message_id`, goes to the new topic. Test in Task 6.
- A second agent with the same client id takes the session while the output is idle: one error naming the client id, and the output recovers. Test in Task 5.
- A body exactly at the broker's limit is sent, one byte more is split; the topic counts in bytes, not characters. Tests in Tasks 4 (limit) and 5 (publish).

## File structure

| File | Responsibility |
|---|---|
| `internal/mqttconn/mqttconn.go` | broker URL, `Auth`, `TLS`: parsing with a path prefix, TLS configuration, verification errors |
| `internal/mqttconn/output.go` | the `config` object of a `laraplate-mqtt` output and its client id |
| `internal/mqttconn/mqtttest/` | the mochi broker (moved), plus `scripted.go`, the scripted broker |
| `internal/output/mqtt.go` | `MQTT`, `MQTTConfig`, `NewMQTT`, `Run` and the accessors |
| `internal/output/mqtt_sender.go` | `mqttSender`: `prepare`, `Send`, `ReloadCredentials`, connect and close |
| `internal/output/mqtt_outcome.go` | pure functions from a broker's answer to an `Outcome` |

---

### Task 1: The shared package `mqttconn`

**Files:**
- Create: `internal/mqttconn/mqttconn.go`, `internal/mqttconn/mqttconn_test.go`
- Move: `internal/input/mqtt/mqtttest/` to `internal/mqttconn/mqtttest/` (`git mv`)
- Modify: `internal/input/mqtt/config.go`, `internal/input/mqtt/client.go`; the `mqtttest` import in `internal/input/mqtt/*_test.go`, `internal/e2e/mqtt_test.go`, `cmd/laraplate-edge/mqtt_test.go`; the package comment of `mqtttest`

**Interfaces:**
- Produces:
  - `const SchemePlain, SchemeTLS, DefaultPortPlain, DefaultPortTLS, SecretScheme`, `type Auth`, `type TLS`: moved with their fields and comments.
  - `func ParseBroker(fields map[string]json.RawMessage, prefix string) (*url.URL, error)`, `func ParseAuth(raw json.RawMessage, prefix string) (*Auth, error)`, `func ParseTLS(raw json.RawMessage, prefix string) (*TLS, error)`. `prefix` is what comes before the field name: `"connection."` for the input, `"outputs.0.config."` for an output.
  - `func ObjectFields(raw json.RawMessage, name string) (map[string]json.RawMessage, error)`, `func StringField(fields map[string]json.RawMessage, name, key string, dst *string) error`, `func SortedKeys(m map[string]json.RawMessage) []string`.
  - `func TLSConfig(settings *TLS) (*tls.Config, error)`, returning `ErrCAFile` or `ErrClientCertificate`; `func IsVerificationError(err error) bool`, the four `errors.As` checks of `connectError`.
- The input maps `ErrCAFile` and `ErrClientCertificate` to its own `errCAFile` and `errClientCertificate`, whose texts do not change.

- [x] **Step 1: Write the failing tests** in `mqttconn_test.go`: `TestParseBrokerNamesThePrefix`, `TestParseAuthNamesThePrefix`, `TestParseTLSNamesThePrefix`, tables run with the prefixes `connection.` and `outputs.0.config.`, asserting whole messages. Rows: missing broker (`<prefix>broker: required`), credentials in the URL, a path, an empty port, `mqtts://b` giving `b:8883`, `mqtt://[::1]` giving `[::1]:1883`, a plain password (`<prefix>auth.password: must be a secret:// reference`), `cert_file` alone (`<prefix>tls.cert_file: needs key_file`), an unknown key. `TestTLSConfig`: a missing CA file is `ErrCAFile`; `MinVersion` is TLS 1.2 and `InsecureSkipVerify` false in every case.
- [x] **Step 2: Run** `go test ./internal/mqttconn/`. Expected: FAIL, undefined functions.
- [x] **Step 3: Move the code** and leave the aliases of R1. No message of the input changes.
- [x] **Step 4: Run** `go test -race ./internal/mqttconn/... ./internal/input/mqtt/... ./cmd/laraplate-edge/` and `go vet -tags e2e ./...`. Expected: PASS. `git diff -M` on `internal/input/mqtt/*_test.go` shows import lines only.
- [x] **Step 5: Commit** `refactor(mqtt): share the broker settings and the test broker between input and output`.

### Task 2: The output's configuration

**Files:**
- Create: `internal/mqttconn/output.go`, `internal/mqttconn/output_test.go`
- Modify: `schema/laraplate-edge-config-1.schema.json`, `internal/config/config.go` (constant), `internal/config/build_components.go`, `internal/input/mqtt/driver.go` (`CheckClientIDs`)
- Test: `internal/config/config_test.go`, `internal/config/processors_test.go`, `internal/input/mqtt/clientid_test.go`

**Interfaces:**
- Consumes: the parsing functions of Task 1; `docrules.IsLoopbackHost`, `docrules.UnknownKey`.
- Produces:
  - `config.OutputLaraplateMQTT = "laraplate-mqtt"`.
  - `type Output struct { Broker *url.URL; Topic, ClientID string; Auth *Auth; TLS *TLS }`; `ClientID` is the document's, empty when not set.
  - `func ParseOutput(raw json.RawMessage, prefix string) (Output, error)`.
  - `func (o Output) EffectiveClientID(agentID, outputID string) string`: the document's, else `laraplate-edge-<agent_id>-OUT-<output_id>`.

- [x] **Step 1: Write the failing tests.** `TestParseOutput`, prefix `outputs.0.config.`, whole messages:

| `config` | Result |
|---|---|
| the example of spec section 5 | every field set |
| no `topic` | `outputs.0.config.topic: required` |
| topic `a/+/b`, `a/#` | `outputs.0.config.topic: must not contain + or #` |
| topic with NUL | `outputs.0.config.topic: must not contain a NUL character` |
| topic `$SYS/x` | `outputs.0.config.topic: must not start with $` |
| topic of 65535 bytes, of 65536 | accepted; `outputs.0.config.topic: must not exceed 65535 bytes` |
| `mqtt://broker.plant.example` | `outputs.0.config.broker: must use mqtts (mqtt is accepted only for a loopback host)` |
| `mqtt://localhost`, `mqtt://127.0.0.1`, `mqtt://[::1]` | accepted |
| `tls` with `mqtt://localhost` | `outputs.0.config.tls: needs an mqtts:// broker` |
| `client_id: ""` | `outputs.0.config.client_id: must not be empty` |
| `qos: 0` | `outputs.0.config.qos: unknown field` |

  In `internal/config`: `laraplate-mqtt` without `config` gives `outputs.0.config: is required`; with `url` or `token`, `outputs.0.url: is not allowed` and `outputs.0.token: is not allowed`; a bad topic appears among the messages of `config.Parse`; a plain password gives a message at `outputs.0.config.auth.password`, once, and no message holds the value; `config` on `laraplate-http` stays refused. In `clientid_test.go`, new rows of `TestCheckClientIDs`: an output and an input on one broker with the same explicit id; two outputs with the same id; an output's default id against an input whose id is `out-x`: no message. The expected message of the first: `outputs.0.config.client_id: output "out" has the same broker and client id as input "a" (inputs.0); every mqtt input and output needs its own client id on a broker`. The input against input message does not change.
- [x] **Step 2: Run** `go test ./internal/mqttconn/ ./internal/config/ ./internal/input/mqtt/`. Expected: FAIL.
- [x] **Step 3: Implement.** Schema: `config` allowed for `^(plugin:|laraplate-mqtt$)`, `url` and `token` refused for the same types, `config` required for `laraplate-mqtt`, its description updated. `builder.output` calls `ParseOutput` with `p.key("config").String() + "."` when the type matches and `config` is present, and appends the message unless `checkConfigSecrets` already added one for this output. `CheckClientIDs` walks the inputs, then the outputs, with one map; a `config` that does not parse is skipped.
- [x] **Step 4: Run** the same packages with `-race`. Expected: PASS, with the "mqtt still refused" and "mqtt output" cases of `CheckBuild` still refusing the type; give their documents a valid `config` and no `url` or `token`.
- [x] **Step 5: Commit** `feat(config): validate the laraplate-mqtt output`.

### Task 3: The batcher's effective body limit

**Files:**
- Modify: `internal/output/batch.go`
- Test: `internal/output/batch_test.go`

**Interfaces:**
- Produces:
  - `func (bt *Batcher) LimitBody(n int) bool`: the batches sealed from now on fit the smaller of `BatchLimits.MaxBody` and `n`; `n <= 0` removes the limit. It returns whether the effective limit is below `BatchLimits.MaxBody`. Called from the output's sending goroutine only, like `Next`.
  - `func (bt *Batcher) MaxBody() int`: the effective limit.

- [x] **Step 1: Write the failing tests:**
  - `TestLimitBodyShapesTheNextBatches`: six bulk records, `LimitBody(envelopeSize of three)`; the bodies of all the batches fit and together hold the six records in order, with no loss marker.
  - `TestLimitBodyWithManyLossMarkers`: 200 pending markers and four records under a limit that holds one record and about 20 markers; after confirming until the buffer is empty, every record and every marker has been delivered once and every body fits.
  - `TestLimitBodyLeavesTheBatchInFlight`: a batch sealed before `LimitBody` is returned unchanged by `Next`.
  - `TestLimitBodyRemoved`: `LimitBody(0)` returns false and `MaxBody()` is the configured limit; a limit above the configured one changes nothing.
- [x] **Step 2: Run** `go test ./internal/output/ -run LimitBody`. Expected: FAIL, undefined.
- [x] **Step 3: Implement**; `fit` and `reject` use `MaxBody()`. If markers alone never leave room for a record at some step of `fit`, the halving already there handles it: do not change the algorithm.
- [x] **Step 4: Run** `go test -race ./internal/output/`. Expected: PASS.
- [x] **Step 5: Commit** `feat(output): let a sender lower the body limit of the next batches`.

### Task 4: The sender connects

**Files:**
- Create: `internal/output/mqtt_sender.go`, `internal/output/mqtt_outcome.go`, `internal/output/mqtt_sender_test.go` (package `output`), `internal/mqttconn/mqtttest/scripted.go`
- Modify: `go.mod`, `go.sum`

**Interfaces:**
- Consumes: `mqttconn.Output`, `mqttconn.TLSConfig`, `mqttconn.IsVerificationError`, `Batcher.LimitBody`, `Batcher.MaxBody`, `SecretResolver`.
- Produces:
  - The scripted broker: `type Answer struct { Packet io.WriterTo; Raw []byte; Close bool }` (nothing set: no answer), `type Script struct { Connect func(attempt int, p *packets.Connect) Answer; Publish func(attempt int, p *packets.Publish) Answer }`, attempts from 1; `func StartScripted(t testing.TB, s Script) *Scripted` with `Addr() string`, `Connects() int`, `Bodies() [][]byte`, `Send(p io.WriterTo)` (to the open connection), `WaitClosed()` (the client closed the connection). A nil function accepts.
  - `type bodyLimiter interface { LimitBody(int) bool; MaxBody() int }`.
  - `mqttSender` with fields `id, clientID string`, `settings mqttconn.Output`, `resolver SecretResolver`, `limiter bodyLimiter`, `log *slog.Logger`, `timeout time.Duration` (30 s; tests shorten it); methods `prepare(ctx) (Outcome, bool)`, `connect(ctx) (Outcome, bool)`, `close()`, `ReloadCredentials()`.
  - `func connackOutcome(code byte) Outcome`, `func connectErrorOutcome(err error, clientCert bool) Outcome`.

- [x] **Step 1: Add the dependency:** `go get github.com/eclipse/paho.golang@v0.24.0`, then `go mod tidy` once the code imports it. Check that `go.mod` gains only that line and `go mod why github.com/gorilla/websocket` names no new path into the agent through `autopaho`.
- [x] **Step 2: Write the failing tests,** all against `StartScripted` unless said:
  - `TestMQTTConnectOutcomes`, one row per line of the spec's `CONNACK` table: `0x86`, `0x87`, `0x8A`, `0x8C` are `Suspend`; `0x84`, a 3.1.1 refusal (`Raw: 20 02 00 01`) and a close before the `CONNACK` are `Retry` with a reason containing `MQTT 5`; `0x88`, `0x97` and no answer are `Retry`; maximum QoS 0 is `Retry` and logs an error.
  - `TestMQTTConnectPacket`: clean start, session expiry absent or 0, keepalive 30, the client id, user and password; no user or password flag when anonymous.
  - `TestMQTTAuthMethodDoesNotPanic`: a `CONNACK` with an authentication method connects; an `AUTH` packet before it ends in an outcome.
  - `TestMQTTBodyLimit`: announced `m` with the topic `plant/é/gw`: `MaxBody()` is `m - 10 - len(topic)`, the warning appears once for that connection and names the limit; no announcement gives the configured limit; room of 4095 is `Retry` with an error log, 4096 connects.
  - `TestMQTTUnresolvedPasswordSuspends`, `TestMQTTUnreadableCASuspends`: no connection is attempted.
  - `TestMQTTTLS`, with `mqtttest.Start` and TLS: with the CA it connects; without it `Retry` with its own reason. `TestMQTTRefusedClientCertificate`: a TLS 1.3 listener in the test that requires a client certificate of another CA: `Retry`, and the reason contains `certificate`.
  - `TestMQTTReloadReconnects`: `prepare` twice gives one `CONNECT`; after `ReloadCredentials` the next `prepare` closes the connection and sends a second one with the newly resolved password.
  - `TestMQTTCancelledConnect`: a broker that never answers; cancelling the context ends `prepare`, and `WaitClosed` returns.
- [x] **Step 3: Run** `go test ./internal/output/ -run MQTT`. Expected: FAIL.
- [x] **Step 4: Implement.** What the library does not make obvious:
  - Dial with `tls.Dialer` or `net.Dialer` under a context of `timeout`, wrap the connection with `packets.NewThreadSafeConn`, and close it from a `context.AfterFunc` on that context until `Connect` has returned: a blocked write is not interrupted otherwise. If the function already ran, the attempt failed even when `Connect` returned no error.
  - `ClientConfig`: `PacketTimeout` twice `timeout`, so the sender's own limit always comes first; an `AuthHandler` whose `Authenticated` does nothing and whose `Authenticate` returns a non-nil `*paho.Auth` with non-nil `Properties`; `OnServerDisconnect` and `OnClientError` both send, without blocking, to one buffered channel per connection that carries the cause of its end.
  - The reason of an outcome is written here and holds no text of the broker. A connection closed before the `CONNACK` says that the broker may not support MQTT 5 and, when `cert_file` is set, that it may have refused the client certificate.
  - `close` sets a write deadline of 2 seconds, sends a normal `DISCONNECT` and waits for the client's end. It is safe without a connection.
- [x] **Step 5: Run** `go test -race ./internal/output/ ./internal/mqttconn/...`. Expected: PASS.
- [x] **Step 6: Commit** `feat(output): connect to an MQTT 5 broker`.

### Task 5: Publishing and the output type

**Files:**
- Create: `internal/output/mqtt.go`, `internal/output/mqtt_test.go` (package `output_test`)
- Modify: `internal/output/mqtt_sender.go`, `internal/output/mqtt_outcome.go`, `internal/output/mqtt_sender_test.go`, `internal/mqttconn/mqtttest/broker.go`

**Interfaces:**
- Consumes: Task 4; `NewLoop`, the `harness` of `batch_test.go`.
- Produces:
  - `type MQTTConfig struct { ID, ClientID string; Settings mqttconn.Output; Resolver SecretResolver; Batcher *Batcher; Clock clock.Clock; Logger *slog.Logger; OnReconnect func(); Rand func() float64; Timeout time.Duration }`; `Timeout` is a test seam, zero means 30 seconds.
  - `func NewMQTT(cfg MQTTConfig) (*MQTT, error)`; `*MQTT` has the methods of the supervisor's `outputLoop` and no `ClockOffset`.
  - `func pubackOutcome(code byte, topic string) Outcome`, `func disconnectOutcome(code byte) Outcome`; `Status` stays 0.
  - `mqtttest.Options.DenyPublish []string` and `(*Broker).SetPublishDenied(topics ...string)`, used by `OnACLCheck` when `write`.

- [x] **Step 1: Write the failing sender tests** in `mqtt_sender_test.go`:
  - `TestMQTTPublishOutcomes`, one row per line of the spec's `PUBACK` table, with whether the connection stays open: `0x00` `Confirmed`, open; `0x10` `Retry`, open, reason containing `no bridge is subscribed`; `0x87` `Suspend`, closed, reason containing the topic; `0x95` `Split`, open; `0x97` `Retry`, open; `0x90`, `0x99`, `0x83` and `0x01` `Retry`, closed, error log; no answer within the limit and a dropped connection `Retry`, closed.
  - `TestMQTTDisconnectWhilePublishing`: the broker answers a PUBLISH with a `DISCONNECT`: `0x87` `Suspend`, `0x95` `Split`, `0x8B` `Retry`, `0x8E` `Retry` with an error log naming the client id. Run each 50 times: the cause reaches the sender on another goroutine.
  - `TestMQTTPublishPacket`: QoS 1, retain off, the configured topic, no property, payload equal to the batch's body.
  - `TestMQTTBodyAtTheLimit`: a body of exactly `MaxBody()` is published, and the packet on the wire is not larger than announced; one byte more is `Split` and nothing is published.
  - `TestMQTTIdleConnectionLost`: the broker drops the idle connection; the next `Send` connects again and is `Confirmed`. When that connection is refused with `0x87`, the outcome is `Suspend`. When it announces a limit below the body, `Split`.
  - `TestMQTTTakenOverWhileIdle`: `DISCONNECT 0x8E` without a publish: one error log with the client id; the next `Send` is `Confirmed`.
- [x] **Step 2: Write the failing loop tests** in `mqtt_test.go`, with `mqtttest.Start` and the fake clock:
  - `TestMQTTDeliversAndConfirms`: three batches arrive in order, bodies identical, the buffer empties, `LastConfirmation` is set.
  - `TestMQTTResendsTheSameBatch`: the broker stops and the output reaches `backoff`; `Restart`, advance the clock; the same `message_id` and body arrive and `OnReconnect` runs once.
  - `TestMQTTDeniedTopicSuspends`: `DenyPublish` gives `suspended_auth` with an empty loss list; `SetPublishDenied()` and `ReloadCredentials` deliver the batch.
  - `TestMQTTWrongPasswordSuspends`, and the password appears in no log line and in no `LastError`.
  - `TestMQTTRunStops`: `Run` returns nil while idle, during a connect that gets no answer and during a publish that gets none (scripted broker); each time `WaitClosed` returns and the batch is still in flight after a restart of the harness.
  - `TestMQTTLimitLoweredBetweenConnections` (scripted broker): the first connection has no limit and drops at the publish of four records; the second announces room for two: all four arrive, no loss marker.
  - `TestNewMQTTValidatesTheConfig`: no id, client id, resolver, batcher, broker or topic is an error.
- [x] **Step 3: Run** `go test ./internal/output/ -run MQTT`. Expected: FAIL.
- [x] **Step 4: Implement.** `Send`: connect again once when the client is done; `Split` when the body exceeds `MaxBody()`; publish under a context of `timeout` whose `AfterFunc` closes the connection, stopped before the context is cancelled. A response decides by its code even when the library returns an error with it. Without a response and with the context still live, wait for the cause of the end of the connection until that same context ends. `Run` defers `close`. The `0x8E` error is logged where the `DISCONNECT` arrives, so also when idle.
- [x] **Step 5: Run** `go test -race -count=5 ./internal/output/ ./internal/mqttconn/...`. Expected: PASS.
- [x] **Step 6: Commit** `feat(output): publish batches to MQTT and confirm them from the PUBACK`.

### Task 6: Running it in the agent

**Files:**
- Modify: `internal/config/check.go`, `internal/supervisor/supervisor.go`, `cmd/laraplate-edge/run.go`
- Test: `internal/config/config_test.go`, `internal/config/processors_test.go`, `internal/supervisor/mqtt_output_test.go` (create), `cmd/laraplate-edge/main_test.go`

**Interfaces:**
- Consumes: `output.NewMQTT`, `mqttconn.ParseOutput`, `EffectiveClientID`.
- Produces: `supervisor.Config.AgentID string`.

- [x] **Step 1: Write the failing tests.** `CheckBuild` accepts `laraplate-mqtt` and still refuses a keystore reference in its `auth.password`. In the supervisor, with `mqtttest`:
  - `TestMQTTOutputDelivers`: a `simulated` input and the output; the envelopes arrive from the client `laraplate-edge-agent-7-OUT-main`; the output's status has its type and no clock offset.
  - `TestMQTTOutputUnreachableBrokerApplies`: with the broker stopped, `Apply` returns `applied` and the output goes to `backoff`.
  - `TestMQTTOutputTopicChangeKeepsTheBatch`: a denied topic suspends the output; applying a document with an allowed topic delivers the same `message_id` on the new topic.
  - `TestMQTTOutputRemovedClosesTheConnection`.
  - In `cmd/laraplate-edge`: `config validate` accepts the example of spec section 5, and refuses an input and an output with one broker and one client id.
- [x] **Step 2: Run** `go test ./internal/config/ ./internal/supervisor/ ./cmd/laraplate-edge/`. Expected: FAIL.
- [x] **Step 3: Implement.** `startOutput` chooses by type: plugin, `laraplate-mqtt`, else HTTP. `run.go` passes `boot.AgentID`. Update the comments of `CheckBuild`, `outputLoop`, `runningOutput` and `Config.Check`.
- [x] **Step 4: Run** `go test -race ./...`. Expected: PASS.
- [x] **Step 5: Commit** `feat(supervisor): run the laraplate-mqtt output`.

### Task 7: End to end

**Files:**
- Create: `internal/e2e/mqtt_output_test.go` (`//go:build e2e && unix`)
- Modify: `internal/e2e/e2e_test.go` (`agentEnv`, `checkOutput`: the broker password)

**Interfaces:**
- Consumes: `newBackend`, `checkDelivery`, `waitFor`, `startAgent`, the document of `configDocument`, `mqtttest`.

- [x] **Step 1: Write the test** `TestMQTTOutput`. The broker has TLS, one user and its password from `secret://env/`. A small relay in the test plays the bridge: it posts every payload the broker received on the topic, in order, to the fake backend's ingest route, which already checks the schema and that a `message_id` keeps its body and seq. Sequence: wait for batches; stop the broker; wait for the output in `backoff` on `/status`; restart; wait for new batches; stop the agent; relay the rest; `checkDelivery` (no gap in `source_seq`, no sample lost or repeated, no loss marker) and `checkOutput` (now also without the broker password).
- [x] **Step 2: Run** `go test -tags e2e -race ./internal/e2e -run TestMQTTOutput -count=3`. Expected: PASS. The feature exists already, so prove the test can fail: with `pubackOutcome` changed to confirm every code and the topic denied, no batch may be counted as delivered; then restore it.
- [x] **Step 3: Run** `go test -tags e2e -race ./internal/e2e`. Expected: PASS.
- [x] **Step 4: Commit** `test(e2e): deliver through an MQTT broker across its restart`.

### Task 8: Documentation, the manual run, closing

**Files:**
- Create: `examples/mqtt-output/bootstrap.yaml`, `examples/mqtt-output/config.yaml`
- Modify: `docs/CONFIGURATION.md`, `docs/USAGE.md`, `README.md`, this plan, `docs/superpowers/plans/INDEX.md`, `docs/superpowers/specs/2026-12-30-mqtt-output-design.md`, `docs/superpowers/specs/2026-11-06-mqtt-driver-design.md` (a note at M2 that the output uses another library)
- Test: `cmd/laraplate-edge/main_test.go`

- [x] **Step 1: Example.** A `simulated` input and the output of spec section 5, with comments; a test runs `config validate` on it.
- [x] **Step 2: `CONFIGURATION.md`.** The output table (`type`, `url`, `token`, `config`); a section "MQTT output" with the settings, the outcome tables in the operator's words, and every limit of spec section 9, Mosquitto's `max_queued_messages` with its 33 minutes included; the client id rule; the row removed from "What this build refuses".
- [x] **Step 3: `USAGE.md` and `README.md`.** The features list; "Network" (the agent needs only the broker's port); the clock metric, absent for this output; troubleshooting rows for: no bridge subscribed, topic not authorized, credentials refused, certificate not verified, the broker may not support MQTT 5, client id taken over.
- [x] **Step 4: Manual run,** before the release: Mosquitto 2.0 in Docker with TLS, one user per side and an ACL, the example's agent, and `php artisan mes:machine-bridge` on a local Laraplate with a source whose topic matches. Check: messages stored without a gap; the bridge never started gives `backoff` and nothing lost; an ACL refusal gives `suspended_auth`; a `message_size_limit` of 20000 bytes loses no record. Record commands and results in the delivery status. Use a local development database, never a customer's, and leave its configuration as it was.
- [x] **Step 5: Whole suite:** `gofmt -l .`, `go vet ./...`, `go vet -tags e2e ./...`, `go test -race ./...`, `go test -tags e2e -race ./internal/e2e`, `GOARCH=386 CGO_ENABLED=0 go test ./...`, `GOOS=windows go vet ./...`, `GOOS=linux GOARCH=arm GOARM=7 CGO_ENABLED=0 go build ./...`, `go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...`.
- [x] **Step 6: Close.** `status: completed`, `## Delivery status (date)` with the divergences and `**Documented in:**`; commit `docs: the laraplate-mqtt output`; open the pull request.

## After this plan

- A pull request on `larames`: the queue limits of spec section 9 in "Broker setup" of `MACHINE_CONNECTIVITY.md`.
- The release, only when the user asks for it.
