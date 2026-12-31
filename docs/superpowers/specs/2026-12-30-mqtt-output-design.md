# MQTT output: design

**Status:** Approved (2026-12-30). Delivered 2026-12-30 by `../plans/2026-12-30-mqtt-output.md`.

**Date:** 2026-12-30

**Parent spec:** `../../../../docs/superpowers/specs/2026-10-12-laraplate-edge-agent-design.md` (stack root), sections 6.3 to
6.8. This document settles what the parent leaves open for the `laraplate-mqtt` output; where the two disagree, this
one is newer and wins for this subject.

**Backend side:** already built. `laraplate/Modules/MES/docs/MACHINE_CONNECTIVITY.md`, chapter "MQTT": the
`mes:machine-bridge` command subscribes to the customer's broker and stores the envelopes. Nothing in Laraplate's
code changes for this work.

---

## 1. Purpose and success

Some plants let the agent reach an MQTT broker but not Laraplate over HTTPS: the machine network is closed, and the
broker is the only thing both sides can talk to. The `laraplate-mqtt` output publishes the same `laraplate-machine/1`
envelopes as `laraplate-http` to that broker, and Laraplate's bridge reads them there. The broker is a relay, not a
destination.

It succeeds when:

- a batch published by the agent is accepted by the existing bridge unchanged;
- the agent never treats as delivered a batch the broker says it refused or had nobody to give to;
- a broker that is down, refuses the credentials or refuses the topic loses nothing: the data stays in the output's
  disk buffer, under the parent's buffer rules;
- all of it is proven in CI against brokers started inside the tests.

## 2. Goals, non-goals, anti-goals

**Goals:** the output type `laraplate-mqtt`; MQTT 5; TLS with a private CA and client certificates; user and password
by secret reference; one end-to-end test with the real binary.

**Non-goals:**

- One topic per signal (Unified Namespace) or any payload other than the envelope: possible later as an output plugin.
- MQTT 3.1.1 brokers (section 3).
- Remote configuration over MQTT. The `laraplate` provider needs HTTPS to Laraplate; a plant that needs this output
  normally uses a local configuration file.
- WebSocket transport, proxies, several batches in flight, a `probe` for outputs.

**Anti-goals:** a silent loss, meaning a batch confirmed that the broker dropped; a second store of messages next to
the agent's own buffer; an option to skip certificate verification.

## 3. Approaches

| | Approach | Trade-off |
|---|---|---|
| A | MQTT 3.1.1 with `paho.mqtt.golang`, already used by the `mqtt` input | No new dependency and every broker works. But a 3.1.1 `PUBACK` carries no reason: Mosquitto answers a publish denied by its ACL, or one without subscribers, with a plain `PUBACK` and drops the message. The agent would confirm lost data. |
| **B** | **MQTT 5 with `github.com/eclipse/paho.golang`** | A second MQTT library in the binary, and the broker must speak MQTT 5 (Mosquitto 1.6 or later, EMQX, HiveMQ do). The `PUBACK` says what happened, and the `CONNACK` gives the largest packet accepted. |
| C | Both, chosen by an option | Covers old brokers too, with twice the code and tests, and keeps A's silent loss in one of the two modes. |

**Chosen: B**, by the user on 2026-12-30. C stays possible: a later `protocol` key would add the 3.1.1 mode without
changing this one. The bridge may stay on MQTT 3.1.1: the broker translates between versions.

This replaces the last sentence but one of decision M2 of `2026-11-06-mqtt-driver-design.md` ("The same client will
serve the `laraplate-mqtt` output"). The `mqtt` input keeps its library.

## 4. Decisions

| # | Topic | Decision |
|---|---|---|
| O1 | Library | `github.com/eclipse/paho.golang` v0.24.0, package `paho` only. Licence `EPL-2.0` or `EDL-1.0` (BSD-3-Clause); the agent takes it under the EDL, which meets the permissive-only rule. Read from the module's files on 2026-12-30. Its dependencies `gorilla/websocket` and `golang.org/x/net` are in `go.mod` already. |
| O2 | No `autopaho` | It brings its own reconnection loop, backoff and queue. The delivery loop (`output.Loop`) already owns all three. |
| O3 | Session | Clean start, session expiry 0. The parent says "persistent session": for a client that only publishes, all it would keep is the unconfirmed publish, and the agent already keeps that batch in `inflight` and resends it identical. The persistent session that matters is the bridge's. |
| O4 | Delivery | QoS 1, retain off, no message expiry, one batch in flight. |
| O5 | Confirmation | Only a `PUBACK` with reason `0x00`. `0x10` "no matching subscribers" is a success code in MQTT 5, but it means the broker kept nothing: here it is a retry (section 7). |
| O6 | Encryption | `mqtts://`, or `mqtt://` for a loopback host only: the same rule as `laraplate-http`. |
| O7 | Settings | In the output's `config` object. `url` and `token` are refused, as for plugin outputs. |
| O8 | Topic | One explicit, required topic. The agent does not know its source code in Laraplate, so there is no default to derive. |

## 5. Configuration

```yaml
outputs:
  - id: laraplate
    type: laraplate-mqtt
    config:
      broker: mqtts://broker.plant.example:8883
      topic: laraplate/laraplate-machine/1/gw-1
      auth: {user: agent-gw-1, password: secret://env/BROKER_PASSWORD}
      tls: {ca_file: /etc/laraplate-edge/plant-ca.crt}
```

| Field | Default | Meaning |
|---|---|---|
| `broker` | | required: `mqtts://host[:8883]`, or `mqtt://host[:1883]` when the host is loopback. No credentials, path or query in it. |
| `topic` | | required: `{prefix}/laraplate-machine/1/{source_code}`, or the source's own `mqtt_topic`. Valid UTF-8, 1 to 65535 bytes, without `+`, `#`, NUL, and not starting with `$`. |
| `client_id` | `laraplate-edge-<agent_id>-OUT-<output_id>` | unique on the broker. The upper-case part cannot occur in an input or output id, so the default never equals that of an `mqtt` input of the same agent. |
| `auth` | anonymous | `{user, password}`; `password` is a `secret://` reference |
| `tls` | system CA pool | `{ca_file?, cert_file?, key_file?, server_name?}`, as for the `mqtt` input; refused with `mqtt://` |

- `route`, `batch` and `buffer` apply as for every output. `batch.max_samples` and `batch.max_body` keep the caps of
  5000 samples and `1024KiB`. Over MQTT the backend does not check them, so these caps are what enforces them.
- An unknown field is refused and named with its path (`outputs.0.config.<field>`); a message never contains a value.
- The schema makes `config` required for this type and allowed for it. The rules above run in the first validation
  layer (`config validate` and every apply), and `CheckBuild` accepts the type.
- **Client id uniqueness.** The existing check on `mqtt` inputs covers outputs too: two components on the same broker
  with the same client id are refused, since they would disconnect each other forever. As today, `config validate`
  compares explicit ids and the apply also the default ones.
- The backend's copy of the schema checks structure only, so it accepts these documents already.

## 6. Connection

The output implements `Sender` and `preparer` of `internal/output/loop.go`, so backoff, suspension, birth after a
reconnection and metrics are the loop's, unchanged; batching gains one thing, the size limit below. It is exposed like `HTTP`: a type that wraps the sender
and its loop and closes the connection when `Run` returns.

- **When it connects.** In `prepare`, before a batch is sealed, when there is no live connection. The connection then
  stays open between batches, with a keepalive of 30 seconds, or the broker's Server Keep Alive when it sends one. If
  it drops while the output waits for data, the next `Send` connects again once before publishing; if that fails, the
  outcome is the connection's (section 7).
- **The broker's size limit shapes the batches.** The `CONNACK` may announce a maximum packet size, and `prepare` runs
  before a batch is sealed. So `prepare` gives the `Batcher` an effective body limit: the smaller of `batch.max_body` and
  the announced size less the topic and the packet overhead. It is set again at every connection, and a warning once per
  connection names it when it is below `batch.max_body`. New batches, loss markers included, are then sealed to fit.
  Splitting every batch after sealing would rewrite `inflight` many times, and could drop good records: a split keeps
  all the loss markers in the first half, so markers larger than the limit would never fit. An announced size that leaves
  less than 4 KiB for the body is `Retry` with an error log, since almost every record would be dropped as too large.
- **Library settings that matter.** `PacketTimeout` defaults to 10 seconds and must be raised to the limits below. An
  `AuthHandler` that does nothing must be set: without one, a `CONNACK` naming an authentication method makes the
  library panic in its own goroutine and stops the agent. The `CONNECT` sets Receive Maximum to 1, since the output
  never subscribes: without it the library allocates about 512 KiB per connection. Once its properties are set, the
  library also needs `RequestProblemInfo: true`, or it asks the broker to leave out its reason strings. TLS
  connections need the library's `NewThreadSafeConn`.
- **Applying a document** never waits for the broker: an unreachable broker is `backoff`, not a failed output.
- **Secrets and files** are read at every connection, so a rotated certificate is picked up. A password that does not
  resolve, or a TLS file that cannot be read, is `Suspend`, as an unresolved token is for HTTP.
- **`ReloadCredentials`** (`SIGHUP`, new bootstrap) makes the next `prepare` drop the connection and open a new one.
- **Time limits.** 30 seconds to connect, TLS and `CONNACK` included, and 30 seconds for a publish, `PUBACK`
  included. The library does not interrupt a blocked network write when its context ends, so the output closes the
  connection itself at the deadline.
- **After an unanswered or refused publish** the connection is closed, so a late `PUBACK` can never be taken for the
  answer to another batch. The exceptions are `0x10`, `0x97` and `Split`, after which it stays open.
- **Shutdown** sends a normal `DISCONNECT`, except during a publish: the socket is then closed without one, which is
  harmless, since there is no will and the session expires at once. A publish cut short leaves its batch in
  `inflight`, resent after the restart; Laraplate discards the duplicate by `message_id`.
- **TLS** 1.2 or later, always verified. The parsing of broker, `auth` and `tls` and the building of the TLS
  configuration live in `internal/input/mqtt` today: they move to a package both sides import, with the input's
  behaviour and messages unchanged.

## 7. Outcomes

`Invalid` is never produced: no MQTT answer says that the envelope itself is wrong.

**Before publishing**

| Case | Outcome |
|---|---|
| The body exceeds `batch.max_body` (a batch sealed before the limit was lowered) | `Split` |
| The whole PUBLISH packet exceeds the maximum packet size of the `CONNACK` (the library does not check it): only a batch sealed under a larger limit, before this connection | `Split` |
| The broker's maximum QoS is 0 | `Retry`, error log: without a `PUBACK` nothing can be confirmed |

**Connecting (`CONNACK`, or no answer)**

| Answer | Outcome |
|---|---|
| `0x86` bad user name or password, `0x87` not authorized, `0x8A` banned, `0x8C` bad authentication method | `Suspend` |
| `0x84` unsupported protocol version, a 3.1.1-style refusal, or the connection closed before a `CONNACK` | `Retry`; the reason says that the broker may not support MQTT 5 |
| Broker certificate not verified | `Retry`, with its own reason |
| Any other code, network error, time limit | `Retry` |

**Publishing (`PUBACK`)**

| Reason code | Outcome |
|---|---|
| `0x00` success | `Confirmed` |
| `0x10` no matching subscribers | `Retry`; the reason says that no bridge is subscribed to the topic |
| `0x87` not authorized | `Suspend`; the reason names the topic, since the usual cause is the broker's ACL |
| `0x95` packet too large (not in the standard's list for `PUBACK`, but Mosquitto 2.0 sends it over `message_size_limit`) | `Split` |
| `0x97` quota exceeded | `Retry` |
| `0x90` topic name invalid, `0x99` payload format invalid, any other code | `Retry`, error log: data is never dropped for a misconfiguration |
| No `PUBACK` within the time limit, or connection lost | `Retry` |

**A `DISCONNECT` from the broker while a publish waits** follows the same rules: `0x87` is `Suspend`, `0x95` is
`Split`, everything else `Retry`. `0x8E` "session taken over" also logs an error naming the client id: something else
connects with it. The library reports the `DISCONNECT` after the publish has already failed, on another goroutine, so
the sender must wait for the cause of the end of the connection before choosing the outcome.

`Suspend` retries after 5 minutes or on a reload, `Retry` backs off from 1 second to 5 minutes, and a one-record
`Split` drops that record, a sample with a `rejected_invalid` marker and a device event with an error log (section 9):
all as for HTTP.

**Why `0x10` is not a confirmation.** The bridge subscribes with a persistent session, and the broker counts it as a
subscriber even while it is down. So `0x10` appears when the bridge never connected, its session expired, or the topic
does not match the source. In all three the broker discards the message. Retrying keeps the data in the agent's buffer
until someone fixes it. A broker may legally answer `0x00` in that case; the agent then cannot know.

## 8. Observability

- State, last error, last confirmation, buffer and drops: the existing figures, with no new metric.
- `clock_offset_seconds` is absent, as for plugin outputs: MQTT carries no server time. NTP on the agent matters more
  here, because over MQTT Laraplate reports a clock that is ahead but never one that is behind.
- Logs name the output, the topic, the reason code and the batch's `source_seq`; never the password or the payload. The
  broker's reason string goes to the debug level only.

## 9. Declared limits

These go in the user documentation.

- **After the `PUBACK` the data is the broker's.** If the bridge stays down, the broker queues for it up to its own
  limits, then drops silently. Mosquitto's `max_queued_messages` defaults to 1000 per client: at one batch every 2
  seconds that is about 33 minutes, shared by all the agents behind that bridge. The operator must size
  `max_queued_messages`, `max_queued_bytes` and `persistent_client_expiration`.
- **The topic is the identity.** Laraplate recognises the source by topic alone, so the broker's ACL is what stops one
  agent from writing as another: one credential per agent, write access to its own topic only.
- **The agent does not learn what Laraplate thinks of a message.** An envelope the bridge refuses becomes a
  `message_failed` incident in Laraplate, not a loss marker in the agent.
- **One source per output.** `source_seq` belongs to the output, so an agent with both an HTTP and an MQTT output needs
  two sources in Laraplate; sending the same signals through both stores them twice.
- **A broker that enforces a size limit without announcing it**, and only closes the connection, keeps the output in
  `backoff`. Lowering `batch.max_body` fixes it, for the batch already sealed too (section 7).
- **A broker that answers `0x95` without announcing its limit** makes every larger batch split, as a `413` does over HTTP,
  and a one-record batch still refused is dropped. `batch.max_body` should be set below that limit.
- **A device event too large leaves an error log line only.** The losses of the protocol count samples, so no marker
  can report a dropped `birth` or `death`. The log line names its kind, device, size and the limit, and `last_error`
  reports the drop. A birth cannot be split: the broker's limit must exceed the largest one, about 70 bytes per signal, so
  the 4 KiB accepted at least (section 6) are too few for a device of 70 signals.
- **A limit lowered while a batch is in flight.** If the loss markers of that batch alone exceed the new limit,
  splitting cannot make it fit and its first record is dropped (a sample with a marker). The next batches are sealed
  to the new limit.

## 10. Tests

- **Broker.** `mqtttest` (mochi, already used, speaks MQTT 5) moves to where both the input's and the output's tests can
  import it, with a new option to deny publishing on a topic. It covers delivery, credentials, TLS, a denied topic, a restart of the broker and an identical resend.
- **Scripted answers.** Mochi cannot produce every reason code, so a small scripted broker, built on the library's
  `packets` package, answers any `CONNACK`, `PUBACK` or `DISCONNECT`, or none. A table test covers every row of section
  7.
- **Size limit.** Batches sealed after a `CONNACK` with a small limit fit it, also with many pending loss markers; a limit
  that shrinks between two connections splits the batch in flight. No record is dropped, save the case in section 9.
- **Time** through the fake clock where the loop uses it; no assertion on durations, and no test that depends on timing.
- **Leaks.** No goroutine or connection survives `Run`, also when it is stopped during a connect or a publish.
- **Secrets.** The password never appears in logs, errors or `/status`.
- **Configuration.** Schema and rules; two components with one client id; the default id against that of an input.
- **End to end.** The real binary with a `simulated` input publishes to the test broker; the envelopes validate against
  `laraplate-machine/1`; after a broker restart no `source_seq` is missing.
- **By hand, before the release.** One run against a real Mosquitto with Laraplate's `mes:machine-bridge`, recorded in the
  plan's delivery status.

## 11. Documentation

- `docs/CONFIGURATION.md`: the output table, a `laraplate-mqtt` section with the outcomes and the limits, and the
  removal from "What this build refuses". `docs/USAGE.md` and an `examples/mqtt-output/`.
- In a separate pull request on `larames`: the queue limits of section 9 in "Broker setup" of
  `MACHINE_CONNECTIVITY.md`, whose Mosquitto example sets none today.

## 12. Left to the builder

Names and layout of the shared package and of the files in `internal/output`, the wording of messages, the order of the
tasks, how the scripted broker is written.
