# Configuration document `laraplate-edge-config/1`

The configuration document says what the agent reads (inputs), what it derives from them (processors),
where it sends (outputs) and how much it may buffer. It comes from a local file or from Laraplate (see the providers in [USAGE.md](USAGE.md)).
Its JSON Schema, draft 2020-12, is [`schema/laraplate-edge-config-1.schema.json`](../schema/laraplate-edge-config-1.schema.json),
embedded in the binary.

The schema describes the full format of the design. This build provides only part of it and refuses the
rest with `not available in this build` (see "What this build refuses"). Check a document with:

```bash
laraplate-edge config validate config.yaml
```

## Format and validation

- JSON, or YAML for hand-written files. A document whose first significant character is `{` or `[` is
  read as JSON, so a YAML document must use block style at the top level (flow style `{...}` only
  below it). At most 4 MiB.
- Validation has two layers, run by `config validate` and before every apply: the schema plus the rules
  a schema cannot express (unique ids, durations and sizes in range, the URL rule), then what this build
  provides, with the type check of every transform chain (see "Transforms"). Every problem is reported
  with its path (`outputs.0.batch.max_samples: must be at most 5000`), never with its value.
- An unknown key is an error everywhere. Inside `connection` and `config` the driver, the output or the plugin
  decides which keys it knows.
- Durations are positive, written as `500ms`, `2s`, `1m`, `1h30m`. Sizes are positive, written as
  `512KiB`, `16MiB`, `1GiB` (or `B`).
- Ids (`inputs[].id`, `outputs[].id`, `plugins[].id`, `processors[].id`) match `^[a-z0-9][a-z0-9._-]{0,63}$` and are
  unique in their list. An output id names its buffer directory.

## Top level

| Key | Required | Meaning |
|---|---|---|
| `schema` | yes | `laraplate-edge-config/1` |
| `version` | no | integer from 1. A document older than the applied one is refused; a missing version counts as 0. Laraplate writes the published version into the document it serves. |
| `inputs` | yes | list of inputs, may be empty |
| `outputs` | yes | list of outputs, may be empty |
| `plugins` | no | external plugin processes, see [Plugins](#plugins) |
| `processors` | no | plugin components deriving signals from the devices of the inputs, see [Processors](#processors) |

## Inputs

| Key | Required | Default | Meaning |
|---|---|---|---|
| `id` | yes | | input id |
| `driver` | yes | | `simulated`, `modbus`, `opcua`, `mqtt`, `file`, `serial` or `plugin:<id>` in this build. |
| `connection` | no | `{}` | driver settings, an object the schema does not interpret (see the secret rule below) |
| `death_tolerance` | no | `30s` | how long without a successful read before the input reports its devices dead; `birth` follows at the next successful read |
| `devices` | yes | | at least one device |

A **device** has `device` (its name in the messages: 1 to 128 characters, no `/`), `points` (at least
one) and `derived` (refused by this build). The pair (device, signal) is unique across all inputs.

A **point** is one signal read from the machine:

| Key | Required | Default | Meaning |
|---|---|---|---|
| `signal` | yes | | signal name: 1 to 160 characters, no `/` |
| `address` | yes | | driver-specific address of the value |
| `read` | yes | | `subscribe`, `event`, `{poll: <duration>}`, or `{subscribe: {sampling, queue, deadband}}`, the long form of `subscribe` whose settings only the `opcua` driver uses (the others ignore them). What each driver accepts is in its section. |
| `priority` | no | `critical` | buffer class: `critical` or `bulk` (see "Buffer") |
| `type` | no | | decoding type: `bool`, `int16`, `uint16`, `int32`, `uint32`, `int64`, `uint64`, `float32`, `float64`, `string`. It sets the kind of the values the driver produces (see "Transforms") and, for a point without transforms, the data type announced in the device's `birth`: `bool` is `boolean`, `string` is `string`, any other type (or none) is `number`. A point with transforms announces the data type of what its chain produces. |
| `byte_order` | no | | `ABCD`, `CDAB`, `BADC`, `DCBA` (drivers that decode registers) |
| `unit` | no | | engineering unit, at most 16 characters, announced in the `birth` |
| `transforms` | no | | the transform chain, applied in order to every sample of the point (see "Transforms") |

### The `simulated` driver

A deterministic machine simulator for demos, development and tests. Its `connection`:

| Key | Meaning |
|---|---|
| `scenario` | the scenario, inline (an object) |
| `scenario_file` | the path of a YAML or JSON scenario file, absolute or relative to the directory of the configuration file. With the `laraplate` provider there is no such directory: use `scenario` or an absolute path. |
| `seed` | integer, default `1` |

Exactly one of `scenario` and `scenario_file`. Every device of the input runs its own instance of the
scenario, seeded from `seed` and the device name, so a run is repeatable. A point's `address` names a
scenario signal: `state` (a string: the point's `type` must be `string`), `good_count`, `scrap_count`
(cumulative integers) or a measurement (a number); those three need a numeric `type` or none. The driver
ignores `read`, `byte_order` and `death_tolerance`: it emits the initial state and both counters at 0 at
start, then, at each tick, what changed. Qualities are always `good`.

The scenario (at most 1 MiB, unknown keys refused; see `examples/simulated/scenario.yaml`):

| Key | Default | Meaning |
|---|---|---|
| `tick` | `1s` | simulation step, from `1ms` to `1h` |
| `initial` | | the state the machine starts in |
| `states` | | at least one `{name, producing, transitions}`. `transitions` maps another state to its probability per tick (0 to 1, summing to at most 1; the rest stays). A part is made only in a `producing` state, and any change of state abandons the part in progress. |
| `cycle_time` | | `{mean, stddev}`, durations; `mean` is required when a state produces, from the tick to 24 h. A part completes when its drawn cycle time has elapsed, at most one per tick. |
| `scrap_rate` | `0` | probability, 0 to 1, that a part is scrap (`scrap_count`), else good (`good_count`) |
| `measurements` | | `{signal, mean, stddev, unit}` drawn once per completed part; the name is not `state`, `good_count` or `scrap_count`; `unit` is informative (the point's `unit` is reported) |

A `scenario_file` larger than 1 MiB, or one that is not a valid scenario, is refused when the document
is checked (`config validate`, or the apply, which rejects the document), with the message
`connection.scenario_file: <path> is larger than 1 MiB` naming the file. A file that cannot be opened
or read when the document is checked fails the input's start instead, so a file that appears later is
picked up by the next start.

### The `modbus` driver

Reads coils, discrete inputs, input registers and holding registers from a Modbus device or gateway, by
polling. The driver is read-only: it sends only the four read functions (1, 2, 3, 4), never a write.
`examples/modbus` is a complete document.

**Connection.** An unknown field is an error here, named with its path (`connection.<key>: unknown field`;
a key that is not snake_case, at most 32 characters, shows as `*`, so a secret written as a key is not
repeated).

| Key | Default | Meaning |
|---|---|---|
| `transport` | | required: `tcp` (Modbus TCP), `rtu` (RTU framing on a serial port) or `rtuovertcp` (RTU framing over TCP, for serial-to-Ethernet gateways) |
| `host` | | `tcp` and `rtuovertcp`: required, host name or address of the device |
| `port` | `502` | `tcp` and `rtuovertcp`: 1 to 65535 |
| `device` | | `rtu`: required, the serial port path (`/dev/ttyUSB0`, `COM3`) |
| `baud` | | `rtu`: required, no default |
| `data_bits` | `8` | `rtu`: 5, 6, 7 or 8 |
| `parity` | `none` | `rtu`: `none`, `even` or `odd` |
| `stop_bits` | `1` | `rtu`: 1 or 2 |
| `timeout` | `1s` | how long one request may take, a positive duration |
| `unit_id` | `1` | the unit (slave id) the points are read from, 0 to 255; a point may override it (`@unit`). Unit 0 is accepted: some TCP devices answer on it. On an RTU bus it is the broadcast address, and a read of it gets no answer. |
| `rate_limit` | `20` | requests per second, a positive integer |

The serial fields are refused on `tcp` and `rtuovertcp` (`only for rtu`), and `host` and `port` on `rtu`.
There is one connection per input and one request in flight on it; the driver sets the unit before each
request. Put every device of a serial line in one input: a serial port belongs to one input. Stopping an
input, for a reload or a shutdown, waits for its request in flight, so a very long `timeout` delays a
reload by as much.

**Points.** `read` must be `{poll: <duration>}`: `subscribe` and `event` are refused. `type` is required.
`unit` and `priority` work as for any driver. The `address` is
`<area>:<offset>[#<registers>][@<unit>]`:

| Part | Meaning |
|---|---|
| `<area>` | `hr` holding registers (function 3), `ir` input registers (4), `co` coils (1), `di` discrete inputs (2) |
| `<offset>` | 0 to 65535, **zero-based**: the offset is what travels on the wire |
| `#<registers>` | the length of a `string` in registers, 1 to 125; only for `string`, and required there |
| `@<unit>` | 0 to 255, overrides the connection's `unit_id` for this point |

Documentation and vendor tools often use the legacy five-digit notation, which is one-based and carries
the area in its first digit. Convert it by dropping that digit and subtracting 1: `40011` is `hr:10`,
`30001` is `ir:0`, `00001` is `co:0`, `10001` is `di:0`. A device manual that already gives the offset
"on the wire" or "protocol address" gives the number to use as is. The driver does not accept the legacy
form (`address: want <area>:<offset>[#<registers>][@<unit>]`).

**Types.** The point's `type` fixes the registers it occupies; the point must fit before offset 65535.

| `type` | Area | Registers | Value |
|---|---|---|---|
| `bool` | `co`, `di` only | 1 bit | boolean |
| `int16`, `uint16` | `hr`, `ir` | 1 | integer |
| `int32`, `uint32` | `hr`, `ir` | 2 | integer |
| `float32` | `hr`, `ir` | 2 | float |
| `int64`, `uint64` | `hr`, `ir` | 4 | integer |
| `float64` | `hr`, `ir` | 4 | float |
| `string` | `hr`, `ir` | the `#n` of the address | string |

A signed type sign-extends (`0xFFFB` as `int16` is -5). A `uint64` above 9223372036854775807 cannot be
carried (integer values are 64-bit signed) and a float that is not finite (NaN, infinity) is no value:
each is a `bad` sample (read error kind `decode`). A `string` is the register bytes, high byte first
within each register, up to the first NUL; invalid UTF-8 is a `bad` sample too. Its `byte_order` is
ignored.

**Byte order.** `byte_order` is `ABCD` (the default), `CDAB`, `BADC` or `DCBA`. Read a 32-bit number as
its four bytes A (the most significant) to D; the name is the order in which the device sends them. It is
two independent swaps:

| `byte_order` | Bytes inside each register | Register order | Meaning |
|---|---|---|---|
| `ABCD` | as sent | high word first | big-endian, the Modbus default |
| `CDAB` | as sent | low word first | words swapped, common on PLCs |
| `BADC` | swapped | high word first | bytes swapped inside each word |
| `DCBA` | swapped | low word first | little-endian |

A 16-bit type is one register, so only the byte swap matters (`BADC` and `DCBA` swap its two bytes, `ABCD`
and `CDAB` keep them). For 64 bits, low word first reverses all four registers. If a value is wrong by
a huge factor or looks like noise, try the other orders: the `float32` 21.5 is the registers
`0x41AC 0x0000` in `ABCD` and `0x0000 0x41AC` in `CDAB`.

**Blocks.** The driver does not read point by point. The points of one input with the same unit, area and
`poll` interval are sorted by offset and merged into one request when their addresses are strictly
contiguous or overlap. A gap of even one address starts a new block, so an address no point names is never
read. A block holds at most 125 registers (`hr`, `ir`) or 2000 bits (`co`, `di`); a point that would
cross the limit starts the next block and a point is never split. Points that overlap with different types
(`float32` and its two `uint16`) share a block and are decoded from the same reply. Points with different
intervals are read by different requests, at their own interval.

Because a block is one request, one unmapped address fails the whole block: the device answers an
exception and every point of the block is `bad` (below). Keep the points around an address the device does
not map in separate blocks: leave a gap, or give them another interval.

**Errors.** What the driver does with each answer, and whether the device counts as alive for
`death_tolerance` (a successful exchange keeps it alive; `connected` and `read_errors` are in the health
below):

| Answer | Samples | Device | `read_errors` kind |
|---|---|---|---|
| values | `good` | alive | |
| value that does not decode (`uint64` above the range, non-finite float, invalid UTF-8 string) | `bad` for that point, the others `good` | alive | `decode` |
| exception 1, 2, 3, 4 or 8 (illegal function or address or value, device failure, parity error) | `bad` for every point of the block, carrying the zero of the point's kind (`false`, `""`, `0`) | alive: the device answered | `exception` |
| exception 5 or 6 (acknowledge, device busy) | none; the block is read again at its next poll | alive | `exception` |
| an exception code the driver does not know | none; the block is read again at its next poll | alive: the device answered | `exception` |
| exception 10 or 11 (a gateway cannot reach the device) | none; the connection is kept | counts toward death: no successful read | `exception` |
| no answer within `timeout` | none; the connection is kept and the next block is read on it | counts toward death | `timeout` |
| on `rtu` and `rtuovertcp`, a frame that is not valid (bad CRC, another unit, short frame, protocol error) | none; the frame is dropped (after a bad CRC, a short frame or a header that cannot be read, the line is flushed), and the connection is kept | counts toward death | `connection` |
| on `tcp`, an answer of another unit | none; the frame, read whole, is dropped and the connection is kept | counts toward death | `connection` |
| on `tcp`, a short frame or a protocol error (a length the header cannot carry, an answer that does not match the request) | none; the rest of the frame may still be on the connection, so it is closed and opened again | counts toward death | `connection` |
| connection refused, reset or closed, a write that fails, a serial port that fails | none; the connection is closed and opened again | counts toward death | `connection` |

On `tcp`, a frame of another transaction (a late answer to an earlier request) or of another protocol is
skipped without an error, and the driver keeps waiting for its own answer.

The connection is closed and opened again only on such an I/O error, on a `tcp` short frame or protocol
error, or when nothing has answered on it (no unit, not even a gateway exception) for `death_tolerance`: a
dead gateway or a connection the network dropped without closing it. Reconnection waits an exponential
backoff with jitter, from 1 second up to 1 minute. The wait starts again from 1 second after an answer of
the device: values or an exception other than 10 and 11, which come from the gateway and leave the backoff
as it is. An unreachable device is never a failing start: the agent starts, the input runs, and once
`death_tolerance` passes without a successful read the devices of the input are reported dead; at the
first successful read afterwards they are born again (a `birth` with their signals, then the samples). A
device that always answers busy (5 or 6) counts as alive, so it is never reported dead.

Requests are spaced by `rate_limit` (at most that many a second, across all blocks). The block that has
waited longest is read first. When the reads fall behind their intervals, a block is read once and its
next read is one interval after that read: no backlog builds up.

**Shared line or gateway.** On a serial line, or behind a gateway, several units share the input's one
connection. A unit that does not answer only times out its own blocks: the other units keep being read at
their intervals, and only the silent unit's devices are reported dead after `death_tolerance`. The
connection is reopened only on an I/O error (on `tcp` also a short frame or a protocol error) or when no
unit has answered for `death_tolerance`. Meanwhile `connected` stays true and `read_errors` `timeout`
grows by one at every poll of each block of the silent unit. Each of those polls holds the line for
`timeout`, which delays the reads of the other units: on a shared line keep `timeout` short, but on `rtu`
and `rtuovertcp` never below the limit that follows.

**Choosing `timeout`.** `timeout` covers the whole exchange: the request, the device's turnaround and the
answer.

- On `tcp` it can be short: an answer that arrives after `timeout` is recognised by its transaction id and
  skipped. A timeout that cuts an answer in the middle leaves its rest on the connection, which is kept:
  the next exchange then usually ends in a protocol error, which reopens it, or nothing answers until
  `death_tolerance` reopens it.
- On `rtu` and `rtuovertcp` set `timeout` above the slowest unit's answer time for its largest block, at
  the line's baud rate. RTU frames carry no transaction id, and the line is not flushed before a request
  nor after a timeout: an answer that arrives after `timeout` stays on the line (the serial port, or the
  gateway's TCP connection for `rtuovertcp`) and is read as the answer of the next request. When that
  request goes to the same unit with the same function and length, nothing detects it: the block gets
  the late values of the previous one, and a unit that is always that slow shifts its values by one
  request at every poll. Any other mismatch is dropped and counted under `connection`.
- The arithmetic: a byte takes 10 or 11 bit times on the line (start, 8 data, parity or a second stop bit
  when set, stop); count 11, about 1.15 ms a byte at 9600 baud. A full block of 125 registers is answered
  in 255 bytes, about 290 ms at 9600 baud (145 ms at 19200), to which add the 8-byte request (about 9 ms
  at 9600 baud) and the device's turnaround from its manual. The default `1s` covers a full block at 9600
  baud with a turnaround of up to about 700 ms.

**Serial port.** For `rtu` the port is opened when the input starts, as the one local resource the driver
needs: a port that cannot be opened fails the start with `cannot open the serial port: it does not exist`
(wrong path), `cannot open the serial port: permission denied` (no permission) or plain `cannot open the
serial port` (any other failure; the path is never repeated), so the document is `rolled_back` and the
previous one keeps running. On Linux the user running the agent usually needs the `dialout` group (or
the group that owns the device). A port that fails later is opened again in the background, like a lost
network connection. `config validate` checks the serial fields but cannot open the port; `probe` opens
it itself: stop the agent before probing an `rtu` input, because both would read the same port and
corrupt each other's frames (on Windows the second open is refused). For the same reason two inputs
must never name the same `device`: on Linux both opens succeed and the two inputs corrupt each other's
frames. A real serial port is not exercised by the automated tests (see "Known limits of this build");
`rtuovertcp` is.

**Health.** `/status` shows, for the input, `connected` (true while the connection to the device is up)
and `read_errors` (the counts since the input was last started, always the four kinds `timeout`,
`connection`, `exception` and `decode`, at 0 until the first error). The counts restart from 0 when the
input is started again: when its configuration changes, or when a rollback restores the previous
document; the Prometheus functions `rate()` and `increase()` handle such counter resets. The metrics are
`laraplate_edge_input_connected` and `laraplate_edge_input_read_errors_total`
([USAGE.md](USAGE.md#metrics)). Values and connection settings (host, port, device path) are never
written to the logs at `info` and above.

### The `opcua` driver

Reads variables of an OPC UA server, by subscription or by polling. The driver is read-only: it reads the
`Value` attribute and never sends a Write, a Call or a node management request. `examples/opcua` is a
complete document; [USAGE.md](USAGE.md#opc-ua-servers) describes the `opcua trust`, `browse` and `probe`
commands that go with it.

**Connection.** An unknown field in `connection` or in `auth` is an error, named with its path
(`connection.<key>: unknown field`; a key that is not snake_case, at most 32 characters, shows as `*`, so a
secret written as a key is not repeated).

| Key | Default | Meaning |
|---|---|---|
| `endpoint` | | required: `opc.tcp://<host>[:<port>]`, without a user name or password in it. Give the port (the registered one is 4840). |
| `security_policy` | `Basic256Sha256` | `None`, `Basic256Sha256`, `Aes128_Sha256_RsaOaep` or `Aes256_Sha256_RsaPss` |
| `security_mode` | `SignAndEncrypt` | `Sign` or `SignAndEncrypt`; checked but ignored with `None` |
| `auth` | anonymous | `anonymous`, or `{user, password}` with `password` a `secret://` reference |
| `publishing_interval` | `1s` | the subscription's publishing interval, at least `1ms` |

The agent asks the server for its endpoints and takes the one with the configured policy and mode: a server
that offers none, or whose endpoint offers no user token of the kind `auth` needs, is a connection failure
(`connection`, below).

**`None`.** With `security_policy: None` nothing is signed or encrypted: anyone on the network can read the
values and change them on their way. The driver does not check any certificate, and writes a `WARN` at every
start of the input: `input <id>: OPC UA connection is unprotected (security_policy None)`. A `user` with
`None` is refused by `config validate` (`connection.auth: user and password need a security_policy other
than None`), because the password would travel in the clear. Use `None` only on a network you control, and
prefer the default policy and trust the server's certificate (below).

**User name.** `auth: {user, password: secret://...}`. The password is resolved through the secret
resolver at every connect, not once: a `secret://file/` password that was rotated takes effect at the next
connect. A password that does not resolve is a `connection` error and the input tries again with its
backoff. Neither the user name nor the password is written to a log or to an error.

**Certificates.** Under `data_dir/opcua/pki/`:

| Directory | Holds |
|---|---|
| `own/` | the agent's own application certificate `cert.der` and its key `key.pem` (PKCS#8, mode `0600`) |
| `trusted/` | the server certificates you trusted, `<thumbprint>.der` |
| `rejected/` | the server certificates the agent met and refused, `<thumbprint>.der`, for you to trust later |

A thumbprint is the SHA-1 of the server's certificate in DER form, written as 40 lowercase hexadecimal
characters. Only the leaf certificate is stored and compared.

- **The agent's certificate.** Created when the first `opcua` input starts (a failure to create or read it
  fails the start of the input, so the document is `rolled_back`), or by `opcua trust`, `browse` and `probe`
  when missing: RSA 2048, SHA-256, valid for 10 years, with the application URI `urn:laraplate-edge:<agent_id>`
  and the host name as alternative names. It is never renewed and its expiry is not checked; to replace it, stop
  the agent and delete the `own/` directory. Most servers refuse a client certificate they were not told to
  trust: add `own/cert.der` to the list of trusted client certificates of the server. The key file mode
  `0600` is a no-op on Windows: protect `data_dir` with ACLs. On Linux and the other Unix systems a
  `key.pem` whose mode grants anything beyond `0600` (readable by the group or by others) is refused, and
  the start of the input fails with `opcua pki: <path> has mode 0640, want 0600 or narrower (chmod 600
  it)`: another user may have read the key, so either `chmod 600` it or delete `own/` for a new pair.
- **Leftovers of an interrupted run.** The pair is written into a temporary `own-<number>.tmp` directory
  next to `own/` and then renamed. One that a crash left behind (it can hold a key) is removed whenever an
  `opcua` input, `browse` or `probe` starts, once it is more than an hour old: a younger one may be a
  generation still running. A directory whose time is in the future (the clock was set back) is removed
  only once the clock is an hour past that time. Each removed directory gets one `WARN` naming it: `opcua
  pki: removed a temporary own certificate directory left by an interrupted run`; inputs that start
  together report it once, because each first claims the directory by renaming it to
  `own-<number>.tmp.sweep-<claim time>-<random>` and only the one whose rename succeeds removes it. A
  claimed name a crash leaves behind is removed the same way an hour after the claim; a claim time that is
  not a real time (beyond any clock) never counts as an hour old. A directory replaced
  by something else while it was being claimed is left in place, with a `WARN` naming it (`... changed
  while it was claimed; left in place`); one already gone once claimed is skipped silently. Only plain directories of those exact names directly under `pki/`
  are removed, never a symlink, junction or mount point, nor what it points to.
- **The server's certificate is trusted explicitly.** With a policy other than `None`, at every connect the
  agent discovers the server's endpoints, takes the one for the policy and mode, computes the thumbprint of
  its certificate and goes on only when `trusted/<thumbprint>.der` exists and holds a certificate with that
  thumbprint (a file whose content does not match its name is not trusted, and is left in place; `opcua
  trust --list` names it). Otherwise the attempt fails (a `connection` error), the certificate is stored in
  `rejected/`, and one `WARN` names the input, the thumbprint and the command to run (`laraplate-edge opcua
  trust <input>`). That warning comes once per thumbprint per run of the input, not at every retry. There
  is no certificate chain or revocation check: your decision on the thumbprint is the whole trust. Its
  expiry is shown by `opcua trust`, not enforced.
- **A newly trusted certificate is picked up at the next retry, without restarting the agent.** The
  retries follow the reconnection backoff (up to 1 minute). A server that was reinstalled, or whose
  certificate was renewed, presents another thumbprint: it is untrusted again until you trust it. The old
  file stays in `trusted/`; delete it by hand to withdraw that trust.

**Points.** `type` is required: `bool`, `int16`, `uint16`, `int32`, `uint32`, `int64`, `uint64`, `float32`,
`float64` or `string`. `byte_order` is refused (`byte_order: not for opcua`) and so is `read: event`. `unit`,
`priority` and `transforms` work as for any driver. The `address` is a NodeId in its textual form:

| Address | Meaning |
|---|---|
| `ns=<n>;i=<number>` | numeric identifier in namespace index `n` (0 to 65535) |
| `ns=<n>;s=<text>` | string identifier |
| `ns=<n>;g=<guid>` | GUID identifier |
| `ns=<n>;b=<base64>` | opaque identifier |
| `i=<number>`, `s=<text>`, `g=<guid>`, `b=<base64>` | the same in namespace 0 |
| `nsu=<uri>;<i\|s\|g\|b>=<id>` | the namespace by its URI, looked up in the server's `NamespaceArray` at every connect |

The namespace index of a server can change when it is reinstalled or reconfigured; a `nsu=` address
survives that. If the server has no such namespace, that point alone is `bad` (and `exception` counts once for
that connect). The parsing is stricter than the OPC UA text form: the identifier needs its type letter (a
bare `Name` is refused, since a mistyped letter would otherwise name another node), the namespace index is
plain digits, and `nsu=` needs both a URI and an identifier. Only the syntax is checked offline
(`config validate`); whether the node exists is the server's answer. `browse` prints addresses in the `nsu=`
form (USAGE.md).

**Subscribe.** `read: subscribe` monitors the point in the input's one subscription, which runs at
`publishing_interval`. The server samples the variable at its publishing interval, keeps up to 10 values
between two publications and discards the oldest when the queue is full, and applies no filter. The long
form sets those for the point:

```yaml
read:
  subscribe: {sampling: 200ms, queue: 20, deadband: 0.5}
```

| Key | Default | Meaning |
|---|---|---|
| `sampling` | the publishing interval | how often the server samples the variable; sent in milliseconds, and the server may revise it |
| `queue` | `10` | monitored item queue size, 1 to 4294967295 |
| `deadband` | none | the change a value needs to be reported: a non-negative number (absolute), or `N%` with `N` up to 100 (percent of the variable's range) |

A deadband is sent to the server as a data change filter (it reports on a change of status or value). A
percent deadband works only on a variable that has an `EURange` on the server: a server that cannot apply it
refuses the item, and the point is `bad` (see "Health"). The server decides whether to apply any deadband;
the test server of the library ignores them. A monitored item the server refuses is created again at the
next reconnect only. Only `opcua` uses `sampling`, `queue` and `deadband`: other drivers that accept
`subscribe` ignore them.

**Poll.** `read: {poll: <duration>}` reads the point with the Read service. The points of one input with
the same interval are read together, in as few requests as the server's limit allows (below), and the group
due first is read first. When the reads fall behind their intervals, a group is read once and its next read is
one interval after that read: no backlog builds up. Subscribe and poll points can be mixed in an input.

**Conversion.** A value is carried lossless or the sample is `bad` with a `decode` error:

| `type` | Accepts |
|---|---|
| `bool` | a Boolean variant, and nothing else |
| `int16`, `uint16`, `int32`, `uint32`, `int64`, `uint64` | any integer variant (SByte, Byte, Int16, UInt16, Int32, UInt32, Int64, UInt64) whose value fits the type; `uint64` holds up to 9223372036854775807, since integer values are 64-bit signed |
| `float64` | a Float or Double variant; an integer variant of at most 2^53 in magnitude |
| `float32` | a Float variant; a Double that is exactly a float32; an integer variant of at most 2^24 in magnitude |
| `string` | a String variant that is valid UTF-8, and nothing else |

A float never converts to an integer type; a NaN or an infinity is no value; a Boolean never converts to a
number nor a number to a string. Arrays, DateTime, ByteString, structures and every other variant are `bad`.
A `bad` sample from a failed conversion carries the zero of the point's kind (`false`, `0`, `""`), as for
`modbus`.

**Quality and timestamps.** The quality is the class of the value's OPC UA status: Good is `good`,
Uncertain is `uncertain` (its value is kept), Bad is `bad`. A Bad status is the server's verdict, not a
failed conversion: the sample is `bad`, carries the zero of the kind, whatever the server sent with it, and
counts as `exception`, not `decode`. A Good or Uncertain status without a value is `bad` with a `decode` error.
The sample time is the server's source timestamp when the value carries one, else its server timestamp, else
the agent clock. A timestamp before 1970, or from 2185-07-21 on (what the OPC UA library makes of a date before
1677 and of the protocol's minimum and maximum dates), counts as absent: a server sends such a time for a clock
that was never set.

**Reconnection and liveness.** Starting the input opens only local resources (the certificates) and returns;
the server is connected in the background, so an unreachable or untrusted server is never a failing start:
the agent starts, and once `death_tolerance` passes without a successful exchange the devices are reported
dead, and born again at the first successful exchange afterwards (a `birth` with their signals, then the
samples).

- **The liveness is the server's.** All the devices of an input sit behind one server. Every successful
  exchange with it keeps every device of the input alive: an answer to the watchdog read, a Read response,
  a data change notification. So a subscription whose values never change keeps its devices alive, and a node
  with a Bad status is a `bad` sample, not a dead device. A server whose machine is off, but which still
  answers, does not get its devices reported dead.
- **A watchdog** reads the server's `CurrentTime` every `min(5s, death_tolerance / 3)`, at least `1s`. The
  library detects no half-open connection (a cable cut without a reset), so a failed watchdog read, and the
  request timeout below, end the session.
- A session ends on a connect error, a failed request, a lost connection or a lost subscription. The agent then
  closes it and connects again with an exponential backoff with jitter, from 1 second up to 1 minute, a new
  session with the subscription and monitored items created again. The backoff starts again from 1 second
  only after a session that completed at least one exchange, so a server that accepts sessions but fails every
  request is not flooded. A session lost without being closed stays on the server until its own timeout.

**Limits of the server.** After connecting, the agent reads the server's `MaxNodesPerRead` and
`MaxMonitoredItemsPerCall` and chunks its requests at them. 0, which means no limit, and any value above
1000 count as 1000; a limit the server does not report (a Bad status, or not a number) and a negative one
count as 100. A request that exceeds the server's limits is answered with a service fault, which tears the
library client down, so the driver never sends one, nor an empty one.

**Fixed timing.** There are no settings for these:

| Timing | Value |
|---|---|
| TCP dial | 5 s |
| each request | 5 s; discovery and the connection are each bounded by both |
| requested session timeout | 60 s |
| subscription keep-alive count | 10 |
| subscription lifetime count | `max(30, 60s / publishing_interval)` (at least three keep-alive counts): a server drops the subscription of a lost session after about a minute |
| watchdog | `min(5s, death_tolerance / 3)`, at least 1 s |
| the request that closes a session | 1 s |

**Health.** `/status` shows, for the input, `connected` (true while a session is open) and `read_errors`
(always the four kinds, at 0 until the first error; the counts restart when the input is started again, see
the `modbus` driver's Health). The metrics are `laraplate_edge_input_connected` and
`laraplate_edge_input_read_errors_total` ([USAGE.md](USAGE.md#metrics)). The kinds mean:

| Kind | Counted |
|---|---|
| `timeout` | a connection attempt or request the server did not answer in time |
| `connection` | any other failure of the session: a refused or reset connection, an untrusted certificate, no endpoint with the configured policy and mode, a password that does not resolve, a lost session or subscription, a library panic recovered by the driver |
| `exception` | a Bad status from the server (a refused monitored item, an unknown NodeId, a device behind the server in fault), counted once per exchange that carries at least one: a Read response of a poll group, the answer that creates the monitored items, a data change message; and once for a connect where an `nsu=` namespace is missing |
| `decode` | a value that does not convert to the point's `type`, per point |

Values, endpoints, user names and passwords are never written to the logs at `info` and above. The library
writes its own lines through the standard logger: the agent sends them to its log at `debug` with
`source=gopcua`.

**Declared limits.**

- A panic of the library in one of its own goroutines (on malformed data from a server, say) cannot be caught
  and stops the process; the service manager restarts it (systemd does, with `Restart=`). A panic in a call the
  driver makes itself is caught and becomes a `connection` error and a reconnect.
- The automated tests run the agent against the Go library's own server only. Interoperability with other
  vendors' servers is not tested in CI, and neither are `Aes128_Sha256_RsaOaep` and `Aes256_Sha256_RsaPss`
  against a server of another vendor: try a new server with `probe` before relying on it.
- That test server ignores deadbands and does not check user names, so the deadband and the user name
  authentication are exercised only up to the request they send.
- Only the `Value` attribute of scalar variables is read: no arrays, structures, events, alarms or history.

### The `mqtt` driver

Subscribes to an MQTT broker (MQTT 3.1.1, over TCP or TLS) and turns the messages that devices and gateways
publish into typed samples. The driver is read-only: it subscribes and publishes nothing, with one exception:
the Sparkplug B rebirth request of `rebirth: true` (see "Sparkplug B"). The payloads are JSON (values read
through a path), plain text (the whole payload is the value) or, with `format: sparkplug_b`, Sparkplug B.
`examples/mqtt` is a complete document; [USAGE.md](USAGE.md#mqtt-brokers)
describes the `probe` and `browse` commands that go with it.

**Connection.** An unknown field in `connection`, `auth`, `tls`, `timestamp` or an `availability` entry is an
error, named with its path (`connection.<key>: unknown field`). Every error of the driver names the field and
never repeats the value, so a broker address, a user name or a topic does not reach a log. A JSON `null` is not
a value: `null` for a string field (the `tls` paths, `server_name`, `client_id`, ...) is refused as
`<path>: must be a string`, and for `persistent_session` as `connection.persistent_session: must be true or
false`.

| Key | Default | Meaning |
|---|---|---|
| `broker` | | required: `mqtt://<host>[:<port>]` (port 1883) or `mqtts://<host>[:<port>]` (port 8883), without a user name, a path or a query. A colon without a port (`mqtt://b:`) is refused as `connection.broker: empty port`; without the colon the default port applies. |
| `client_id` | `laraplate-edge-<agent_id>-<input_id>` | the MQTT client id. It must be unique on the broker: a second client with the same id makes the broker disconnect the first. Two `mqtt` inputs of one document with the same broker (scheme, host and port, the default port filled in) and the same client id are refused (see "Client id uniqueness"). |
| `auth` | anonymous | `anonymous`, or `{user, password}` with `password` a `secret://` reference |
| `tls` | the system CA pool | `{ca_file, cert_file, key_file, server_name}`, all optional; mutual TLS needs `cert_file` and `key_file` together. There is no option to skip the certificate check. Refused with `mqtt://`. |
| `format` | `json` | `json`, which covers plain payloads too, or `sparkplug_b` (see "Sparkplug B"). |
| `rebirth` | `false` | only with `format: sparkplug_b`: ask a node for a new birth when an alias is unknown or a message is missing (see "Sparkplug B"). Refused with `json` as `connection.rebirth: needs format sparkplug_b`. |
| `qos` | `1` | the QoS of the subscriptions, `0` or `1` |
| `persistent_session` | `true` | a session the broker keeps (clean session false): with QoS 1 it holds the messages published while the agent is down and delivers them at the next start, so a restart loses nothing |
| `keepalive` | `30s` | the MQTT keep alive, a positive duration |
| `max_payload` | `256KiB` | the largest message accepted: a number of bytes, or a size written `<n>KiB` or `<n>MiB`, from 1 byte to 16 MiB. A larger message is dropped, before any parsing, and counted as `payload_too_large`. |
| `timestamp` | reception | `{path, format}`: where the sample time is in a JSON payload, for every topic of the input. `format` is `rfc3339`, `unix_s` or `unix_ms`; both keys are required. |
| `topics` | | per-topic overrides, keyed by the topic of a point (a key that no point of the input uses is refused, so a misspelt topic does not pass silently); only `timestamp` for now, with the same `{path, format}` |
| `availability` | | `[{device, topic, online, offline}]`, at most one per device, all four keys required, `online` and `offline` different, `topic` not the topic of a point (see "Availability and death") |

The password is resolved at every connect, as for `opcua`: a rotated `secret://file/` password takes
effect at the next connect, and a password that does not resolve is a `connection` error with the usual
backoff. Give the `tls` files as absolute paths: a relative one is read against the agent's working directory, not the document's. `Start`
reads the TLS files and returns: a file that is missing or unreadable fails the start of the input (the
document is `rolled_back`, with a message naming the field and not the path). A broker that cannot be
reached never fails the start: the connection is tried in the background and, after `death_tolerance`, the
devices are reported dead.

**Points.** `read` is `subscribe`, in the short or the long form (the long form's settings are ignored);
`poll` and `event` are refused. `type` is required, so the data type announced in the `birth` does not depend
on the first message. `byte_order` is refused.

**Address.** `<topic>[|<path>]`, split at the first `|`.

- The topic is concrete: `+` and `#` are refused, since every sample belongs to one signal. A topic that
  contains `|` cannot be addressed.
- `path` is dot notation, as the backend's `mapped_json` reads with `data_get`: `force.kn`, `counters.0`, where a
  numeric segment indexes a list. A key that contains `.` cannot be addressed.
- Without a path the value is the whole payload, read as plain text.

The agent subscribes once to each distinct topic. Several points on one topic with different paths make
several samples from one message, with the same timestamp. A retained message gives the point its initial
value at once.

**Conversion to the point's `type`**, lossless or `bad`:

| Value | Result |
|---|---|
| JSON number | the integer types take it only when it is an integer inside the type's range: `3.5`, `3.0`, `1e3` and `70000` for `int16` are `bad`, never rounded. `uint64` above 2^63-1 is `bad` (the model's integers are signed 64-bit, as for `modbus`). `float32` and `float64` take the value; a number that is not finite (`1e400`) is `bad`, and so is, for `float32`, a number above its range (`1e39`) or a non-zero number so small that it would become 0 (`1e-50`). Ordinary rounding (`0.1`) is accepted |
| JSON boolean | `bool` |
| JSON string | `string`; for any other type it is `bad` (the text `"12"` is not converted to a number) |
| Plain payload | parsed by `type`: `bool` accepts `true`/`false`, `1`/`0` and `on`/`off` in any case, around optional white space; a number, around optional white space, must be written as a JSON number, optionally after one leading `+` (`+12`, `-2.5e3`), with the same integer rule: hex (`0x10`, `0x1p-2`), `inf`, `nan`, `Infinity`, underscores (`1_000`), leading zeros (`012`) and a bare `.5` or `5.` are `bad`; `string` is the text as it is (it must be valid UTF-8) |
| Anything else: `null`, an object or a list at the path | `bad`, read error `conversion` |

A `bad` sample carries the zero of the point's kind, as in the other drivers.

**Message outcomes.**

| Case | Result |
|---|---|
| The path is missing from the message | no sample for that point (devices send partial updates) |
| The payload is not valid JSON | `bad` samples for the points of that topic that have a path (a plain point of the topic reads it as text); read error `malformed_json`, once per message |
| A `timestamp` is set for the topic and the message has none, it is unreadable, or it is before 1970-01-01T00:00:00Z or after the end of year 9999 (after applying an `rfc3339` offset) | `bad` samples for every point of that topic, plain ones included; read error `bad_timestamp` (and `malformed_json` too for a payload that is not JSON). So set a `timestamp` only on JSON topics, per topic through `topics`, not for an input that also has plain topics |
| A value does not convert | `bad` sample for that point; read error `conversion`, per point |
| The payload is above `max_payload` | dropped, no sample; read error `payload_too_large` |
| A message on a topic no point subscribes to | dropped; read error `unmapped`. It happens with a persistent session after a configuration change that removed the topic (see below) |

**Timestamp.** Without a `timestamp` the sample time is the agent's clock at the arrival of the message.
`rfc3339` reads a JSON string, `unix_s` and `unix_ms` a JSON number (fractions are kept). A time before the Unix
epoch (a negative number) or after year 9999 is `bad_timestamp`: the backend would refuse it, and with it the
whole batch. **A retained message
is an ordinary message: with the reception time as timestamp, a value retained days ago takes the time of the
connection.** Give the topic a payload timestamp, or know that the first sample after each connection can be old
data stamped now.

**Availability and death.** The broker connection and an optional availability topic per device decide when a
device is alive.

- While the broker is connected every device is alive, whether it publishes or not: the input renews it when the
  connection is made and then every half `death_tolerance`. Silence never kills a device, since MQTT devices
  often publish on change only, and the reconnection gives the `birth` at once.
- The broker missing for longer than `death_tolerance` (an unreachable broker at start included) is the death
  of every device of the input, and `laraplate_edge_input_connected` is 0 meanwhile. A connection lost and
  restored sooner is invisible to the backend.
- A device with an `availability` entry also follows its topic. A message whose payload is exactly the
  `offline` string is the death of that device at once, for that device only, and the keep-alive does not
  revive it. The `online` string, or the first sample of the device, is its `birth`. A retained `offline` (a
  Last Will that the broker keeps) is seen at start and gives the death right after the birth. A payload that is
  neither of the two strings is ignored and counted as `availability`. One availability topic may serve
  several devices. An availability topic is not also the topic of a point: such a document is refused, since a
  message on it would only ever be read as availability. A device that publishes values on its status topic
  needs them on another topic.

**Persistent session and configuration changes.** With `persistent_session: true` (and QoS 1) the broker keeps
the messages published while the agent is down, and the input receives them as samples, in order, when it
connects again. Stopping an input for a reload disconnects without unsubscribing, so the session keeps the
messages. The set of topics the input subscribed to is kept in `data_dir/mqtt/topics/<input id>.json` (a
sorted JSON list, written after the broker acknowledged the subscriptions; a topic refused at its first subscription is left out, one the set already held stays). At every connection the input
unsubscribes the topics of that file that its document no longer uses, then subscribes its own: so a topic
removed by a reload is dropped from the session at the next connection, and a message of it still queued in the
session is dropped and counted as `unmapped`, never emitted. The file is outside `data_dir/inputs/<input id>`,
which the agent removes on a rollback and when an input leaves the document, so a rollback also unsubscribes
the topics only the failed document used. The subscriptions are made again at every connection, whether or not
the broker kept the session. A message is acknowledged to the broker only after the input has handled it
(emitted its samples, or counted it as a read error), so one that arrives while the input is stopping stays in the
session and comes again at the next connection.

**Removing an input.** An input removed from the document leaves its persistent session on the broker, which goes
on queuing the QoS 1 messages of its topics until the broker expires the session or it is cleared. To avoid it,
apply once a document with `persistent_session: false` for that input before removing it (a clean session
discards the broker's session), or clear the session of its client id on the broker.

**Refused subscriptions.** A broker can refuse the subscription of a topic (SUBACK `0x80`, typically an ACL that
does not let the client read it). The input keeps the connection and its other topics. It logs a warning once
per connection for each refused topic, naming the topic and the input, and counts `subscribe_refused` once for
every point on that topic (once for a refused availability topic). A device whose points are all on refused
topics is no longer kept alive, so it dies after `death_tolerance`; a device with at least one accepted topic
stays alive. Under `sparkplug_b` the topic is the node filter `spBv1.0/<group>/+/<edge_node>/#`: its refusal
counts every point of the node and its devices, and only those agent devices stop being kept alive. Every
connection subscribes the document's topics again, so a refused topic is retried at the next connection: after a
reconnection, a reload or a restart. A topic refused at its first subscription is not written to the
subscription set; one the set already held (granted on an earlier connection, which a broker usually keeps in
the session) stays in it, so a document that drops it still unsubscribes it. There is no retry timer: fix the
ACL on the broker, then reload the configuration (`SIGHUP`) or restart the agent. `connected` turns true only
once the broker has answered the subscriptions.

**Client id uniqueness.** A broker keeps one connection per client id: when a second client connects with the
id of the first, it disconnects the first, and two clients sharing an id take each other's connection over
endlessly. The default id contains the agent id and the input id, so it is unique as long as every agent has its
own `agent_id`. Every apply refuses two `mqtt` inputs of the document that would connect to the same broker
with the same client id (two equal explicit `client_id`s, or an explicit one equal to another input's default),
with a message naming both inputs. The `laraplate-mqtt` outputs are part of the same check. `config validate` refuses equal explicit ids too, but it has no bootstrap and
so no agent id: an explicit id equal to another input's default id passes it and is refused at the apply. Across agents (an explicit `client_id` reused on another agent, or a
cloned machine running with the same `agent_id`) nothing can be checked in advance: when three connections in
a row drop less than 5 seconds after they were made, the input logs one warning that another client may be
using its `client_id`, naming the id; it warns again only after a connection that lasted 5 seconds or more.

### Sparkplug B

`connection.format: sparkplug_b` reads Sparkplug B (protobuf payloads under the
namespace `spBv1.0`) instead of JSON. Everything under "Connection" holds, except what the table below
lists as refused. The agent decodes the payloads itself, follows the births and deaths of the edge nodes and
their devices, and turns the metrics into samples of the points.

**Address.** `<group>/<edge_node>[/<device>]|<metric>`, split at the first `|`.

- The part before `|` has two levels (a metric of the edge node) or three (a metric of one of its Sparkplug
  devices), each non-empty and without `+`, `#` or `/`.
- The metric is the Sparkplug metric name, any non-empty string. It may contain `/` (`Node Control/Rebirth`)
  and a later `|`.
- `plant/line-1|Line/Speed` is the metric `Line/Speed` of the edge node `line-1` of the group `plant`;
  `plant/line-1/drive|Motor/Current` is a metric of its device `drive`.
- A metric is found by its name, or by its alias when the message carries only the alias (see "Aliases").

**One target per agent device.** A target is an edge node (group and edge node) or a Sparkplug device (group,
edge node and device). Sparkplug births and deaths belong to one target, and an agent device lives and dies
with its target, so:

- every point of an agent device must address the same target; `devices` entries with the same `device` name
  are one agent device, so this holds across them;
- two agent devices may not share a target;
- two points of one agent device may not address the same metric, entries with that name included.

A document that breaks one of these is refused with a fixed message naming the positions, never an address
(`devices[1]: points address more than one Sparkplug target`, `devices[1]: same Sparkplug target as
devices[0]`, `devices[0].points[2]: same metric as devices[0].points[0]`). The points of a node and the points
of one of its devices are two agent devices.

**What is refused with `sparkplug_b`.**

| Setting | Message |
|---|---|
| `timestamp` | `connection.timestamp: not with format sparkplug_b` (Sparkplug carries its own timestamps) |
| `topics` | `connection.topics: not with format sparkplug_b` |
| `availability` | `connection.availability: not with format sparkplug_b` (births and deaths are the availability) |
| `rebirth` with `json` | `connection.rebirth: needs format sparkplug_b` |

`read` is `subscribe` and `type` is required, as for `json`. A point address that is not in the Sparkplug form
is refused as `address: want <group>/<edge_node>[/<device>]|<metric>`.

**Subscriptions.** The agent subscribes, for every edge node a point addresses, to the one filter
`spBv1.0/<group>/+/<edge_node>/#`. It takes the node's own messages and those of all its devices, because the
Sparkplug sequence number `seq` is one counter shared by the node and all its devices: a gap can only be seen
by reading them all. A node that only devices of the document address is still read as a whole, so the NBIRTH
and NDEATH of the node reach those devices. The cost is broker traffic: a node with many devices that no point
addresses still delivers all their messages to the agent. The messages of a device no point addresses are
handled silently (the sequence number and the aliases are kept up to date) and give no samples and no
`unmapped` count. A message of a node that no point addresses, or on a topic that is not Sparkplug, is
`unmapped`. `NCMD`, `DCMD` and `STATE` messages are ignored without a count.

**Births and deaths.** The message types handled are `NBIRTH`, `NDEATH`, `NDATA`, `DBIRTH`, `DDEATH` and
`DDATA`.

- An NBIRTH puts the agent device of the node alive, and a DBIRTH that of the device; the metrics of the birth
  that points address give the first samples.
- An NDEATH puts dead the agent device of the node and every agent device of a Sparkplug device under that
  node; a DDEATH that of the device only.
- A device the agent has seen no birth for since it started is alive while the broker is connected, as every
  `json` device is, because births are not retained and waiting for one would leave every device dead until its
  node restarts. The broker missing for longer than `death_tolerance` is death, as for `json`.
- **Data after a death is a missed birth.** A node that died publishes no data until its next NBIRTH, so data
  of a node or device a death put offline proves that the birth which followed was lost. This happens after an
  agent outage with `persistent_session: true`: the node's NDEATH (its Last Will, QoS 1) is queued in the
  agent's session and delivered at the reconnection, while the NBIRTH and DBIRTH (QoS 0) are not queued. The
  NDATA or DDATA puts the target's agent device alive again (a DDATA under a node dead since its NDEATH puts the
  node's agent device alive too, an NDATA leaves the node's devices dead until their own data or birth), its
  samples are emitted, the message counts `missed_birth` once, and with `rebirth: true` the agent asks the node
  for a rebirth (at most once every 30 s per node). With `rebirth: false` the device revives all the same.
  A DBIRTH under a node dead since its NDEATH proves the same of the node: its NBIRTH was lost. It puts the
  node's agent device alive with the device's, counts `missed_birth` once and, with `rebirth: true`, makes the
  agent ask the node for a rebirth, as data does. A DBIRTH after a DDEATH of its device is an ordinary birth.
- The `bdSeq` metric ties a death to its birth. An NDEATH whose `bdSeq` differs from the last NBIRTH's is the
  stale Last Will of an earlier session and is ignored. The NDEATH is honoured when no NBIRTH was seen, when the last NBIRTH carried no `bdSeq`, or when the NDEATH has none.

**Aliases.** A birth declares each metric with its name, an alias (a number) and a data type; later data
messages may carry only the alias. The agent keeps the names, aliases and data types of the births, per
edge node and device, and resolves a metric by alias through them. An NBIRTH replaces the node's table, a
DBIRTH overwrites the aliases it declares. The tables survive deaths and reconnections. A data metric with an
alias no birth declared is dropped and counted `unknown_alias`, once per metric: it happens when the agent
starts after the node's birth (the births are not retained). The node publishes a new birth when asked or when
it restarts; with `rebirth: true` the agent asks.

**Sequence numbers.** `seq` runs 0 to 255 and wraps. The NBIRTH sets it. For NDATA, DBIRTH, DDATA and DDEATH
the agent expects the previous value plus one (modulo 256); another value counts `sequence_gap` and becomes
the last. A message without `seq`, the first message of a node after a connection, and the first one after an
NDEATH set the last value without a check, and a message without `seq` ends the tracking of that node until
the next one. A reconnection resets the tracking of every node, since a gap across an outage is expected.
`sequence_gap` and `malformed_payload` are counted even when the message comes from a device no point
addresses: they describe the node's stream.

**Rebirth.** With `rebirth: true` (default `false`), an unknown alias, a sequence gap or a missed birth makes the agent publish
an `NCMD` to `spBv1.0/<group>/NCMD/<edge_node>` with the Boolean metric `Node Control/Rebirth` set to true, at
QoS 0, not retained, at most once every 30 s per node. The node answers with new births. This is the only
message the agent ever publishes, and nothing is published with `rebirth: false`. The broker user then needs
the right to publish on that topic. A failed publish is logged at `debug` and tried again at the next trigger
after the 30 seconds. `probe` and `browse` publish a rebirth only with `rebirth: true` (see
[USAGE.md](USAGE.md#sparkplug-b)).

**Values.** Samples follow the lossless rules of "Conversion to the point's `type`", from the metric's
datatype, which is the one in the message or else the one learnt from the birth.

| Sparkplug datatype | Point `type` that takes it |
|---|---|
| Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, DateTime (milliseconds, as an integer) | the integer types, when the value fits (`uint64` above 2^63-1 is `bad`) |
| Float, Double | `float32` and `float64`, with the rules of `json`; the integer types too, when the value is whole and in range (a fraction or an out-of-range value is `conversion`) |
| Boolean | `bool` |
| String, Text, UUID | `string` |

Signed integers are two's complement at the datatype's width. Everything else is a `bad` sample with the read
error `conversion`: DataSet, Bytes, File, Template, PropertySet, PropertySetList, arrays, an unknown datatype, a
metric with no datatype, and a value that does not fit the point's type. A metric with `is_null` is a `bad`
sample and no read error, since it is the device's own report, even when its timestamp is out of range. A `bad`
sample carries the zero of the point's kind. `is_historical` metrics are ordinary samples.

A Float or Double is a typed binary number, so a whole value (`3.0`) is accepted by an integer point type, which
differs from `json`, where the text `3.0` is refused for an integer type.

**Quality.** The `Quality` property of a metric
sets the sample's quality: 192 and above `good`, 64 to 191 `uncertain`, below 64 `bad`. A property of another
type is ignored, and no property is `good`.

**Timestamp.** The metric's timestamp, else the payload's, else the arrival time. A timestamp before 1970 or
after year 9999 makes the sample `bad` with the read error `bad_timestamp`.

**Message outcomes.**

| Case | Result |
|---|---|
| The payload is above `max_payload` | dropped, read error `payload_too_large`, before any parsing |
| The payload is not a Sparkplug B protobuf | dropped, no sample; read error `malformed_payload`, once per message |
| A data metric with an alias no birth declared | dropped; read error `unknown_alias`, once per metric |
| `seq` is not the expected one | the messages are handled; read error `sequence_gap` |
| NDATA or DDATA of a node or device a death put offline, or a DBIRTH under a node an NDEATH put offline | the device (and for a DBIRTH the node) is alive again and the samples are emitted; read error `missed_birth`, once per message |
| A metric no point addresses | ignored, no count |
| A value that does not convert, a datatype that is not scalar | `bad` sample; read error `conversion` |
| A topic that is not `spBv1.0/<group>/<type>/<node>[/<device>]`, or of a node no point addresses | dropped; read error `unmapped` |

The read error kinds of this format are `unknown_alias`, `sequence_gap`, `missed_birth` and `malformed_payload`, besides the
`payload_too_large`, `bad_timestamp`, `conversion`, `unmapped` and `subscribe_refused` kinds of `json`.
Payload values are never written to a log, as for `json`.

**Read errors.** `read_errors` of `/status` and `laraplate_edge_input_read_errors_total{input, kind}` use the
kinds below. Like every input that reports its health, an `mqtt` input shows `timeout`, `connection`,
`exception` and `decode` from the start, at 0; this driver counts only `connection` among them and never
`timeout`, `exception` or `decode`. The kinds specific to `mqtt` (`payload_too_large`, `malformed_json`,
`bad_timestamp`, `conversion`, `availability`, `unmapped`, `subscribe_refused`, and under `sparkplug_b`
`unknown_alias`, `sequence_gap`, `missed_birth`, `malformed_payload`) appear at their first count.

| Kind | Counts |
|---|---|
| `connection` | any failure of the broker connection: a refused or reset connection, a failed TLS handshake, bad credentials, a password that does not resolve, a lost connection |
| `payload_too_large` | a message above `max_payload`, dropped |
| `malformed_json` | a message that is not valid JSON where a path or a timestamp needs it, once per message |
| `bad_timestamp` | a message whose `timestamp` is missing, unreadable, before 1970 or after year 9999, once per message |
| `conversion` | a value that does not convert to the point's `type`, per point |
| `availability` | an availability payload that is neither `online` nor `offline` |
| `unmapped` | a message on a topic no point subscribes to (under `sparkplug_b`: a topic that is not Sparkplug, or of a node no point addresses) |
| `unknown_alias` | `sparkplug_b`: a data metric with an alias no birth declared, once per metric |
| `sequence_gap` | `sparkplug_b`: a message whose `seq` does not follow the node's last one |
| `missed_birth` | `sparkplug_b`: an NDATA or DDATA of a node or device a death put offline, or a DBIRTH under a node an NDEATH put offline, which proves a birth was lost, once per message |
| `malformed_payload` | `sparkplug_b`: a payload that is not a Sparkplug B protobuf, once per message |
| `subscribe_refused` | a point on a topic whose subscription the broker refused, once per connection (once for a refused availability topic; under `sparkplug_b` a refused node filter counts every point of that node and its devices) |

Payload values, user names, passwords and broker addresses are never written to the logs at `info` and above.
Two warnings name more than the input: a refused subscription names its topic, and the duplicate client id
warning names the client id.

**Declared limits.**

- The sample time of a message is the agent's clock unless a payload timestamp is configured; retained and
  replayed messages are stamped with the time they arrive (see "Timestamp").
- A refused subscription is tried again only at the next connection (a reconnection, a reload or a restart),
  never on a timer.
- Two agents using one client id on one broker are seen only through the warning of connections that keep
  dropping (see "Client id uniqueness"); the document check covers the inputs of one agent only.
- A broker that does not keep the session (a restarted broker with no persistence, or one that drops sessions
  by policy) loses the messages published while the agent was down: the agent subscribes again but cannot
  recover them. Retained messages still arrive.
- A device with a Last Will that is not retained is seen only when the broker publishes it: an agent that was
  down at that moment misses the death until the device publishes `online` or data.
- Sparkplug B: the metrics of a point are scalars only (no DataSet, Template, arrays or bytes); the agent reads
  data and never writes: no `NCMD` or `DCMD` other than the rebirth request; the Sparkplug 3.0 primary host
  `STATE` is ignored.
- Only MQTT 3.1.1 over TCP and TLS: no MQTT 5, no WebSockets. The automated tests run the agent against an
  in-process broker only; try a new broker with `probe` before relying on it.

### The `file` driver

Watches a directory, local or a mounted network share, for the reports a measuring machine writes (a coordinate
measuring machine writes one per inspected part), reads each finished report once and turns it into typed
samples, with the serial and the order of the part as their context. The driver reads files only: the one
thing it writes is the move of a read file into `done/` or `error/` under the watched directory (or nothing at
all with `after_read: keep`), besides its own ledger under `data_dir`. This build reads CSV and Q-DAS reports
(see "Q-DAS reports"). `examples/file` and `examples/file/qdas` are complete documents; [USAGE.md](USAGE.md#report-files)
describes the `probe` and `browse` commands that go with it.

The directory is polled every `interval`: size and modification time of each file are compared with the last
listing. File system events are not used, since SMB and NFS mounts do not deliver them for changes made by
another host. A file is not an event stream: growing files, such as a log a machine appends to, are not
supported.

**Connection.** An unknown field in `connection`, `timestamp`, `context` or `csv` is an error, named with its
path (`connection.<key>: unknown field`). Every error of the driver names the field and never repeats the
value, so a path or a column name does not reach a log.

| Key | Default | Meaning |
|---|---|---|
| `directory` | | required: an absolute path. Only its top level is read; subdirectories are never entered. |
| `format` | | required: `csv` or `qdas` (anything else is `connection.format: want csv or qdas`). `qdas` is described under "Q-DAS reports". |
| `pattern` | `*` | a glob on the file name (Go `path.Match`), such as `*.csv`, matched case-insensitively. A name that starts with `.` and one that ends in `.tmp`, `.part` or `~` (in any letter case) is never read, whatever the pattern. A range inverted once lowercased, such as `[Z-a]`, is refused. |
| `interval` | `2s` | the polling period, at least `500ms` |
| `stable_for` | the larger of `5s` and `interval` | how long a file's size and modification time must stay unchanged before it is read; at least `interval` |
| `max_file_size` | `16MiB` | a number of bytes, or a size written `<n>KiB` or `<n>MiB`, from 1 byte to 16 MiB. A larger file is not read (read error `file_too_large`) |
| `max_files_per_scan` | `100` | files read in one scan, oldest modification time first, from 1 to 10000; the rest wait for the next scan |
| `after_read` | `move` | `move` or `keep` (see "What happens to a file") |
| `seen_retention` | `30d` | how long the ledger keeps the hash of a read file: a Go duration or a number of days (`30d`), at least `1h`, at most `36500d` |
| `encoding` | `utf-8` | `utf-8`, `windows-1252` or `iso-8859-1`; a UTF-8 byte order mark is skipped |
| `timezone` | the agent's local zone | an IANA name (`Europe/Rome`) used for timestamps written without an offset. The names resolve on every platform, Windows and minimal images included. |
| `timestamp` | the file's modification time | `{column, format}`: where the sample time is in the file (see "Timestamp"); refused with `qdas`, whose time is `K0004` |
| `context` | none | `{serial, order_ref, operation_ref, lot}`, each naming the column that holds the value (see "Context"); with `qdas` each names a K-field |
| `csv` | | the CSV settings below; refused with `qdas` |

`Start` checks nothing in the directory and returns at once; scanning runs in the background. A directory
that does not exist or cannot be listed is never a failing start (a network share may be mounted after the
agent starts): after `death_tolerance` without a successful listing the devices of the input are reported
dead (see "Death and birth").

**CSV settings** (`connection.csv`):

| Key | Default | Meaning |
|---|---|---|
| `delimiter` | `,` | one character, not a quote, a digit or a line break; must differ from `decimal`; `;` is common in European exports, a tab is written `"\t"` |
| `decimal` | `.` | the decimal separator of numbers, `.` or `,`. The delimiter may not be the same character (so with `,` it may not be `,`). |
| `header_row` | `1` | the 1-based line that holds the column names. The lines before it are skipped, blank ones counted: it counts physical lines. |
| `layout` | `wide` | `wide` or `long` |
| `key_column` | | with `long` only, then required: the column that names the characteristic |
| `value_column` | | with `long` only, then required: the column that holds the measured value |

`read` is `event` only (`subscribe` and `poll` are refused, as `byte_order` is). `type` is required.

**Layouts.**

- `wide`: one row per part, one column per characteristic (a logger, a table export). Each data row gives one
  sample per point, with that row's timestamp and context. A `wide` file with more than one data row and no
  `timestamp` is refused (`malformed_file`): the parts would share one timestamp, and the backend keeps only
  the first measurement of a signal and a timestamp. A file with one data row and no `timestamp` takes the
  modification time.
- `long`: one row per characteristic, the whole file is one part (a per-part report). Each row whose
  `key_column` is the address of a point gives that point's sample. The timestamp and the context are read
  from the first data row that has them.

**Address.** `wide`: the column name as it is written in the header, trimmed of spaces. `long`: the value of
`key_column`, trimmed. A column or key that no point addresses is ignored without a count, since reports carry
many more fields than are wanted. Two header columns with an addressed name in `wide`, or an addressed key
repeated in `long`, refuse the file (`malformed_file`): the driver cannot tell which value is meant. Several
points may share one address.

**Timestamp.** Without `timestamp` every sample of a file takes the file's modification time (a rename or a
move keeps it), never the time of reading. With `timestamp: {column, format}`, `format` is `rfc3339`, `unix_s`,
`unix_ms`, or a layout written with the tokens `YYYY`, `MM`, `DD`, `hh`, `mm` and `ss` and literal
separators, such as `DD.MM.YYYY hh:mm:ss`. A layout needs `YYYY`, `MM` and `DD`, each token at most once, and
its literal text holds no letter or digit. A value without an offset (a layout always, `rfc3339` when it has
none) is read in `timezone`, which is how most measuring software writes its times. A timestamp column that
is not in the header refuses the file (`malformed_file`), as a missing context column does. A timestamp that
does not read, or that is before 1970 or after year 9999, makes the samples of that row `bad` and counts
`bad_timestamp`.

**Context.** Each key of `context` names a column: `context: {serial: "Serial No", order_ref: "Order"}`. A
sample of a row carries the values of that row, an empty cell giving no key; a row with no context value has
no context at all. In `long` the context is the one of the first rows that have each value. A context column
that is not in the header refuses the file (`malformed_file`), since the mapping is wrong for every row. The
backend uses the context to attach the measurement to the quality check of the operation that made the part.
Context values are never written to a log.

**Conversion** to the point's `type` is lossless or the sample is `bad`, with the rules of the `mqtt` plain
payloads (see "Conversion to the point's `type`" under the `mqtt` driver): booleans are `true`/`false`,
`1`/`0` and `on`/`off`, numbers a plain decimal number. With `decimal: ","` the comma is turned into a point
before the conversion, so `12,5` is 12.5, and a numeric value that contains a `.` is a conversion error:
thousands separators are not accepted (`1.234,5` is `bad`). A `string` point keeps its text as it is. A `bad`
sample carries the zero of the point's kind.

**Outcomes** of reading a file:

| Case | Result |
|---|---|
| A point's column is not in the header, or its key is absent in `long` | no sample for that point; read error `missing_field`, once per file |
| An empty cell | no sample for that point: a characteristic not measured on this part |
| A value that does not convert | `bad` sample; read error `conversion` |
| A timestamp that does not read | `bad` samples for that row; read error `bad_timestamp`, once per row |
| A row with another number of fields than the header, or a quote that does not close | its samples are `bad`, without context; read error `malformed_row`, once per row |
| Text that is not valid in the `encoding`, no header row, a context or timestamp column missing from the header, a duplicate addressed name, several `wide` rows without `timestamp` | no samples; the file is refused, read error `malformed_file` |
| A file above `max_file_size` | not read; read error `file_too_large` |

The read error kinds, with `listing` and `move_failed` below, are those of `/status` and of
`laraplate_edge_input_read_errors_total{input,kind}`. `listing` counts a directory that cannot be listed.

**What happens to a file.**

1. **Stability.** A file is read only when its size and modification time have not changed for `stable_for`;
   a change restarts the wait. A file that cannot be opened (a writer holds it, as on Windows) is tried again
   at the next scan. An exporter that writes `report.tmp` and renames it to `report.csv` works as it is: the
   `.tmp` is never read.
2. **Read.** A ready file is read whole and its SHA-256 computed. Files are taken oldest modification time
   first, so a backlog arrives in measuring order, at most `max_files_per_scan` at a time. The directory is
   listed before anything else is done in a scan: nothing is committed, moved or written while it cannot be
   listed.
3. **The ledger.** The pair of hash and modification time of every read file is kept in
   `data_dir/file/seen/<input id>.json`, written atomically, outside the state directory the agent removes on a
   rollback. A file whose pair is in the ledger is never read again, whatever its name: a copy dropped twice
   gives no sample. The modification time is part of the pair because it is the timestamp of a report that has
   none, so two identical reports written at different times are two parts, while a rename or a move is the
   same report. Entries older than `seen_retention` are dropped, counted from the scan that no longer finds the
   file, so an entry whose file is still there never expires. A file is the same file only with the same name and the same modification time: an exporter that rewrites `result.csv` every time does not keep the entries of its older reports alive. A ledger that does not parse is renamed
   `<input id>.json.corrupt-<unix seconds>`, a warning is logged, and the input starts with an empty one: the
   reports still present are read again, and the backend drops their repeated samples (see below).
4. **Deferred commit.** The samples are emitted, the file is then held pending in memory. At a scan at least
   `max(interval, 1s)` after the emit, it is committed: first the ledger, then, with `move`, the file goes
   into `done/` under the watched directory, or into `error/` when the whole file was refused (`malformed_file`,
   `file_too_large`). Both directories are created on first use, and a name already taken there gets `-1`, `-2`,
   ... before the extension. The wait gives the samples time to reach the disk buffer: a power cut or a reload
   in that window would otherwise lose a report. The price is that a file still pending when the agent stops or
   crashes is read again at the next start. That is harmless: its samples carry the same timestamps (from the
   file, or from the modification time that a rename preserves) and the same context, and the backend drops a
   measurement whose signal and timestamp are already stored. A duplicate is logged and moved to `done/`
   without samples.
5. **`keep`.** With `after_read: keep` nothing is moved: the ledger alone stops a second read, which is what a
   read-only share needs. The driver remembers name, size and modification time of the files it committed and
   does not read or hash them again while those are unchanged. Such files do not count towards
   `max_files_per_scan`, so a directory full of old reports never starves a new one.
6. **A file that cannot be moved** (a read-only share, no permission) with `move`: read error `move_failed`,
   once per file, and a warning; the file is not read again and the input keeps running. Use `keep` on a share
   the agent may not write to. A file above `max_file_size` under `keep` is not hashed, so it is not in the
   ledger and is refused again after each restart.

Each file is logged at `info` with its name, the number of samples and its outcome: `read`, `duplicate` or
`refused` (with the read error kind). There is no per-file metric.

**Devices.** Each file is offered to every point of every device of the input. The usual layout is one input
per directory and one device per measuring machine.

**Death and birth.** A scan whose listing succeeds renews every device of the input, so silence never kills
one: a measuring machine may write nothing for hours. A listing that fails (a share unmounted, a permission
lost) is counted as `listing`, and the input is `connected` false until the next one succeeds. After
`death_tolerance` without a successful listing every device of the input is reported dead, and the next
successful listing is their birth. Nothing is read, moved or recorded in the ledger while the directory is
unreachable.

**Configuration changes.** The ledger is kept per input id and survives reloads and restarts, so changing the
points of an input does not read the old files again.

**Sample context in the agent.** The context of a sample (the four keys `serial`, `order_ref`, `operation_ref`
and `lot`) travels through the buffer and into the envelope, where it is the `context` of the sample. The
transforms keep the context of the sample they transform. A transform that drops samples (`deadband`,
`min_interval`, `debounce`) drops their context with them, so a measurement point should not use one. A signal
derived by a plugin processor has no context. A plugin input cannot set a context and a plugin output
receives samples without it: the plugin SDK has no field for it in this build.

#### Q-DAS reports

With `format: qdas` the driver reads the Q-DAS ASCII transfer format (AQDEF) that coordinate measuring machines and
Q-DAS software write. `examples/file/qdas` is a complete document with a report written as coded lines.

**Settings.** There is no `qdas` block. `csv` and `timestamp` are refused with `format: qdas`
(`connection.csv: not allowed with format qdas`): the time of a sample is `K0004` (see
"Timestamp and records"). `context` keys are K-fields, `K` and four digits in upper case, from `K0005` to `K0099`
(`context: {serial: K0014, order_ref: K0053}`); with `csv` they stay column names. `pattern`, `interval`,
`stable_for`, `max_file_size`, `max_files_per_scan`, `after_read`, `seen_retention`, `encoding` and `timezone`
work as for CSV. Exporters on Windows usually write `windows-1252`: set `encoding` to it when a description such
as `Ø Bohrung` reads wrong or the file is refused as not valid text.

**Files.** Under `qdas` only the names ending in `.dfq`, `.dfd` and `.dfx` (in any letter case) are considered,
after `pattern`.

- A `.dfq` holds the description and the values and is a report alone.
- A `.dfd` (description) and a `.dfx` (values) of the same base name are one report, the pair. The stem must match
  exactly and the extension in any letter case, so `a.dfd` pairs with `a.DFX`. `pattern` must match both names
  (`*.df*`, not `*.dfx`). A pair is read when both files are stable: the `.dfd` text, a line end, then the `.dfx`
  text. An exporter that writes the `.dfx` first is waited for.
- A `.dfd` is never a report alone, and a `.dfx` without its `.dfd` waits (`browse` shows it as `incomplete`). An
  orphan `.dfd` is never moved.
- The ledger entry of a pair is keyed on the length of the `.dfd`, its bytes and the `.dfx` bytes, with the `.dfx`'s
  modification time, and named after the `.dfx`. `max_file_size` applies to each file. Both files are moved
  together under one free suffix (`a-1.dfd` and `a-1.dfx`), and a pair that is refused goes to `error/` together.
  A move that fails for either file counts `move_failed` once per report and is retried for the file still there.
  `max_files_per_scan` counts reports.

**Lines.** Lines end with LF or CRLF and blank lines are skipped. A line that starts with `K` is a coded line: `K`,
four digits, an optional `/` and a decimal index, then one space or the end of the line; the rest, trimmed, is
the value. A key without an index is index 1. A line starting with `K` of another shape refuses the file. Keys the
driver does not use are ignored. Any other line is a value line.

**Characteristics.** Their number is `K0100` when present, else the highest index of the `K2xxx` lines. The
number and every index are capped at 100000. A `K0100` that is not a number or is negative refuses the file, and
so does a `K0xxx` index above the number of characteristics (`K0100`, or else the highest `K2xxx` index), also
before any record. The values of a characteristic are described by the `K2xxx` lines with its index: `K2001` its number,
`K2002` its description, `K2004` its type (`1` is attributive), `K2101` the nominal, `K2110` and `K2111` the
limits, `K2142` the unit. `K2xxx/0` sets a field for every characteristic that has no value of its own: an own
`/i` wins. `K1xxx` describes the part: a `K1xxx` index above 1 refuses the file (one part type per file). A value
line or a coded value before any characteristic is defined refuses the file. The descriptive fields are shown by
`browse` and never sent.

**Address.** The `K2001` value of the characteristic, trimmed. `#<n>` addresses the characteristic of index `n`
(1-based) only when it has no `K2001`: a point that uses `#<n>` on a numbered characteristic has no sample and
counts `missing_field`. Several points may share one address. A `K2001` value addressed by a point and carried by two
characteristics refuses the file (`malformed_file`), as a repeated key does in CSV.

**Records.** A part is one record, built from the value lines and the coded lines.

- A value line holds one block per characteristic, separated by `0x0F`, and its fields are separated by `0x14`, in
  the order `K0001` (value), `K0002` (attribute), `K0004` (date and time), `K0005` (events), `K0006` (batch),
  `K0007` (cavity), `K0008` (inspector), `K0010` (machine), `K0011` (process parameter), `K0012` (gage). Fields
  beyond the tenth are ignored and a missing trailing field is empty. A value line with another number of blocks
  than there are characteristics makes its samples `bad`, with one `malformed_row`.
- Coded `K0001/i` starts a new record when the current one has a value for `i`, else adds to it. A coded `K0002`
  to `K0099` with index `i`, after a record, sets that field of characteristic `i` in the last record; with index
  `0` it sets the field for the whole record. Before any record it is ignored. `K0001/0` refuses the file.

**Timestamp and records.** The time of a sample is the `K0004` of its characteristic, else the record's `/0`, else
the record's lowest-index `K0004`, written `DD.MM.YYYY/hh:mm:ss` (the seconds may be missing) and read in
`timezone`. A record without any `K0004` takes the file's modification time when it is the only record of the
file; with more than one record and one of them without `K0004` the file is refused (`malformed_file`), for the
reason given for `wide` CSV. A `K0004` that does not read makes the samples of that record `bad` and counts one
`bad_timestamp`.

**Values.** `K0001` is converted to the point's `type` with the rules of CSV, the decimal separator being `.`: a `,`
is a `conversion` error. An empty value gives no sample. A `K0002` attribute of `255` or `256` marks the value as
excluded (invalid): no sample and no count, so a characteristic excluded in one part and valid in another gives
exactly one sample. A point that addresses an attributive characteristic (`K2004` `1`) has no sample and counts one
`missing_field` per file: the value block of those is not read (see the limits). A file that holds only a
description, with no value, is read with zero samples, no read error, and moved to `done/`.

**Context.** For each mapped key the sample carries the record's `/0` value, else the value of the lowest
characteristic index that has one; an absent field gives no key. In a report of several parts, each value line is
followed by its own `K0014/0` and `K0053/0` lines, and each part's samples carry that part's serial and order.

**Outcomes** of reading a Q-DAS report (the read error kinds are those of CSV):

| Case | Result |
|---|---|
| A point's address is not a characteristic of the file, a `#<n>` on a numbered one, or an attributive characteristic | no sample for that point; read error `missing_field`, once per file |
| An empty value, or an attribute of `255` or `256` | no sample, no count |
| A value that does not convert (a `,` decimal included) | `bad` sample; read error `conversion` |
| A `K0004` that does not read | `bad` samples for that record; read error `bad_timestamp`, once per record |
| A value line with another number of blocks than characteristics | its samples are `bad`, without context; read error `malformed_row`, once per line |
| Text not valid in the `encoding`, a coded line of a wrong shape, a value or coded value before any characteristic, an index above 100000, a `K0xxx` index above the number of characteristics (`K0100`, or else the highest `K2xxx` index), a `K0100` that is not a number or is negative, `K0001/0`, `K1xxx` of an index above 1, an addressed `K2001` carried twice, several records and one without `K0004` | no samples; the file is refused, read error `malformed_file`; with `move` the report goes to `error/` |
| A file above `max_file_size` (either file of a pair) | not read; read error `file_too_large` |

**Cost.** Memory and work grow with the size of the input, not with `K0100`: a file cannot make the driver
allocate more than a bounded multiple of its own size.

**Q-DAS limits.**

- One part type per file: `K1xxx` of an index above 1 refuses the file, since a characteristic-to-part mapping is
  not settled by the public descriptions of the format.
- Attributive characteristics (`K2004` `1`) are not read: their value block differs and the public sources do not
  settle it. `browse` marks them `attributive, not read`.
- A `.dfd` shared by many `.dfx` files of other names (the counter layout of Q-DAS monitoring folders) is not
  supported: a `.dfx` is paired with the `.dfd` of its own name only.
- Two `.dfx` names that differ only in the case of the extension (`a.dfx`, `a.DFX`) share one `.dfd`, and only one
  of the two pairs is read: the older `.dfx`, or the name first in byte order. The other `.dfx` is not read: with
  `move` it is left `incomplete` once the `.dfd` is moved, with `keep` it waits while the first pair is kept.
- A `.dfx` whose `.dfd` was moved but whose own move keeps failing is, after a restart, left alone as `incomplete`:
  its ledger entry stays, it is never read again and never moved. Only the first `move_failed` warning names it.
- At most 100000 characteristics, and an index above it refuses the file.
- The format description comes from public sources, not from the AQDEF manual, which is not freely downloadable.
  Try a new exporter with `probe` and `browse` before relying on it.

**Declared limits.**

- Files are read whole, once. Growing files, subdirectories, Excel and other binary formats, and file system
  events are not supported. Symbolic links and other non-regular files in the directory are not read.
- Rows whose fields are all blank, such as the `;;;` rows Excel appends after the data, are ignored.
- `probe` attributes a read error to the points of a file as a whole (`malformed_file`, `file_too_large`) or to
  the points that have a bad sample, per file and not per point.
- A file above `max_file_size` under `keep` is refused again after each restart, since it is never hashed.
- The automated tests use files written to temporary directories, never a real measuring machine or share: try
  a new export with `probe` and `browse` before relying on it.

### The `serial` driver

Opens one serial port (a gauge, a caliper behind a Digimatic-to-RS-232 cable, a multiplexer, a bench instrument, a
barcode reader set to serial mode), cuts the byte stream into frames and turns each frame into a sample of the
point it belongs to. A barcode scanned at the station (the serial of the part, the order) becomes the context of
the measurements that follow on the same port. The driver writes to the instrument only the `requests` of the
document. `examples/serial` is a complete document; [USAGE.md](USAGE.md#serial-ports) describes the `probe` and
`browse` commands that go with it. USB keyboard-wedge (HID) readers are not supported: set the reader to serial
mode (see USAGE.md). A frame is text: binary protocols and checksums are not read.

An input opens one port. Several instruments on one port (a multiplexer) are several devices of the input, or
several points of one device; a port belongs to one input: two `serial` inputs with the same `connection.device`
are refused when the document is validated (`inputs.<i>.connection.device: the same port as inputs.<j>`). The
names are compared as written, so the same port under two names (a `/dev/serial/by-id/` link and its
`/dev/ttyUSB0` target) is not caught there; outside root on Linux, and always on Windows, the second open then
finds the port busy.

**Connection.** An unknown field in `connection`, `framing`, `context` or `requests` is an error, named with its
path (`connection.<key>: unknown field`). Every error of the driver names the field and never repeats a value,
a frame or a context value. The line settings keep the names and rules of `modbus` `rtu`.

| Key | Default | Meaning |
|---|---|---|
| `device` | | required: the port. `/dev/ttyUSB0`, `/dev/serial/by-id/...` (recommended on Linux: it stays the same across replugging) or `COM4` |
| `baud` | | required: a positive integer |
| `data_bits` | `8` | 5 to 8 |
| `parity` | `none` | `none`, `even` or `odd` |
| `stop_bits` | `1` | 1 or 2 |
| `framing` | `{terminator: "\r"}` | where a frame ends (see "Framing") |
| `max_frame` | `1024` | the longest frame, in bytes, from 1 to 65536; a longer one is dropped, read error `frame_too_long` |
| `encoding` | `utf-8` | `utf-8`, `windows-1252` or `iso-8859-1`, as for `file` |
| `context` | none | a list of rules `{key, match, group}` (see "Routing and context") |
| `context_ttl` | none | a positive duration; a context key older than this is dropped. Without it a key lasts until it is set again |
| `requests` | none | a list of `{command, every}` (see "Requests") |
| `request_timeout` | `1s` | with `requests`: how long an answer is awaited before the next command may be sent |

JSON and YAML escapes (`"\r"`, `"\n"`, `"\u0002"`) write control characters in `framing` and `requests`; the
driver has no escape syntax of its own. `start`, `terminator` and `command` are JSON strings, sent and matched as
their UTF-8 bytes: a character from `"\u0080"` up becomes two or more bytes (`"\u00ff"` is `C3 BF`, not `FF`), so
use ASCII control or printable characters there.

`read` is `event` only (`subscribe` and `poll` are refused). `type` is required. `address` is a regular
expression and is required.

**Framing.** `connection.framing` has exactly one of `terminator`, `length` and `gap`, and an optional `start`:

| Key | Meaning |
|---|---|
| `terminator` | a string of 1 to 4 bytes that ends a frame and is not part of it: `"\r"`, `"\r\n"`, `"\u0003"` |
| `length` | a frame is exactly this many bytes, from 1 to `max_frame` |
| `gap` | a frame ends after this much silence on the line, at least `20ms`; for an instrument with neither terminator nor fixed length |
| `start` | with any of the three: one character that begins a frame (`"\u0002"`); the bytes before it are discarded and the character itself is not part of the frame |

- Before routing, CR, LF and NUL around a frame are removed, so a `"\r"` terminator also reads lines ended by
  `"\r\n"`: every frame is read once and no `"\n"` leads the next value. An empty frame is ignored without a
  count. The text is then decoded from `encoding`; a frame that is not valid there is dropped (`decode`) and the
  next one is read normally.
- With `terminator` or `length`, the bytes of an unfinished frame are dropped (`incomplete_frame`) when nothing
  more has arrived for 2 s after the last byte, so a half frame left by a cable pulled in mid-message is never
  joined to the next one. The wait counts from the last byte, not the first, so a slow line (300 baud) may take
  longer than 2 s to deliver a long frame and still completes it. With `gap` the silence itself ends the frame
  and this rule does not apply.
- A frame longer than `max_frame` is dropped (`frame_too_long`) and the reader resynchronises at the next
  terminator, start character or silence. The framer keeps at most `max_frame`, plus the length of the
  terminator, plus 2 bytes in memory: a frame of exactly `max_frame` bytes followed by more than two trailing
  CR, LF or NUL bytes (a gauge that sends `"\r\n\r\n"` after each value) is counted `frame_too_long`. Raise
  `max_frame` for such an instrument.
- When the port is lost, what is held in the reader is dropped without a count.
- A port can be opened in the middle of a frame (an instrument that streams, an adapter plugged back in while the
  gauge sends). Whatever reached the port before the open is flushed, and the reader then drops bytes until a sync
  point: a read cycle of 100 ms with nothing on the line, a `start` character, a `terminator` (the bytes up to
  and including it are dropped), or a command of `requests` written to the port (what follows is its answer, so
  the first answer of a polled instrument is read, unless bytes were already dropped). With `gap` the first
  silence of `gap` is the sync point, counted from one read timeout before the first quiet cycle (the buffer was
  flushed at the open), so a `gap` of 100 ms or less ends at the first quiet cycle (the bytes before it are
  dropped). Dropped bytes other than CR, LF and NUL count `incomplete_frame` once. So
  `...5.250\r01A+1.000\r` arriving in the first read gives only `01A+1.000`.

**Routing and context.** Each frame is tried against the `context` rules, in order, then against the points in
document order across the devices of the input. The first match takes the frame; it is offered to nothing else.

- A **context rule** has `key` (`serial`, `order_ref`, `operation_ref` or `lot`, each at most once),
  `match` (a regular expression, Go RE2 syntax) and `group` (the capture group that holds the value: `1` by
  default, `0` for the whole match). A frame that matches sets that key and gives no sample. A match with an empty
  value clears the key. A `group` the expression does not have is refused.
- A key keeps its value until a new frame sets it again, or until `context_ttl` passes since it was set; keys are
  independent. Every sample of the input carries the keys in force **when its frame was read**, never at the
  time it was routed: a later scan never changes a sample already read, and a measurement read just before the
  scan of the next part still belongs to the previous one. To make this exact the driver remembers the
  current value of each key and the one before it, so a frame older than two scans of the same key finds no value
  for it. The context is kept in memory only: a restart or a reload starts with none (logged at `info` when
  the input had one). Losing the port does not clear it, so a cable pushed back in does not lose the part;
  `context_ttl` is the guard against a stale one. Set `context_ttl` to a little more than the longest time a part
  stays at the station: too short loses the part under measurement, too long (or none) attaches a measurement to
  the part before it when an operator skips a scan.
- A change of a context key is logged at `info` with the key and its new value; this is the one place a context
  value reaches a log. A scan that repeats the value in force (an operator scanning the same part twice) changes
  nothing and is not logged; a value expired by `context_ttl` counts as absent, so scanning it again is a change.
  Unmatched frames are logged at `debug` only, quoted, truncated to 80 bytes and rate-limited; the summary of the
  frames counted in a window (and the one written when the input stops) stays at `debug` too.
- A **point**'s `address` is a regular expression; the first capture group, if the expression has one, is the
  value text, otherwise the whole frame. An expression that needs more groups uses non-capturing ones
  (`(?:...)`). The text is converted to the point's `type` with the rules of the `mqtt` plain payloads (see
  "Conversion to the point's `type`" under the `mqtt` driver): lossless, or the sample is `bad` and the read
  error is `conversion`. For a numeric `type` the value text is first trimmed of surrounding spaces and the
  leading zeros of its integer part are dropped, keeping an optional sign and one digit before the point or when
  the integer part is all zeros, since gauges pad their values: a Mitutoyo Digimatic `01A+00012.345` reads `12.345`,
  `-0001.5` reads `-1.5`, `000` reads `0` and `00.5` reads `0.5`. A `string` or `bool` point gets the text as is. Transforms follow as usual. Two points with the same address are allowed but the second
  never receives a frame: it is logged at `warn` when the document is applied.
- A frame that no rule and no point matches gives no sample and counts `unmatched`.
- The time of a sample is the agent's clock when the last byte of its frame was read: instruments on a serial
  line do not send a time. A sample takes the priority of its point, as for `file`.

**Requests.** For an instrument that answers only when asked, `requests` lists commands sent at fixed intervals:

```yaml
requests:
  - {command: "?\r", every: 1s}     # a single gauge asked once a second
  - {command: "01\r", every: 5s}    # channels of a multiplexer
  - {command: "02\r", every: 5s}
```

- `command` is 1 to 64 bytes and `every` at least `100ms`. A command is a read request, as a Modbus read is.
- Commands go one at a time: after a command the driver waits for a frame or for `request_timeout`, so the
  instrument never sees a queue. When several are due, the one due earliest goes first, ties in document order.
  A command whose turn passes while another waits is sent once, late, not twice, and a channel that never answers
  does not stop the others: they are still asked every cycle.
- A command that gets no frame within `request_timeout` counts `no_response`; a frame that arrives later is still
  routed. The driver does not pair answers with commands: the routing above tells them apart (a multiplexer
  prefixes the channel), as it does for a frame sent unsolicited.
- Requests start once the port is open and stop when it is lost.
- On 2-wire RS-485 the adapter may hear its own command: an adapter that echoes it hands the command back as a
  frame, which frees the request slot at once, so the next command may follow before the instrument answered. The
  echo is routed like any frame (usually `unmatched`, or give it a point that matches nothing useful); the answers
  are still attributed correctly, since routing is by regular expression and not by request. Turn the echo off in
  the adapter when it can be.

**Opening the port.** `Start` returns at once; the port is opened in the background with a backoff, so a USB
adapter plugged in later, or a port a reloaded instance still holds, is opened when it becomes free and is
never a failing start. A failure counts `open`; the log says whether the port is missing, busy or refused by
permission (on Linux it names the `dialout` group), once per cause until the port holds. The port is exclusive:
on Windows by the system, on Linux the driver takes it with `TIOCEXCL`, so a second program (or `probe`, while
the agent runs) gets "port busy" instead of interleaved frames. Linux does not enforce `TIOCEXCL` for root: an
agent running as root does not keep another root program (or a second input naming the port another way) off the
port. Run the agent as its own user in the `dialout` group. A read or write error (an adapter unplugged) closes
the port, counts `port_lost` and goes back to opening. Each loss is counted, but it is logged at `warn` once per
episode, which ends, like the backoff's, once the port holds. The backoff, and the once-per-cause open warnings, start again only once
the port holds: it delivered a frame, or stayed open for a minute (the backoff maximum). A port that opens and
fails at its first read (a flaky adapter) therefore still backs off up to a minute instead of reopening twice a
second.

**Death and birth.** While the port is open every device of the input is renewed on every read cycle, whether
frames arrive or not, so silence never kills one: a gauge may send nothing for hours. With `requests` it is
renewed on every frame instead, so an instrument that is asked and never answers is gone. After
`death_tolerance` with the port not open, or, with `requests`, without any frame, every device of the input is
reported dead, and the next open (or the next frame) is their birth. The context survives a death. A half
frame is never carried across a reopening.

**Read errors** (`/status` and `laraplate_edge_input_read_errors_total{input,kind}`):

| Kind | Meaning |
|---|---|
| `open` | the port could not be opened: missing, busy or no permission |
| `port_lost` | a read or write failed on an open port |
| `frame_too_long` | a frame above `max_frame` was dropped (also the case of the buffer cap above) |
| `incomplete_frame` | the bytes of an unfinished frame were dropped after 2 s of silence, or the tail of a frame was dropped while syncing after an open |
| `decode` | a frame is not valid in `encoding` |
| `unmatched` | a frame matched no context rule and no point |
| `conversion` | the captured text does not convert to the point's `type`: a `bad` sample |
| `no_response` | a request got no frame within `request_timeout` |

`laraplate_edge_input_connected{input}` follows whether the port is open.

**Declared limits.**

- Keyboard-wedge (HID) readers, binary frames and checksums, a context shared between inputs, a context kept
  across restarts, pairing answers with requests and writing anything but the configured requests are not built.
  There is no regular-expression framing: a regular expression over a stream cannot tell where a frame ends, so it
  selects frames (the `address` of a point) instead of cutting them.
- The automated tests use a pseudo-terminal on Linux and a fake port, never a real instrument; a real COM port is
  not exercised on Windows. Try a new instrument with `probe` before relying on it.

## Transforms

A point's `transforms` is a chain of steps applied, in order, to every sample the driver reads, before
the sample is routed to the outputs and buffered. A step is an object with one key, the transform, whose
value is its parameter:

```yaml
- signal: press_force
  address: press_force
  type: float64
  unit: N
  read: subscribe
  transforms:
    - scale: 1000          # kN to N
    - deadband: 2000       # send a change of at least 2000 N
    - heartbeat: 5m        # and the last value at least every 5 minutes
```

A sample produced by a step goes through the steps after it. A point without `transforms` is sent as the
driver reads it. Try a chain offline on recorded samples with `probe --record` and `config test`
([USAGE.md](USAGE.md#trying-transforms-probe-and-config-test)).

### Kinds and the type check

Values have one of four kinds: boolean, integer, float, string; "number" below means integer or float.
The point's `type` gives the kind the driver produces: `bool` a boolean; `int16`, `uint16`, `int32`,
`uint32`, `int64`, `uint64` an integer; `float32`, `float64` a float; `string` a string; a point without
`type` a float. Each transform accepts some kinds and produces one (the catalogue below).

`config validate` and every apply check each chain from the point's kind, step by step. A chain that
cannot work refuses the document with one message per chain:

```
inputs.0.devices.0.points.3.transforms: input *, device *, signal press_force, step 2 (bit): accepts integer, got float
```

The message names the step by its position (from 1) and its transform, never a parameter value. The input
id, device and signal are named only when they have the shape of a document key (a lowercase letter, then
up to 31 lowercase letters, digits or `_`); any other name, such as `press-07` or `press-line`, is shown
as `*`, and the path locates the chain. Parameters are checked by the schema first, with their own path
(`inputs.0.devices.0.points.3.transforms.1.round: must be at most 10`); a key of a `map` table appears
in such a path under the same rule.

### Catalogue

| Transform | Parameter | Accepts → produces | Behaviour |
|---|---|---|---|
| `scale` | number | number → float | multiplies |
| `offset` | number | number → float | adds |
| `round` | integer 0 to 10 (decimals) | float → float; an integer passes unchanged and stays an integer | rounds half away from zero, on the decimal digits of the value as written (`1.005` with 2 decimals is `1.01`) |
| `bit` | integer 0 to 63 | integer → boolean | the bit at that index, 0 the least significant |
| `bcd` | `true` | integer → integer | decodes binary-coded decimal (`0x1234` is `1234`); a nibble above 9 or a negative value is a runtime error |
| `map` | `{table: {key: value}, default?}` | any → the kind of the table values | see "map" below |
| `valid_range` | `{min?, max?}`, at least one, `min` not above `max` | number → the same kind | a value outside `[min, max]` keeps its value and gets quality `bad` (not a runtime error) |
| `deadband` | number of at least 0 (absolute), or `"N%"` (of the last sent value) | number → the same kind | sends a sample when it moved from the last sent value by at least the threshold, or when its quality changed; the first value always passes |
| `heartbeat` | duration | any → the same kind | resends the last value with the current time when nothing left the step for the duration |
| `min_interval` | duration | any → the same kind | at most one sample per interval after the first |
| `debounce` | duration | any → the same kind | sends a value only after it stayed unchanged for the duration, with the timestamp of its change |
| `edge_counter` | `rising`, `falling` or `both` | boolean → integer | cumulative count of the counted edges, persisted (see "State") |
| `derivative` | `true` | number → float | change per second between two samples, over their timestamps |
| `trim` | `true` | string → string | removes the white space around the string |
| `regex_extract` | `{pattern, group?, as?}` | string → string, integer or float | the capture `group` (default 1; 0 is the whole match) of an RE2 `pattern` (linear time), converted as `as` says: `string` (default), `integer` (decimal) or `float`; no match or a failed conversion is a runtime error |

The catalogue only grows: an existing transform never changes behaviour, a variant takes a new name.

**`map`.** The sample's value, rendered as text, is the key: a boolean as `true` or `false`, an integer
in decimal (`-3`, `42`), a float in its shortest form (`12.5`, `100`, `1e+21`), a string as it is. The
table values and the `default` are booleans, numbers or strings, all of one kind, which is the kind the
step produces; integers and floats unify to float (a number written with a `.` or an exponent is a
float, and then every value is a float), and only integers give an integer. A value with no key in the
table takes the `default`; without a `default` it is a runtime error. The table may be empty only with a
`default`.

```yaml
transforms:
  - map: {table: {idle: 0, running: 1, setup: 2, fault: 3}}      # string -> integer
```

### Birth data type

The `birth` of a device announces each signal with the data type of what its chain produces: a boolean
is `boolean`, a string is `string`, an integer or a float is `number`. An `int16` point with `bit: 0` is
announced `boolean`; a `string` point mapped to integers, or with `regex_extract` and `as: integer`, is
`number`. A point without transforms is announced from its `type`, as before.

### Bad samples and runtime errors

- A sample of quality `bad`, from the driver or from `valid_range`, is not computed: it passes through
  the following steps unchanged. `deadband`, `heartbeat`, `min_interval` and `debounce` take note of it
  (below); `derivative` and `edge_counter` ignore it. A sample of quality `uncertain` is computed.
- A runtime error of a step (a non-finite `scale` or `offset` result, an invalid BCD digit, a
  value missing from a `map` without a `default`, a regex with no match or a failed conversion, an
  `edge_counter` count that cannot be saved) turns the sample into a `bad` sample with the zero value of
  the step's output kind (`0`, `false` or `""`), which passes through the following steps. It is counted
  in `laraplate_edge_transform_errors_total{input}` and `transform_errors` of `/status`, and logged at
  `WARN` with a rate limit, never with the value ([USAGE.md](USAGE.md#logs)). It never stalls the input
  or refuses a record.
- Every sample leaves the chain with the chain's output kind. A `bad` sample of another kind, for example
  a `bad` integer that passed a `scale` uncomputed, leaves with the zero value of the output kind and its
  original value is lost; a good integer leaving a chain that produces floats becomes a float.

### Time-driven and stateful transforms

All the state of a chain lives in memory, per device, signal and step, and starts clean when the agent
or the input restarts; only the `edge_counter` counts persist. Deadlines are computed from the samples'
timestamps and served on the agent's clock, so a device clock far from the agent's shifts them.

A transform that drops samples (`deadband`, `min_interval`, `debounce`) drops their sample context with them (see
"Sample context in the agent" under the `file` driver), so a measurement point, whose samples carry the serial
and the order of a part, should not use one.

- **`deadband`.** The threshold is absolute, or a percentage of the magnitude of the last sent value; with
  a last sent value of 0 any change passes. A change of exactly the threshold passes (the comparison has
  a relative tolerance of 1e-9 for float rounding: 0.2 to 0.3 passes a deadband of 0.1); an unchanged
  value never passes, so `deadband: 0` drops only repeats. A `bad` sample passes, and the next good
  sample passes as a quality change.
- **`heartbeat`.** Every sample passes. When nothing left the step for the duration, it resends the last
  sample that left, with its quality and the agent's clock time as timestamp, and again every duration
  while nothing new comes. A `bad` sample that left is the last value: a bad source is resent bad. The
  wait counts from the later of the last sample's timestamp and the last time the chain's deadlines
  fired, so a sample held back by an earlier step and released late is not resent at once.
- **`min_interval`.** The first sample of a quiet period passes at once and opens a window of the
  interval; samples inside the window are held, only the latest kept; at the window's end the held
  sample leaves with its own timestamp and the next window opens; a window that held nothing closes. A
  `bad` sample passes at once and drops the held one, which is older; a good sample after it, in the
  window still open, waits for the window's end.
- **`debounce`.** Compares values only: a change of quality alone is not a change. A different value
  restarts the wait; a return to the last sent value cancels it; the last sent value is not sent again.
  A `bad` sample passes at once, cancels the waiting value and forgets the last sent one, so the value
  that comes back after it is sent again once it stays for the duration.
- **`derivative`.** The first sample, a sample not later than the previous one, and any decrease produce
  nothing and become the new baseline: a decrease is read as a totaliser reset. It suits monotonic
  totalisers (energy, flow, part counters); on a value that goes up and down only the rising slopes come
  out.
- **`edge_counter`.** The first sample after a start sends the current count as a baseline (0, or the
  saved count) and sets the level; each counted edge then adds one, saves the count and sends it; other
  samples send nothing. The count only grows, and goes back to 0 when it restarts (see "State"), which
  the backend reads as a counter reset: do not set the backend's `rollover_max` on the signal of an
  `edge_counter`, or a baseline of 0 after a reset would read as a rollover, that is a huge count of parts.

When a device's `death` reaches the chains of its points (the driver lost the machine), the steps of
those chains that keep state learn of it before the `death` is sent: `heartbeat` resends nothing until a
new sample leaves the step, so the backend sees the device unreachable instead of fresh values;
`min_interval` sends its held sample before the `death` and closes its window, so the first sample after
it passes at once; `debounce` drops its waiting value, which was not seen unchanged for the duration.
`deadband` and `debounce` also forget their last sent value, so the first value after the `death` is sent
even when it is unchanged (by `debounce` once it stays for the duration) and a later `heartbeat` re-arms:
the backend shows the device offline after a `death`, and a value equal to the one it had before would
not bring it back.

### State

The `edge_counter` counts of an input are saved in `data_dir/inputs/{input id}/transform-state.json`,
written atomically (directory mode `0700`, file `0600`) on every count:

```json
{"version": 1, "counters": {"<device>/<signal>/<position>/<sha256 of the step>": 42}}
```

- A count belongs to its device, signal, position in the chain and exact step (`{edge_counter: rising}`):
  a step whose mode, position, device or signal changes starts at 0, and so does every count of an input
  whose id changes (another directory), while the other points of the input keep their counts. The
  backend reads a lower cumulative value as a counter reset.
- When the input starts, the counts no current chain uses are dropped from the file. A step removed, or
  changed and then changed back, restarts at 0 and never resumes an older count, which the backend would
  read as parts produced.
- The backend keys a count by device and signal, not by input, so the directory of an input id the
  applied document does not have is removed: once a document is applied, after a rolled-back document
  (against the document still applied), and when the agent starts, before any input starts (against
  its first document). An input renamed and then renamed back, or removed and added again, therefore
  counts from 0 instead of resuming the count of its old directory. A rollback that restarts an input
  the failed document does not have (for example a rename rolled back) removes its directory first and starts it
  from 0: the failed attempt may have counted the same device and signal under the new id.
- A file that cannot be read (truncated, corrupt, of another version, with a negative count) is renamed
  `transform-state.json.corrupt-<unix seconds>` and logged at `ERROR` with the input id; the counts start
  from 0 and the input starts normally.
- When the file cannot be written, the sample of that count is sent `bad` (a runtime error) and the count
  stays in memory; the next successful write saves it.

`config test` keeps no state file: its counts start from 0.

## Outputs

| Key | Required | Default | Meaning |
|---|---|---|---|
| `id` | yes | | output id, also its buffer directory `data_dir/outputs/{id}` |
| `type` | yes | | `laraplate-http`, `laraplate-mqtt` (through an MQTT broker, see [MQTT output](#mqtt-output)) or `plugin:<id>` (an output served by a plugin, see [Plugin outputs](#plugin-outputs)) |
| `url` | with `laraplate-http` | | Laraplate base URL: `https`, or `http` only for a loopback host; no user or password. The agent posts to `{url}/api/v1/insert/mes/machine-messages`; a query or fragment is ignored. Refused on any other type. |
| `token` | with `laraplate-http` | | `secret://` reference to the token of the source's service account. Refused on any other type. |
| `config` | with `laraplate-mqtt`; optional with `plugin:<id>` | | an object: the settings of the [MQTT output](#mqtt-output), or the plugin's settings, which the schema does not interpret (see the secret rule below). Refused with `laraplate-http`. |
| `route.include` | no | `["*"]` | patterns matched against `device/signal` (Go `path.Match`: `*`, `?`, `[...]`). `*` alone matches everything; a pattern without `/` means `<pattern>/*`. A device's `birth` and `death` go to every output routing at least one of its signals, and the `birth` lists only those. |
| `batch.max_samples` | no | `1000` | records per batch, 1 to 5000 (the backend default of `mes.machine.max_samples`). Over MQTT the backend does not check it. |
| `batch.max_body` | no | `1024KiB` | bytes per message body, at most `1024KiB` (`mes.machine.max_body_kb`). Over MQTT the backend does not check it, but the broker may have a lower limit. |
| `batch.max_wait` | no | `2s` | how long a batch waits to fill, from the moment its first record entered the buffer |
| `buffer.max_size` | no | `1GiB` | bytes both queues of the output may use on disk, at least `32MiB` (two segments of 16 MiB) |
| `buffer.min_free_percent` | no | `5` | share of the disk kept free, above 0 and at most 50 |
| `buffer.fsync_interval` | no | `200ms` | group sync period of written records |

An installation that raises the backend limits raises the agent's caps in a later change.

### MQTT output

An output with `type: laraplate-mqtt` sends the same `laraplate-machine/1` messages as `laraplate-http`, but
publishes them to an MQTT broker. Laraplate reads them there with its bridge, the command
`php artisan mes:machine-bridge`. Use it where the agent can reach a broker but not Laraplate over HTTPS. The
broker must speak MQTT 5 (Mosquitto 1.6 or later, EMQX and HiveMQ do). `examples/mqtt-output` is a complete
document.

In Laraplate the agent needs a machine source with transport `mqtt` and normalizer `canonical`. On the broker it
needs a user that may write to the topic of that source. Laraplate's `MACHINE_CONNECTIVITY.md`, "Broker setup",
has an example for Mosquitto.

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

**Settings.** They go in `config`, which is required. `url` and `token` are refused (`outputs.0.url: is not
allowed`). `route`, `batch` and `buffer` work as for every output.

| Key of `config` | Default | Meaning |
|---|---|---|
| `broker` | | required: `mqtts://<host>[:<port>]` (port 8883), or `mqtt://<host>[:<port>]` (port 1883) only when the host is this machine (a loopback host such as `127.0.0.1` or `localhost`). No user name, path or query in it. |
| `topic` | | required: the topic of the source in Laraplate, `{prefix}/laraplate-machine/1/{source_code}` (the prefix is `laraplate` unless Laraplate changes it), or the source's own `mqtt_topic`. From 1 to 65535 bytes, without `+`, `#` or a NUL character, and not starting with `$`. |
| `client_id` | `laraplate-edge-<agent_id>-OUT-<output_id>` | the MQTT client id, not empty. It must be unique on the broker (see "Client id" below). |
| `auth` | `anonymous` | `anonymous`, or `{user, password}`, both required, with `password` a `secret://` reference |
| `tls` | the system CA pool | `{ca_file, cert_file, key_file, server_name}`, all optional. `ca_file` is the PEM file of the CA that signed the broker's certificate; `cert_file` and `key_file` are the client certificate and its key, always together; `server_name` is the name to look for in the broker's certificate, by default the host of `broker`. Refused with `mqtt://`. |

An unknown key is refused with its path (`outputs.0.config.<key>: unknown field`), and no message repeats a
value. Give the `tls` files as absolute paths: a relative one is read against the agent's working directory, not
the document's. TLS is 1.2 or later and there is no option to skip the certificate check.

These values are fixed:

| What | Value |
|---|---|
| Delivery | QoS 1, not retained, no expiry, one batch at a time |
| Session | clean start, nothing kept on the broker for the agent |
| Keep alive | 30 seconds, unless the broker asks for another value |
| Time limit to connect, TLS and the broker's answer included | 30 seconds |
| Time limit for a batch, the broker's answer included | 30 seconds |

**Connection.** The output connects as soon as it runs and keeps the connection open between batches. If the
connection drops while there is nothing to send, the next batch opens a new one at once. A broker that cannot be
reached never blocks the apply of a document: the output starts in `backoff`. The same holds for a TLS file that
cannot be read or a password that does not resolve: the output starts in `suspended_auth`. The password and the
TLS files are read again at every connection. A `SIGHUP` makes the output connect again: at once when it is
suspended, at its next attempt when it is in `backoff`, and after the batch it is waiting for when it is idle.
When a new document changes the broker or the topic, the batch not yet confirmed goes to the new one.

**Client id.** A broker keeps one connection per client id, so two clients with the same id disconnect each
other over and over. The default id is unique as long as every agent has its own `agent_id`, and it is never the
default id of an `mqtt` input. Two `mqtt` inputs or `laraplate-mqtt` outputs of one document with the same
broker and the same client id are refused; see "What this build refuses" for what `config validate` can check.
Between two agents nothing can be checked in advance. When the broker says that another client took over the
session, the agent logs an `ERROR` that names the client id.

**What happens to a batch.** The agent confirms a batch only when the broker answers that it took it for
somebody. After any other answer the data stays in the agent's buffer, except for a single record that is too
large. The number in brackets is the MQTT reason code, which `last_error` shows.

When connecting:

| What happens | Effect |
|---|---|
| the broker accepts | the next batch is sealed and sent |
| wrong user name or password (`0x86`), client not authorized (`0x87`), client banned (`0x8A`), another authentication method wanted (`0x8C`) | `suspended_auth` |
| the password does not resolve, or a TLS file cannot be read | `suspended_auth`; the broker is not contacted |
| the broker does not know MQTT 5 (`0x84`, or a refusal with a code below `0x80`), or closes the connection before it answers | `backoff`; `last_error` says that the broker may not support MQTT 5. With a client certificate configured, a connection closed this way can also mean that the broker refused the certificate, and `last_error` says so. |
| the certificate of the broker cannot be verified | `backoff` |
| the broker does not accept QoS 1 | `backoff`, with an error log: without QoS 1 the broker confirms nothing |
| the largest packet the broker accepts leaves less than 4 KiB for a message | `backoff`, with an error log |
| any other refusal, a network error, no answer within 30 seconds | `backoff` |

When sending a batch:

| What the broker answers | Effect |
|---|---|
| taken (`0x00`) | confirmed; the next batch is sealed |
| nobody is subscribed to the topic (`0x10`) | `backoff`: the broker threw the message away, so the agent keeps the data and tries again. The bridge has never connected, its session on the broker has expired, or `topic` is not the topic of the source. |
| not authorized (`0x87`) | `suspended_auth`; the usual cause is the broker's access list (ACL), which does not let this user write to the topic |
| too large (`0x95`), or the batch was sealed before the limit became smaller | split in two; the first half keeps the `source_seq`. One record that is still too large is dropped: a sample with a `rejected_invalid` marker, a device `birth` or `death` with an error log only. |
| quota exceeded (`0x97`) | `backoff` |
| topic not accepted (`0x90`), payload format not accepted (`0x99`), any other code | `backoff`, with an error log: data is never dropped for a misconfiguration |
| no answer within 30 seconds, or the connection is lost | `backoff` |

A broker can also answer by closing the connection with a reason. `0x87` and `0x95` then have the effect in the
table, and every other reason is `backoff`.

- `suspended_auth`: nothing is sent and records keep buffering; retried every 5 minutes, at once on `SIGHUP`.
- `backoff`: from 1 second to 5 minutes with jitter. The same batch is sent again, identical. If the broker had
  already taken it and only its answer was lost, Laraplate recognises the `message_id` and stores it once.
- The state goes back to `sending` when the next batch is confirmed.

**The size limit of the broker.** A broker may announce the largest packet it accepts when the agent connects.
The agent then makes its batches fit: the limit is the smaller of `batch.max_body` and the announced size less 10
bytes and the length of the topic in bytes. A `WARN` gives the limit at each connection where it is below
`batch.max_body`. A sample that alone is larger than the limit is dropped with a `rejected_invalid` marker.

A device `birth` or `death` that alone is larger than the limit is dropped too, but no loss marker can report it:
markers count samples only. The agent leaves an `ERROR` in its log, with the kind, the device, the size and the
limit, and names the device in `last_error`. Laraplate is not told. A `birth` lists every signal of its device and
cannot be split, so the broker's limit must be larger than the largest `birth`: count about 70 bytes per signal,
more when the names are long. A device with 70 signals needs more than 5 KB.

With a low limit on a small gateway, lower `batch.max_samples` too: it saves CPU while a backlog drains.

**Limits to know before you use it.**

- **After the broker's confirmation the data is in the broker's hands.** While the bridge is down the broker
  keeps the messages for it, up to its own limits, then drops them and tells nobody. Mosquitto's
  `max_queued_messages` is 1000 per client by default. At one batch every 2 seconds that is about 33 minutes,
  and all the agents behind the same bridge share it: with ten such agents, about 3 minutes. Size
  `max_queued_messages`, `max_queued_bytes` and `persistent_client_expiration` on the broker for the longest
  stop of the bridge you want to survive.
- **The topic is the identity.** Laraplate knows the source by the topic alone. Only the broker's access list
  stops one agent from writing as another. Give each agent its own user, with write access to its own topic only.
- **The agent does not learn what Laraplate thinks of a message.** A message the bridge refuses becomes a
  `message_failed` incident in Laraplate. The agent sees nothing and leaves no loss marker.
- **One source per output.** Each output numbers its batches on its own. An agent with an HTTP and an MQTT output
  needs two sources in Laraplate, and the same signals sent through both are stored twice.
- **A broker that has a size limit, does not announce it and only closes the connection** keeps the output in
  `backoff`. Lower `batch.max_body` below that limit: the batch already waiting is then split too.
- **A broker that answers "too large" (`0x95`) without announcing its limit** makes every larger batch split, and
  a single record still refused is dropped, a device `birth` with an error log only. Mosquitto 2.0 does this
  with `message_size_limit`: set `batch.max_body` below that limit. Better, use Mosquitto's `max_packet_size`
  instead: the broker announces it, so the agent fits its batches to it. It applies to every client of the broker.
- **A limit lowered while a batch is waiting.** When the loss markers of that batch alone are larger than the
  new limit, splitting cannot make it fit, and its first record is dropped (a sample with a marker). The next
  batches fit the new limit.
- **A broker may answer "taken" even when nobody is subscribed.** MQTT allows it. The agent then cannot know that
  the data was thrown away.
- **No clock check.** MQTT carries no server time, so `/status` has no `clock_offset_seconds` for this output, and
  the metric is absent. Over MQTT Laraplate reports a clock that is ahead but never one that is behind: keep NTP
  running on the gateway.

## Secret fields

Secrets are only `secret://env/NAME`, `secret://file/PATH` or `secret://keystore/NAME` references (how
they resolve: [USAGE.md](USAGE.md#secret-references)); a plain value is refused. The secret fields are:

- `outputs[].token`;
- inside an input's `connection`, a processor's `config` and an output's `config`, at any depth,
  every key equal to or ending with `password`, `token`, `secret` or `api_key`, in any letter case
  (`password`, `db_password`, `Token`, `API_KEY`).

Other spellings such as `apikey`, `api-key` or `apiKey` are not recognised as secret keys: do not use
them for a credential.

## Plugins

`plugins` lists the external processes, built on `laraedge-sdk`, that provide input drivers
(`driver: plugin:<id>`), processors (`processors[].plugin`) and outputs (`type: plugin:<id>`). One plugin
may offer several of these kinds. Keys of an entry:

| Key | Required | Meaning |
|---|---|---|
| `id` | yes | the id used as `plugin:<id>` and in `processors[].plugin` |
| `path` | yes | the plugin binary. Where it resolves and what may contain it depends on the provider and on `plugins_dir` of the bootstrap, see "Where plugins may live" below. |
| `sha256` | yes | lowercase hex SHA-256 of the binary |
| `manifest_sha256` | yes | lowercase hex SHA-256 of the `plugin.json` file next to the binary |
| `max_memory` | no | a size; above it the agent restarts the plugin. No limit when missing. The memory is checked every 10 seconds: the resident set size on Linux, the working set on Windows. |

#### Where plugins may live

`plugins_dir` in the bootstrap (see USAGE.md) is the local trust anchor: an absolute directory, no default,
that the backend cannot change. The rules for `path`:

- `laraplate` provider, `plugins_dir` unset: plugins are disabled and every entry is refused with
  `plugins.<i>.path: plugins are disabled: set plugins_dir in the bootstrap`.
- `laraplate` provider, `plugins_dir` set: a relative `path` resolves against `plugins_dir`; an absolute
  one must lie inside it.
- `file` provider: a relative `path` resolves against the directory of the configuration file. When
  `plugins_dir` is set the binary must lie inside it; when it is unset there is no constraint.

Inside means after resolving symlinks in both the directory and the binary, so `..` and a link pointing
out are refused with `plugins.<i>.path: must be inside plugins_dir`. The manifest sits next to the binary,
so it is covered. A missing binary is still reported as missing. `config validate --plugins-dir <path>`
applies the same check offline, with the `file` provider rules.

`laraplate-edge plugin hash <dir>` prints `sha256:` and `manifest_sha256:` for the plugin in `<dir>`:
the binary named in `<dir>/plugin.json` (with `.exe` on Windows) and the manifest file. Copy the two
values into the entry; run it again after every rebuild of the plugin.

The manifest is the file `plugin.json` in the same directory as the binary at `path`. It names the
plugin and says which kinds it provides: for an input the address syntax, the read modes, the types and
whether it can `browse`; for a processor and an output the schema of their `config`. The agent hashes the binary and the manifest at every start of the plugin and refuses to run
a plugin whose files do not match the entry. The binary at `path` need not carry the manifest's name,
but `plugin hash` looks for the binary by that name.

```yaml
plugins:
  - id: simulated-counter
    path: plugins/simulated-counter
    sha256: <sha256 printed by plugin hash>
    manifest_sha256: <manifest_sha256 printed by plugin hash>
    max_memory: 64MiB
```

### Plugin inputs

An input uses a plugin with `driver: plugin:<id>`, where `<id>` is an entry of `plugins`. Every input
key (`devices`, `points`, `death_tolerance`, `transforms`, ...) is the same as for the other drivers.
Which values are valid is the plugin's: `connection` and each point's `address`, `type` and `read` are
checked against the schemas, types and read modes its `plugin.json` declares, and the plugin checks the
section again when it is configured. A plugin that no input, processor or output uses is not started.

`config validate` checks the plugin entries (files present, both hashes, manifest) and the inputs
against the manifest, without starting the plugin. A problem is reported with its path, for instance
`plugins.0.sha256: does not match the plugin binary` or `inputs.0.devices.0.points.0.address: ...`.

A `secret://` value inside `connection` is not resolved by `config validate`: a manifest problem on a
key that is a secret key (see "Secret fields") is dropped offline. The agent resolves the secrets when
it configures the plugin at start, passes them in the configuration of that input only (never in the
plugin's environment) and the plugin validates the resolved values then; a refused value shows as a
config error at start, naming its path and never its value. A reference is resolved only under a secret key
(see "Secret fields"); anywhere else the plugin receives the `secret://` text as it is and refuses it at
start, which offline validation does not report.

### Processors

A processor observes the samples and device events of some devices of the inputs and derives signals on
devices of its own, through a plugin that offers the processor kind (the SDK's example is `line-state`,
which derives the state of a line from the state of its machines). It never changes, drops or delays
machine data: it receives copies, and the machine data reaches the outputs whether the processor runs
or not.

| Key | Required | Default | Meaning |
|---|---|---|---|
| `id` | yes | | processor id |
| `plugin` | yes | | the id of a `plugins` entry whose manifest offers the processor kind |
| `observe` | yes | | at least one device name; each must be a device of an input |
| `devices` | yes | | the derived devices, at least one |
| `death_tolerance` | no | `30s` | how long the processor may be down before its derived devices are reported dead |
| `config` | no | `{}` | the plugin's settings, checked against the `config` schema of its manifest (see the secret rule above) |

A **derived device** has `device` (its name, as for a device of an input) and `signals` (at least one).
Its name is neither the name of a device of an input nor that of another processor's derived device.
A **derived signal** has:

| Key | Required | Default | Meaning |
|---|---|---|---|
| `signal` | yes | | signal name, unique on its derived device |
| `type` | yes | | `int`, `float`, `bool` or `string`; the `birth` announces it as `number`, `number`, `boolean` or `string` |
| `priority` | no | `critical` | buffer class: `critical` or `bulk` |
| `unit` | no | | engineering unit, at most 16 characters |

```yaml
processors:
  - id: line
    plugin: line-state
    observe: [press-1, press-2]
    devices:
      - device: line-1
        signals:
          - {signal: state, type: int, priority: critical}
    death_tolerance: 10s
```

What the agent does with it:

- **Copies.** After an input's transforms, a copy of every sample and device event of an observed device
  goes to the processor through a queue of 1,000 records, the `birth` an input sends when it starts
  included. A processor that starts after its inputs (a new or changed processor, a rollback) is sent
  the current `birth` of each device it observes that is not dead. The input never waits for it: when
  the queue is full the copy is dropped and counted (`dropped` in `/status`).
- **State at every opening.** Each time the processor's stream to the plugin opens (the first start, the
  end of an outage, a restart of the plugin), the plugin first receives the current state of the observed
  devices: for each device, in name order, its last event, then, unless that event is a `death`, the
  last sample of each of its signals, in signal order. The live copies follow. The copies queued during
  an outage are not replayed, since the state supersedes them: a processor that needs every change
  cannot rely on the copies. Around the opening a record can arrive twice, once in the state and once
  as a live copy, and that live copy can be older than the state: a record kept in the state just before
  it was taken can still be queued afterwards and is then sent again after the state, after a newer
  value of the same signal. A plugin must not take the last record it received as the current value
  without comparing timestamps. The state keeps at most 10,000 signals per processor; the samples of further signals
  are not kept, and a `WARN` "processor state is full" names the processor and the limit, once. A
  plugin should keep its own state per stream and recompute it from the state it receives, as
  `line-state` does.
- **Derived samples.** A sample the plugin sends for a declared derived device and signal, with a value
  of the declared `type`, is routed to the outputs like a machine sample: it keeps the plugin's `ts` and
  quality and takes the declared `priority`. Anything else is refused, never routed, and counted
  (`refused` in `/status`), checked in this order: an invalid sample (a missing or malformed `ts`, an
  unspecified quality or priority, no value, a float that is not finite or a string that is not valid
  UTF-8, an empty device or signal), then a device it did not declare or an undeclared signal of a
  declared device, then a declared signal with a value of another kind.
- **Births and deaths.** The agent, not the plugin, sends the `birth` of the derived devices, within a
  second of the processor's stream to the plugin opening. A derived device is alive while that stream
  is up, whether or not it sends samples. When the stream goes down (the plugin died, restarts, or
  refused its configuration after a restart), each derived signal is sent `bad` once per outage, with
  the zero value of its type, and the derived devices are reported dead once the stream has been down
  for `death_tolerance`. A derived device is born again only after it died: when the stream is back
  after a death, it is born again within a second. After an outage shorter than `death_tolerance` the
  derived devices stay alive and are not born again; their signals keep the `bad` value until the
  plugin sends a new sample for them, which a plugin deriving from the state it receives at the
  opening does at once. The processor is `up` once the plugin processes: from the first liveness tick
  of the open stream, a second after it opens, or its first derived sample. A stream the plugin
  refuses (an instance still busy with its previous stream, for instance) is not `up`.

`config validate` checks `observe`, the derived names and the `config` against the plugin's manifest
offline, reporting each problem with its path, for instance `processors.0.observe.1: is not a device of
any input` or `processors.0.devices.0.device: is the name of a device of an input`.

### Plugin outputs

An output with `type: plugin:<id>` delivers its batches through a plugin that offers the output kind
(the SDK's example is `jsonl`, which appends each batch to a file). Every key of an output applies as
for `laraplate-http` (`route`, `batch`, `buffer`) except `url` and `token`, which it does not use: they
are refused (`outputs.0.url: is not allowed`). The plugin's own settings go in `config`, checked against the `config` schema of its manifest. A plugin output has its own disk
buffer, its own `source_seq` and the same delivery loop as `laraplate-http` (see "Buffer"): the plugin
never buffers.

| The plugin answers | Effect |
|---|---|
| `ACCEPTED`, `DUPLICATE` | confirmed; the next batch is sealed |
| `RETRY_AFTER` | `backoff` from 1 second to 5 minutes with jitter, at least the wait the plugin asked for (capped at 5 minutes) |
| `SPLIT` | split in two; the first half keeps the refused `source_seq`. One record is dropped: a sample with a `rejected_invalid` marker, a device `birth` or `death` with an error log only. |
| `REJECT_INVALID` | dropped with a `rejected_invalid` loss marker; the plugin's reason is logged |
| `SUSPEND_AUTH` | `suspended_auth`: records keep buffering; retried every 5 minutes, at once on `SIGHUP` |
| no answer within 30 seconds, plugin down or restarting | `backoff` as for `RETRY_AFTER`; the batch stays in the buffer and is resent identical, under the same `message_id`, once the plugin is back |

A batch resent after a plugin crash may already have been stored by the plugin: the plugin is expected
to answer `DUPLICATE` for a `message_id` it already holds, which confirms it. The secrets of `config`
are resolved at every configuration of the instance (at apply, after a plugin restart, at `SIGHUP`);
one that cannot be resolved at run time suspends the output (`suspended_auth`) until a `SIGHUP`
resolves it.

```yaml
outputs:
  - id: file
    type: plugin:jsonl
    config:
      path: /var/lib/laraplate-edge/machine.jsonl
    batch: {max_samples: 100, max_wait: 1s}
```

A relative path in a plugin's `config` means whatever the plugin makes of it: plugins run in the
directory of their binary.

#### Where plugin sockets live

On Unix the agent talks to each plugin over a socket in `run_dir/plugins/<id>/`. `run_dir` is an
optional key of the bootstrap (see USAGE.md): an absolute directory for the runtime files, default
`data_dir/run`, made absolute when `data_dir` is relative; a relative `run_dir` is refused. When the
default does not fit the Unix socket limit, the agent uses `<temp>/laraplate-edge-<hash>` instead,
private to its user, and logs it; `<temp>` is the system temporary directory, or `/tmp` when the path
does not fit there either (macOS gives each user a deep temporary directory). When neither fits, the
plugin does not start and its `last_error` asks for a `run_dir` (see "Known limits of this build").
Under systemd, `run_dir: /run/laraplate-edge` with `RuntimeDirectory=laraplate-edge` keeps the sockets
out of `data_dir`. On Windows plugins use named pipes and `run_dir` holds nothing.

### Starting, restarting and applying

- A plugin restarts, with all its inputs, processors and outputs, only when its `plugins` entry changes
  or when the hash of its binary on disk differs from the running one. A change in the section of an
  input, a processor or an output reconfigures only that instance and leaves the plugin process and its
  other components running; a restarted plugin output keeps its buffer.
- A plugin the new document no longer uses is stopped; one it newly uses is started.
- A new document whose plugin files do not match their hashes, or whose manifest does not accept the
  inputs, processors or outputs, is `rejected` before anything changes: the previous document keeps
  running.
- At apply the agent configures every new or changed processor and plugin output on its running plugin.
  A plugin that refuses the section, or a secret of `config` that cannot be resolved, rolls the
  document back (`rolled_back`, naming the path, never the value). A plugin that is down at that moment
  does not: the agent logs it and configures the instance when the plugin is up.
- A plugin that dies, fails three health checks in a row or exceeds `max_memory` restarts on its own,
  with a backoff from 1 second to 1 minute (see [USAGE.md](USAGE.md#running-plugins)). After a restart
  the agent configures every input, processor and output again. If the plugin then refuses an input's
  or a processor's section, that component stays down (its devices die after the `death_tolerance`);
  if it refuses an output's section, the output stays in `backoff` and logs the paths. The document is
  not rolled back.

## Applying a document

A document is applied by difference: each input, processor and output is compared with the running one
by its content. Unchanged components keep running untouched (an unchanged output keeps its buffer and its
`source_seq`, an unchanged input the state of its transform chains); changed ones restart (a restarted
input starts its transforms clean, except the `edge_counter` counts, see "Transforms"); removed ones
stop (an output's directory is kept); added ones start. While a changed output restarts, the records
routed to it wait in memory (at most 10,000; beyond that they become a `buffer_full` loss marker).

Outcomes, as reported to Laraplate:

- `rejected`: the document is invalid, older than the applied one, has a transform chain that does not
  type-check, or asks for something this build does not provide. Nothing changed.
- `rolled_back`: a component did not start (an input has 30 seconds). What the apply started is stopped
  and what it stopped is started again. A plugin that does not start counts as a component that did not start.
- `applied`: the document runs and is kept as `data_dir/config/last-valid.json`, from which the agent
  starts next time.

## What this build refuses

`config validate` and every apply refuse these parts, valid in the schema, with
`<path>: not available in this build`:

| Part | Comes with |
|---|---|
| drivers other than `simulated`, `modbus`, `opcua`, `mqtt`, `file`, `serial` and `plugin:<id>` | none planned: the catalogue of built-in drivers is complete |
| `derived` signals and their `transforms` | the CEL expressions plan (design section 7.3) |
| `secret://keystore/...` references, `outputs[].config` and `processors[].config` included | a later plan with the OS keystore |

Besides, `config validate` and every apply refuse these MQTT connections, each with its own message:

- two `mqtt` inputs with the same broker (scheme, host and port after the default port is filled in) and the
  same effective client id (`config validate` compares the explicit ids only, the apply the default ones too,
  with the agent id): `inputs.<j>.connection.client_id: input "<b>" has the same broker and client id as
  input "<a>" (inputs.<i>); every mqtt input needs its own client id on a broker` (see "Client id uniqueness"). The same check covers the
  `laraplate-mqtt` outputs, against the inputs and against each other: `outputs.<j>.config.client_id: output
  "<b>" has the same broker and client id as input "<a>" (inputs.<i>); every mqtt input and output needs its own
  client id on a broker`;
- a JSON `null` for `persistent_session` or for a string field such as the `tls` paths:
  `connection.persistent_session: must be true or false`, `connection.tls.ca_file: must be a string`;
- a broker URL with a colon and no port, `mqtt://b:`: `connection.broker: empty port`.

For a `laraplate-mqtt` output the last two name the path in the output, such as `outputs.0.config.broker: empty
port`.

## Buffer

Every output has its own disk buffer under `data_dir/outputs/{id}`: two append-only queues, `critical`
and `bulk`, in segments of 16 MiB, each record with its length and a CRC32C checksum. A record is
written at once and synced in groups every `fsync_interval`: a killed process loses nothing it wrote, a
power loss at most what was written during the last interval. After a crash an incomplete last record is
cut and sending resumes from the confirmed position. A fully confirmed segment is deleted.

**Priorities.** `critical` is for states, counts, alarms and the device `birth` and `death`; `bulk` for
process values. A signal belongs to one class, so its samples keep their order. Each batch carries the
`critical` records first.

**Sending.** The output seals a batch (one `laraplate-machine/1` envelope with a UUIDv7 `message_id` and the
next `source_seq`), writes it to `inflight`, and sends it until the backend settles it. After a temporary error
or a restart the identical batch is sent again, so the backend recognises it (over HTTP it answers
`200 duplicate`) instead of storing it twice. A single record whose envelope alone exceeds `batch.max_body` can never
be sent: a sample is dropped with a `rejected_invalid` marker, a device `birth` or `death` with an error log
only.

These are the answers of `laraplate-http`. Those of a broker are under [MQTT output](#mqtt-output), those of a
plugin under [Plugin outputs](#plugin-outputs).

| Answer | Effect |
|---|---|
| `202`, `200` duplicate (any `2xx`) | confirmed; the next batch is sealed |
| `401`, `403` | `suspended_auth`: nothing is sent, records keep buffering; retried every 5 minutes, at once on `SIGHUP` |
| `413` | split in two; the first half keeps the refused `source_seq`. One record that is still too large is dropped: a sample with a `rejected_invalid` marker, a device `birth` or `death` with an error log only. |
| `422` | dropped with a `rejected_invalid` marker |
| `429`, `5xx`, network error | `backoff` from 1 second to 5 minutes with jitter, at least `Retry-After` (capped at 5 minutes) |
| `3xx`, other `4xx` | `backoff` as above, with an error log: data is never dropped for a misconfiguration |

**Full buffer.** The limits are `buffer.max_size` and the free disk share `buffer.min_free_percent`
(checked at most once a second).

1. Over `max_size`, the oldest `bulk` segments are dropped first; `critical` loses its oldest segments
   only when it fills the buffer by itself.
2. Under the free disk floor, the order is: older `bulk` segments, then the `bulk` segment being written
   (once), then older `critical` segments. When only the two segments being written are left, incoming
   records are dropped instead, so at most 2 x 16 MiB stay on disk while other files fill it.
3. A record that cannot be written even after an eviction, or that is larger than a segment or than
   `max_size`, is dropped.

The records of the batch in flight are never counted as lost: the batch carries its own copy.

**Loss markers.** Every dropped sample leaves a loss marker `{priority, from_ts, to_ts, samples, reason}`,
with `reason` `buffer_full` or `rejected_invalid`, kept in the output's `losses` file. Markers and
`laraplate_edge_dropped_samples_total` count samples only: a device `birth` or `death` is not a sample, so
a drop of events alone leaves no marker (the protocol wants `samples` of at least 1). A `death` lost in a full
buffer is logged at `WARN` with its device; a `birth` or `death` dropped by the output, because it is too large or
its batch was refused, is logged at `ERROR` with its kind and device. Markers travel in the
next batch that has records, in its `losses`, and are gone once that batch is confirmed; the backend
records each one as a `data_dropped` incident, so a gap is always visible. A `413` split keeps them in
the first half. A crash between sealing a batch and acknowledging its markers may report them twice:
the agent over-reports, never under-reports. Repeated drops (under the disk floor, or while the `losses`
file cannot be written) coalesce into the newest pending marker of the same priority: its sample count
is exact, but its `ts` range can span records that are still in the buffer.

## Known limits of this build

- The `opcua` driver is tested against the Go library's own server only, and a panic of the library in one of its goroutines stops the agent: see "Declared limits" under the `opcua` driver.
- A real serial port is not exercised by the automated tests: the `modbus` `rtu` transport is covered
  through a fake client, and the RTU framing through `rtuovertcp` against a test server; the `serial` driver is
  covered on a fake port and, on Linux, a pseudo-terminal. Try a new serial line with `probe` before relying on it.
- On `modbus` `rtu` and `rtuovertcp`, an answer that arrives after `timeout` stays on the line and is read
  by the next request; when that request goes to the same unit with the same function and length, the
  late values are taken as its answer and nothing detects it. Keep `timeout` above the slowest unit's
  answer time for its largest block (about 290 ms for 125 registers at 9600 baud, plus the device's
  turnaround; "Choosing `timeout`" under the `modbus` driver).
- No custom CA bundle for HTTPS: it trusts the system roots only, so a network that inspects TLS cannot be
  used yet. The MQTT connections take their own `tls.ca_file`.
- The `laraplate-mqtt` output has limits of its own: see "Limits to know before you use it" under
  [MQTT output](#mqtt-output).
- A component left `failed` by a rollback is not retried until a new document is applied.
- The records held in memory for a `failed` output are discarded at shutdown, with a warning giving
  their count and `ts` range per priority.
- The records held in memory while a changed output reopens (at most 10,000) are lost without a loss
  marker if the agent crashes before the reopened buffer takes them, for instance during a slow reopen
  of a large buffer.
- YAML flow style at the top level of a document is read as JSON and refused; use block style.
- Transform deadlines (`heartbeat`, `min_interval`, `debounce`) come from sample timestamps and are
  served on the agent's clock: a device clock far from the agent's shifts them, and a backward step of
  the agent's clock delays a `heartbeat` by the size of the step.
- `valid_range` compares integers as floats, exactly up to 2^53 in magnitude.
- After a corrupt record is found while the agent runs, the buffer counts its records again. A segment
  file it cannot open at that moment (an I/O error, too many open files) keeps its records, which are
  still sent, but they are left out of the `records` count of `/status` and of the metrics until the
  next count or restart; with the count at 0 the output seals the next batch only on the next incoming
  record. The `ERROR` "cannot open a segment to count its records" names the queue and the segment.
- Every counted edge of an `edge_counter` writes and syncs the input's state file while the input's
  transform processor holds its lock: the other signals of that input wait for the write, tens of
  milliseconds on an SD card. A fast pulse train on a slow disk delays the input's samples accordingly.
- The state of the time-driven transforms (a held `min_interval` or `debounce` sample, the `heartbeat`
  timer) is lost when the input restarts; only the `edge_counter` counts are kept.
- A `death` from one input marks the device dead for every input that reads it.
- Connection and `config` keys spelled `apikey`, `api-key` or `apiKey` are not treated as secrets.
- A processor or plugin output removed from the document, or renamed, keeps its state inside the
  running plugin until the plugin restarts: the agent stops using the instance but does not ask the
  plugin to release it.
- A processor's `refused` and `dropped` counts start from 0 again when the processor restarts (a changed
  section, a restart of its plugin by a new document, a rollback); a plugin crash alone does not reset
  them. Prometheus `rate()` and `increase()` treat the drop as a counter reset.
- On Unix the path of a plugin's socket, a file under `run_dir/plugins/<id>/` (the bootstrap's
  `run_dir`, default `data_dir/run` made absolute), must fit the platform's limit (107 bytes on Linux, 103
  on macOS and the BSDs). When the default under a deep `data_dir` does not fit, the agent uses
  `<temp>/laraplate-edge-<hash>/plugins/<id>/` instead, `<temp>` the system temporary directory (`TMPDIR`,
  else `/tmp`) or, when the path does not fit there (the per-user `TMPDIR` of macOS), `/tmp`, and `<hash>`
  the first 12 hex characters of the SHA-256 of the absolute `data_dir`. That directory is created with
  mode `0700`, must stay private to the agent's user (a directory, not a symbolic link, mode `0700`, owned
  by that user), or the plugin does not start, and the agent logs it at `info`. When the path fits under
  neither, the plugin does not start and `last_error` names the path and asks for a `run_dir`. An
  explicit `run_dir` is never replaced: one too deep makes every plugin fail to start with `socket path
  too long`.
- A corrupt record of the buffer, found when it opens (inside an older segment) or while it runs
  (anywhere), drops the rest of that segment with an error log and
  `laraplate_edge_corrupt_records_total`, without a loss marker (the protocol has no reason for it).
  Sending goes on from the next segment. See the troubleshooting table in [USAGE.md](USAGE.md).
- A loss marker the backend refuses, or pending markers larger than the backend's body limit, travel
  again with every next batch (a refused batch hands its markers back), so every later batch is refused
  and its records dropped as `rejected_invalid`, after a `413` has split it down to one record. It
  needs a misconfigured backend (a stricter marker validation, a body limit below the agent's
  `batch.max_body`): fix the backend, or lower `batch.max_body`.
- A wrong `url` that answers `3xx` or `4xx` is retried with backoff forever rather than stopping.
- The status endpoint is plain HTTP; its token is resolved once at start; `--log-level debug` logs
  sample values and does not expire; the watchdog ping is timer-driven and does not detect a stuck
  supervisor or component. See [USAGE.md](USAGE.md).
- `laraplate_edge_buffer_oldest_unconfirmed_seconds` is the agent clock minus the record's device
  `ts`, so a device clock that drifts skews it.
- Bootstrap changes other than credentials apply at the next restart. A `secret://env/` value is fixed
  when the process starts: rotating it needs a restart, while a `secret://file/` token rotates with a
  `SIGHUP`.
