# Using laraplate-edge

This guide is for whoever builds, installs and runs the agent. The configuration document (inputs,
outputs, buffer) is described in [CONFIGURATION.md](CONFIGURATION.md). The design is in the stack:
`docs/superpowers/specs/2026-10-12-laraplate-edge-agent-design.md`.

What this build provides: the `simulated`, `modbus`, `opcua`, `mqtt`, `file` and `serial` input drivers, the level-1 transforms of points, the
`laraplate-http` and `laraplate-mqtt` outputs, plugins (input drivers, processors and outputs served by external processes), the disk
buffer with loss markers, the `file` and `laraplate` configuration providers, the `probe`, `config test`, `browse`,
`opcua trust` and `plugin hash` commands, the status endpoint, JSON logs and the systemd watchdog. Derived
signals (CEL), the OS keystore and packages come with later plans (see "What this build refuses" in CONFIGURATION.md).

## Build

Go 1.27 or newer, no CGO, one static binary:

```bash
go build -o laraplate-edge ./cmd/laraplate-edge
./laraplate-edge version
```

Set the reported version at link time:

```bash
go build -ldflags "-X github.com/getlaraplate/laraedge/internal/version.version=1.2.3" \
  -o laraplate-edge ./cmd/laraplate-edge
```

Without it the version is `dev`. The version is sent to Laraplate in every configuration report and in
the `User-Agent` header.

## Commands

| Command | What it does | Exit code |
|---|---|---|
| `run --bootstrap <path> [--log-level debug\|info\|warn\|error]` | runs the agent until SIGTERM or SIGINT; logs at `info` by default | 0 after a clean stop, 1 when it cannot start, 2 on a usage error |
| `config validate <file> [--plugins-dir <path>]` | checks a configuration document with both validation layers (schema and rules, then what this build provides and the type check of every transform chain), and builds every input through its driver without connecting; with `--plugins-dir` (absolute) every plugin binary must also lie inside that directory, as `plugins_dir` does for the agent; relative paths in a `connection` resolve against the file's directory, as with the `file` provider; applies nothing | 0 and `<file>: valid` on stdout, or 1 and one `<file>: <path>: <problem>` line per problem on stderr |
| `config test <file> --input <samples.jsonl>` | replays recorded samples through the transform chains of a document and writes the resulting samples to stdout; applies nothing (see "Trying transforms") | 0; 1 when the document is invalid, the sample file is unreadable or has a bad line; 2 on a usage error |
| `probe <input> (--config <file> \| --bootstrap <path>) [--record <file>]` | reads every point of one input once and prints the raw samples, before transforms; never starts an output; an input served by a plugin is probed by starting its plugin for the duration of the probe (see "Trying transforms" and "Running plugins") | 0; 1 when the document is invalid, the input is unknown or the read fails; 2 on a usage error |
| `browse <input> (--config <file> \| --bootstrap <path>) [--node <nodeid>] [--depth <n>] [--filter <topic filter>] [--duration <d>] [--limit <n>]` | lists the nodes of an OPC UA server, or of a plugin input whose manifest declares `browse`, to find the addresses of points (see "OPC UA servers" and "Running plugins"); for an `mqtt` input, lists the topics a broker publishes in a time window, with the `topic\|path` addresses of JSON leaves (`--filter` and `--duration`; see "MQTT brokers"); for a `file` input, lists the newest files of the watched directory with their state and the addresses of the newest readable one (`--limit`; see "Report files"); for a `serial` input, lists the serial ports of the machine and marks the one the input names (no flag; see "Serial ports") | 0; 1 when the document is invalid, the input is unknown or none of `opcua`, `mqtt`, `file`, `serial` and a plugin that supports browse, or the source cannot be browsed; 2 on a usage error |
| `opcua trust <input> (--config <file> \| --bootstrap <path>) [--thumbprint <hex>]` | shows the certificate an OPC UA server presents and trusts it (see "OPC UA servers") | 0 when trusted or already trusted; 1 when refused, mismatched or on any other failure; 2 on a usage error |
| `opcua trust --list --bootstrap <path>` | lists the trusted server certificates | 0; 1 when the bootstrap cannot be read, or no certificate could be listed because a file is unreadable; 2 on a usage error |
| `status [--listen addr]` | prints the `/status` answer of a running agent, indented; `--listen` defaults to `127.0.0.1:9180`; the bearer token, when the endpoint has one, is read from `LARAPLATE_EDGE_STATUS_TOKEN` | 0, or 1 when the agent does not answer |
| `plugin hash <dir>` | prints `sha256:` and `manifest_sha256:` of the plugin in `<dir>`: the binary named in `<dir>/plugin.json` (with `.exe` on Windows) and the `plugin.json` file, to pin in the document (see "Running plugins") | 0; 1 when the files cannot be read; 2 on a usage error |
| `version` | prints the version | 0 |

`run` writes its logs to stdout. Usage errors and the error that stops `run` go to stderr. Error
messages name the key or the path of a problem and never repeat a value, so a secret written in the
wrong place does not reach a terminal or a log.

## Quick start with the simulated machine

`examples/simulated` runs two simulated presses against a Laraplate on `http://127.0.0.1:8000`:

```bash
cd examples/simulated
export LARAPLATE_EDGE_TOKEN=...        # the token of the source's service account
../../laraplate-edge run --bootstrap bootstrap.yaml
```

The buffer and the applied configuration go under `examples/simulated/data`. In another terminal:

```bash
./laraplate-edge status
```

To run against a real local Laraplate, see "Running against a local Laraplate" below. `examples/simulated-counter` is the same with a plugin as the machine (see "Running plugins").

## The bootstrap file

The small local file the agent reads before anything else: `/etc/laraplate-edge/bootstrap.yaml` on
Linux, `%ProgramData%\laraplate-edge\bootstrap.yaml` on Windows by convention (the path is always given
with `--bootstrap`). One YAML document; an unknown key is an error.

```yaml
agent_id: plant-a-edge-01
config:
  provider: laraplate                 # or: file
  file: /etc/laraplate-edge/config.yaml
  laraplate:
    url: https://erp.example.com
    token: secret://file/etc/laraplate-edge/token
    poll_seconds: 60
data_dir: /var/lib/laraplate-edge
status_listen: 127.0.0.1:9180
status_token: secret://env/LARAPLATE_EDGE_STATUS_TOKEN
plugins_dir: /opt/laraplate-edge/plugins   # optional
run_dir: /run/laraplate-edge                # optional
```

| Key | Required | Default | Meaning |
|---|---|---|---|
| `agent_id` | yes | | Name of this agent in logs and `/status`. Laraplate identifies the agent by its token, not by this name. |
| `config.provider` | yes | | `file` (a local document) or `laraplate` (polled from the backend). |
| `config.file` | with `file` | | Path of the configuration document, YAML or JSON. Relative paths are relative to the agent's working directory. |
| `config.laraplate.url` | with `laraplate` | | Laraplate base URL: `https`, or `http` only for a loopback host (`127.0.0.1`, `::1`, `localhost`); no user or password in it. |
| `config.laraplate.token` | with `laraplate` | | `secret://` reference to the token of the source's service account. A plain value is refused. |
| `config.laraplate.poll_seconds` | no | `60` | Configuration polling interval, at least `5`. |
| `data_dir` | no | `/var/lib/laraplate-edge`, on Windows `%ProgramData%\laraplate-edge` | Buffers, applied configuration, provider state. Created with mode `0700` when missing. Relative paths are relative to the working directory. |
| `status_listen` | no | `127.0.0.1:9180` | `host:port` of the status endpoint; port `0` picks a free port (logged at start). |
| `status_token` | no | | `secret://` reference to the read-only bearer token of the status endpoint. Required when `status_listen` is not a loopback address. |
| `run_dir` | no | `data_dir/run` (made absolute on Unix when `data_dir` is relative) | Absolute directory of the runtime files: the plugin sockets, in `run_dir/plugins/<id>/`. A relative path is refused. On Unix a socket path must fit 107 bytes on Linux (103 on macOS and the BSDs): when the default under `data_dir` does not fit, the agent uses `<temp>/laraplate-edge-<hash>` instead, a directory private to its user, with `<temp>` the system temporary directory or `/tmp` when that one is too deep too, and logs it at `info`; when neither fits the plugin does not start. An explicit `run_dir` is never replaced. Under systemd, `RuntimeDirectory=` provides one (below). See CONFIGURATION.md, "Plugins". |
| `plugins_dir` | no | none | Absolute directory every plugin binary (and so its `plugin.json`) must lie inside, symlinks resolved. It is the agent's own say on what may run: a backend cannot make the agent start a binary outside it. With the `laraplate` provider, plugins are disabled while it is unset. With the `file` provider it is optional. Needs not exist when the bootstrap loads. A relative path is refused. See CONFIGURATION.md, "Plugins". |

### Secret references

Secrets never appear as values, in the bootstrap file or in the configuration document:

| Reference | Resolves to |
|---|---|
| `secret://env/NAME` | the environment variable `NAME`, which must be set and not empty |
| `secret://file/PATH` | the content of a file, one trailing newline removed, at most 1 MiB. On Linux and macOS the path is `/PATH` (`secret://file/etc/laraplate-edge/token` reads `/etc/laraplate-edge/token`) and the file must not be readable or writable by group or others (`chmod 600`). On Windows the path is taken as written. |
| `secret://keystore/NAME` | the OS keystore: **not available in this build**, refused at validation |

The output and provider tokens and the broker passwords are resolved when they are used: at the first attempt, after a
suspension, on `SIGHUP`, for the `laraplate` provider at every poll, and for an MQTT connection every time it
connects. What a new resolution can
see depends on the kind:

- `secret://file/...`: the file is read again each time, so a rotated token needs only a new file
  content and a `SIGHUP` (see "Signals"), without a restart. Prefer it for tokens that rotate.
- `secret://env/...`: the agent reads its own environment, which is fixed when the process starts; a
  variable exported or changed afterwards is never seen. A new or rotated value needs a restart (for
  systemd: change `Environment=` or the `EnvironmentFile=`, then restart the service).

The status token is resolved once at start; rotating it needs a restart.

## Signals and lifecycle

- **SIGTERM, SIGINT:** clean stop. The agent stops polling, stops the status endpoint, stops the
  inputs, then the outputs, and syncs and closes every buffer. Under systemd it sends `STOPPING=1`.
- **SIGHUP:** reloads the bootstrap file. A file that no longer loads is reported and changes nothing.
  Otherwise every output resolves its token again and leaves `suspended_auth` at once (a
  `secret://file/` token is read again; a `secret://env/` one keeps the value the process started
  with), every plugin output resolves the secrets of its `config` again and configures its plugin
  instance with them before its next batch, every `laraplate-mqtt` output connects to its broker again with its
  password and TLS files read again, and the `file` provider rereads its document. Every other changed key (`agent_id`, `data_dir`, `status_listen`,
  `status_token`, `plugins_dir`, `config.*`) is logged at `WARN` and applies at the next restart.

At start the agent creates `data_dir` if needed, applies the last valid configuration it kept (so it
runs offline from its last document), then hands over to the provider.

### The data directory

```
data_dir/
  format                        layout version of data_dir (1); an agent refuses a newer one
  config/last-valid.json        the last applied document, canonical JSON
  config/laraplate-state.json   laraplate provider: last attempted version and undelivered reports
  inputs/{input id}/            removed when the applied document has no input of that id
    transform-state.json        the edge_counter counts of the input's transform chains
  mqtt/topics/{input id}.json   an mqtt input: the topics it subscribed to, to unsubscribe the ones a reload or a
                                rollback dropped; kept when the input is removed or rolled back
  outputs/{output id}/
    critical/  bulk/            the two queues: segment files and segment_size
    acked                       confirmed position of each queue
    losses                      loss markers not yet sent
    inflight                    the sealed batch being sent and the next source_seq
```

Do not edit these files while the agent runs. A removed output's directory is kept, with a warning
when it still holds unsent records; delete it by hand once it is no longer needed.

## Configuration providers

- **`file`:** the document is read at start and whenever its modification time or size changes
  (checked every 2 seconds), and on `SIGHUP`. A document that does not parse or is refused is logged
  with its messages and the running configuration stays. The same `version` applies again, so hand
  edits work without a bump; a lower one is refused.
- **`laraplate`:** polls `GET {url}/api/v1/detail/mes/machine-agent-configs` at start, then every
  `poll_seconds`, with `?version=N` for the version it runs (or the last one it attempted, when that
  attempt failed). `304` means no change. A new document is applied and its outcome (`applied`,
  `rejected`, `rolled_back`, with the errors and the agent version) is posted to
  `{url}/api/v1/insert/mes/machine-agent-config-reports`. A report that cannot be delivered is kept in
  `data_dir` and sent again at every poll, also after a restart, until the backend records it. A
  rejected or rolled back version is reported once and not attempted again; publish a new version.
  A backend that keeps answering such a version (also one older than the applied one, refused once
  as `rejected`) instead of `304` is downloaded less often: the agent logs one warning and doubles
  the poll interval at each such answer, up to 30 minutes (a `poll_seconds` above 30 minutes is kept
  as it is), and goes back to `poll_seconds` at the first other answer (a `304`, a new version).

## Trying transforms: probe and config test

Two commands let a technician see what a machine sends and what a transform chain makes of it, without
running the agent or sending anything.

**`probe <input> (--config <file> | --bootstrap <path>) [--record <file>]`** reads every point of one
input once and prints the raw samples, before any transform:

```bash
laraplate-edge probe press-line --config config.yaml --record samples.jsonl
```

```
press-07	state	"idle"	string	good
press-07	good_count	0	integer	good
press-07	press_force	182	float	good
...
response time: 3µs
```

- The document is the `--config` file, checked like `config validate` (its problems are printed and the
  exit code is 1); relative paths in its `connection` resolve against the file's directory. Without
  `--config`, it is the last valid document kept in the `data_dir` of the `--bootstrap` file. With both,
  `--config` wins.
- The input is built through the same drivers as `run`, read once (at most 30 seconds) and closed. One
  line per sample, tab-separated: device, signal, value (a string quoted), kind (`boolean`, `integer`,
  `float`, `string`), quality; then the total response time. `probe` never starts the input, an output or
  the status endpoint. It opens its own connection to the machine: for a network transport (`tcp`,
  `rtuovertcp`) beside a running agent's; for a serial port see the `rtu` advice below.
- `--record <file>` also writes the samples, as a sample file (below), atomically.
- A `modbus` input is probed through a connection of its own (with `tcp` and `rtuovertcp`, beside a
  running agent's; for `rtu`, see the end of this item): it reads every block once and prints one line
  per point. A `bad` sample appears for the points of a block the device refused with exceptions 1 to 4
  (an unmapped address, for one) and for a value that does not decode. The probe stops with an error, and
  exit code 1, when the device cannot be reached, does not answer within `timeout`, answers busy
  (exception 5 or 6) or with an exception code the driver does not know, sends an answer that cannot be
  read (bad CRC, protocol error) or sits behind a gateway that fails (10 or 11); try again for a busy
  device. On `rtu` the probe opens the serial port itself: stop the agent before probing an `rtu` input,
  because both would read the same port and corrupt each other's frames (on Windows the second open is
  refused).
- An `opcua` input is probed through a session of its own, beside a running agent's: it reads every point
  once with the Read service (subscribe points too; no subscription is created) and prints one line per
  point, `bad` for an address that does not resolve or a Bad status. It needs the `data_dir` and the
  `agent_id` of the bootstrap, for the agent's certificate: give `--bootstrap` with `--config` (the
  bootstrap is read only for an `opcua` input, so `--config` keeps working with a broken bootstrap for the
  other drivers), or `--bootstrap` alone. `--config` alone fails with `data_dir unknown`. An untrusted
  server is an error naming its thumbprint: run `opcua trust` (below).
- An `mqtt` input is probed through a connection of its own, beside a running agent's, with the client id
  `<client_id>-probe`: it subscribes to the topics of the points and waits for the first message of each, up to
  the 30 seconds of the command (retained messages answer at once). A point with no message in that time is
  printed as `no message` and is not an error; a point whose message did not decode, or whose topic the broker
  refused, shows why instead. See "MQTT brokers".
- A `file` input is probed by reading the newest stable file that is not in the ledger, once, without emitting,
  moving or recording it; a point without a sample shows `no file`, `missing_field` or the kind of the refused
  file, and a `source: <file>` line names the file read. See "Report files".
- A `serial` input is probed by opening its port once (stop the input first: the port is exclusive), sending its
  requests and waiting up to the 30 seconds of the command for a frame on every point. A point with no frame in
  that time is printed as `no frame` and is not an error; the context the probe saw and up to ten unmatched frames
  follow the point lines. See "Serial ports".
- A plugin input (`driver: plugin:<id>`) is probed by starting its plugin, with the hashes checked as at
  every start, configuring the input, reading each point once and stopping the plugin again. The
  plugin resolves the `secret://` values of its `connection` as the agent does. It runs a plugin
  process of its own, beside the running agent's. The probe stops with an error and exit code 1
  when the plugin cannot start or refuses the input's section.
- An input id the document does not have exits 1 with the ids it has.

**`config test <file> --input <samples.jsonl>`** replays recorded samples through the transform chains
of a document and writes what comes out to stdout, as a sample file:

```bash
laraplate-edge config test config.yaml --input samples.jsonl
```

- The document is checked with every validation layer first (exit 1 with its messages).
- The samples are applied in file order on a virtual clock that starts at the first sample's `ts`.
  Before a sample, every pending deadline before its `ts` fires in time order, the clock moving to each,
  so a `heartbeat` repeats across a gap; a deadline equal to the sample's `ts` comes after the sample, as
  in the running agent (a `heartbeat` the sample re-arms resends nothing). A sample whose `ts` is earlier than the clock does not move the
  clock back: it is applied as it comes, with its own `ts`, so time-driven steps may treat it as late;
  keep the file in time order. After the last sample the deadlines fire up to a horizon: the later of
  the last sample's `ts` and the clock, plus the longest `heartbeat`, `min_interval` or `debounce`
  duration of the document, so held samples come out and a `heartbeat` stops. The output is in emission
  order; a sample of a point without transforms passes through.
- Nothing else is read or written: the same files always give the same output. No state file is used,
  so `edge_counter` counts start from 0.
- Runtime errors appear as `bad` samples, and their count goes to stderr (`laraplate-edge config test:
  transform errors: N (the samples are marked bad)`); the exit code stays 0.
- Exit 1 for a document or sample file that cannot be used, and for a replay that would need more than
  1,000,000 firings (a very short period over a long gap); 2 on a usage error, such as a missing
  `--input`.

**Sample files** are JSON Lines, one object per sample with the keys `device`, `signal`, `ts`, `value`
and `quality`, all required (no other key is accepted; key names are matched without regard to case):

```
{"device":"press-07","signal":"press_force","ts":"2026-10-19T08:00:01.250Z","value":182.5,"quality":"good"}
```

- `ts` is RFC 3339; it is written in UTC with milliseconds, and read with any offset or precision.
- `value` has the kind the point's `type` gives (CONFIGURATION.md, "Kinds and the type check"): `true`
  or `false`, an integral number for an integer point, a finite number for a float point, a JSON string.
- `quality` is `good`, `uncertain` or `bad`. Blank lines are skipped; a line holds at most 1 MiB and a file at most 64 MiB, blank lines
  included (a larger one is refused with its line number).
- The device and signal must be a point of the document. The first bad line stops the command with
  `<file>: line N: <reason>`, never quoting the line.

## OPC UA servers

The `opcua` driver ([CONFIGURATION.md](CONFIGURATION.md#the-opcua-driver)) trusts a server only after you
say so, and its points are NodeIds. Three commands help; each takes the input id and the same two ways to
find the document:

- `--config <file>`: the file is checked like `config validate`, and `--bootstrap` gives the `data_dir`
  (the certificates live there) and the `agent_id`. Give both on a machine where the agent has not run yet.
- `--bootstrap <path>` alone: the document is the last valid one in its `data_dir`, which exists once the
  agent has applied a document.

`--config` alone fails with a `data_dir unknown` error.

### Trusting the server: `opcua trust`

```bash
laraplate-edge opcua trust ua-server --config config.yaml --bootstrap bootstrap.yaml
```

```
Subject: Press line OPC UA server
Thumbprint: 4d8f0c5e1b9a7d3c62e4f1a08b5c9d2e7f3a6b10
Expires: 2036-05-02T09:14:03Z
Trust this certificate? [y/N] y
Trusted 4d8f0c5e1b9a7d3c62e4f1a08b5c9d2e7f3a6b10
```

- It creates the agent's own certificate when missing, asks the server for its endpoints and takes the
  certificate of the endpoint for the input's `security_policy` and `security_mode`. No session is opened and
  nothing is read. The input must be an `opcua` input with a policy other than `None` (with `None` there is no
  certificate to trust).
- `Expires` is in UTC, followed by `(Expired)` when it is past. An expired certificate can still be trusted:
  expiry is shown, not enforced.
- Only `y` or `yes` (any case) on stdin trusts it; anything else, and the end of the input, answers `Not
  trusted` and exits 1. The certificate is stored in `data_dir/opcua/pki/trusted/<thumbprint>.der`.
- The server presented that certificate on a channel that proves nothing, so compare the thumbprint with the
  one the server's own administration shows before answering yes. In a script give it: `--thumbprint
  <hex>` (40 hexadecimal characters in any letter case; colons, spaces and tabs between them are ignored, so
  `4D:8F:0C:...` works) trusts without asking when it equals the server's, and exits 1, storing nothing, when
  it does not. A value that is not 40 hexadecimal characters is a usage error (exit 2), before any
  connection.
- A certificate already trusted prints `Already trusted <thumbprint>` and exits 0.
- A running agent picks the new certificate up at its next connection attempt, without a restart: at most
  a minute later, the longest wait of its backoff.
- `opcua trust --list --bootstrap <path>` prints `<thumbprint>  <expiry>  <subject>` for each trusted
  certificate, one per line, nothing when there is none. It needs `--bootstrap`, which gives the `data_dir`.
  A file of `trusted/` that is damaged is named on stderr and does not stop the list.
- To withdraw trust, delete the file from `trusted/`. The trust is checked when a session is opened, so
  a session already open stays open until it ends.

The server must trust the agent in turn: its certificate is `data_dir/opcua/pki/own/cert.der`. Where and how
depends on the server.

### Finding the addresses: `browse`

```bash
laraplate-edge browse ua-server --config config.yaml --bootstrap bootstrap.yaml --depth 3
```

```
nsu=urn:vendor:press;s=Press07  Press07  Object
  nsu=urn:vendor:press;s=Press07.Running  Running  Variable  Boolean  r
  nsu=urn:vendor:press;s=Press07.Force  Force  Variable  Double  rw
```

- It connects like `probe` (the trust check included), walks the hierarchical references depth first from
  the Objects folder (`i=85`), or from `--node <nodeid>` (any address form of the driver, `nsu=` included), and
  prints one line per node, indented two spaces per level: the NodeId, the browse name, the node class
  and, for a variable, the name of its data type and its access level, `<NodeId>  <BrowseName>  <NodeClass>[
  <DataType>  <access>]`. The access level tells what the server allows on the value: `r` (read), `w`
  (write), `rw`, or `-` for neither; a point needs `r`. An attribute the server does not answer prints as `?`.
  The start node itself is not printed; a start node without children (a variable, an empty folder) prints
  `(no node below the start node)`.
- `--depth` is the number of levels printed below the start node, 1 (its children only) to 10, 2 by default.
- A NodeId whose namespace is not 0 is printed in the `nsu=<uri>;...` form when the server's
  `NamespaceArray` names the namespace, in the `ns=<n>;...` form otherwise: paste the line's NodeId as the
  point's `address`. The `nsu=` form survives the server renumbering its namespaces.
- A node reached twice is printed once. A node the server refuses to browse (a Bad status, such as
  `BadUserAccessDenied`) is printed without what is below it, its line ending with that status, as in
  `nsu=urn:vendor:press;s=Recipes  Recipes  Object  (not browsed: BadUserAccessDenied)` (the hexadecimal
  code for a status the agent does not name), and the walk goes on; refused at the start node, `browse`
  fails. The walk stops after 1000 nodes with `... stopped after 1000 nodes`
  on stdout: narrow it with `--node` and `--depth`.
- No value is read. Like `probe`, it opens a session of its own.
- A plugin input is browsed the same way, through the plugin, and only when the plugin's `plugin.json`
  declares `browse`; otherwise the command exits 1 with `the plugin of this input does not support
  browse`. The plugin chooses the node ids; `--node` takes one it printed, and `--depth` (1 to 10,
  default 2) counts the levels below the start node as for OPC UA. A node with nothing below it prints
  `(no node below the start node)`, as for OPC UA.

## MQTT brokers

The `mqtt` driver ([CONFIGURATION.md](CONFIGURATION.md#the-mqtt-driver)) subscribes to a broker, and its points
are `topic|path` addresses. Two commands help, `probe` and `browse`; each takes the input id and the usual two
ways to find the document (`--config <file>`, or `--bootstrap <path>` for the last valid document of its
`data_dir`). Give `--bootstrap` with `--config` when the input has no `client_id`: the default client id
`laraplate-edge-<agent_id>-<input_id>` contains the `agent_id` of the bootstrap, and the two commands derive
their own ids from it.

Both commands connect with the id `<client_id>-probe` or `<client_id>-browse`, a clean session and QoS 0. They
never use the agent's id: a second client with that id would make the broker disconnect the running agent and
take over its persistent session. So they are safe beside a running agent, and they neither read nor change its
subscriptions or its `mqtt/topics/<input id>.json`. Neither publishes anything, except the Sparkplug B rebirth
request of an input with `rebirth: true` (see "Sparkplug B").

This chapter is about reading from a broker. To send the data to Laraplate through one, see
[MQTT output](CONFIGURATION.md#mqtt-output) and `examples/mqtt-output`. The two commands do not try an output:
start the agent and look at the output's `state` and `last_error` in `/status`.

### Reading the points once: `probe`

```bash
laraplate-edge probe broker --config config.yaml --bootstrap bootstrap.yaml
```

```
press-07	running	true	boolean	good
press-07	press_force	182.5	float	good
press-07	cycle_count	no message
press-07	mode	no value at path
press-07	temp	0	float	bad	conversion
furnace-02	door_open	false	boolean	good
furnace-02	alarm	subscribe_refused
response time: 1.204s
```

- It subscribes to the topics of the points and decodes the messages as the running input does, then keeps the
  first sample of each point. It returns as soon as every point has one, or when the command's 30 seconds end.
  Retained messages answer at once; a topic that is not retained is silent until the device publishes, so a
  quiet device needs the full wait.
- A point that got no sample in that time is printed as `<device><TAB><signal><TAB>no message`, after the
  samples. It is not an error: the exit code stays 0. The same line is printed for any driver whose point
  returned no sample. When the reason is known, it takes the place of `no message`: `payload_too_large` (the
  message was above `max_payload`), `no value at path` (messages arrived but without the point's path; the
  running input counts nothing for it) or `subscribe_refused` (the broker refused the topic, see
  "Troubleshooting"). The points of a refused topic do not make the probe wait.
- A first sample can be `bad` (a payload that is not JSON, a value that does not convert, an unreadable
  timestamp). The line shows what the agent would send, followed by the read error kind that made it `bad`:
  `malformed_json`, `bad_timestamp` or `conversion`. `--record <file>` writes the samples as for the other
  drivers, without the kinds.
- The time of a sample is the arrival time unless the document sets a `timestamp`, and a retained message is
  stamped with the time of the probe, not the time the device published it.
- The command fails with exit code 1 when it cannot connect or subscribe, or loses the connection before the
  wait ends: the message is the driver's fixed text, which never carries the address, the user name or the
  password.

### Finding the topics and paths: `browse`

```bash
laraplate-edge browse broker --config config.yaml --bootstrap bootstrap.yaml --filter 'plant/#' --duration 20s
```

```
plant/furnace-02/door  3 msg  4 B  -  true
plant/press-07/state  5 msg  58 B  retained
  plant/press-07/state|counters.0  4121
  plant/press-07/state|force.kn  182.5
  plant/press-07/state|running  true
plant/press-07/status  1 msg  6 B  retained  online
```

- `--filter` is the topic filter to subscribe to, `#` (everything) by default; `+` and `#` must be whole
  levels and `#` the last one. `--duration` is how long to collect messages once the broker has accepted the subscription, `10s` by default, from `1s` to
  `5m`. `--node` and `--depth` belong to OPC UA and plugin inputs and are a usage error here, as `--filter`
  and `--duration` are for any other input (exit 2).
- One line per topic seen, sorted by topic: the topic, the number of messages, the size of the last message,
  `retained` or `-` (the retained flag of the last message) and, for a payload that is not JSON, a preview of
  the text. Bytes that are not printable are escaped (`\x00`), so a payload cannot disturb the terminal.
- For a JSON object or list, the topic line is followed by one indented line per leaf, sorted by path: the address, already in
  the `topic|path` form to copy into the `address` of a point, and a preview of the value (a string quoted).
  A preview is at most 40 characters and ends in `...` when cut. At most 100 leaves are listed per topic; when
  there are more, one last indented line says how many were not shown (`  ... 12 more leaves not shown`). A
  key that is empty or contains a dot has no path and is skipped, and is not counted. A payload above the input's `max_payload` is
  counted and sized but not previewed.
- `(no message received)` when nothing arrived. The scan stops after 1000 topics with `... stopped after 1000
  topics` on stdout: narrow it with `--filter`. Ctrl-C ends the collection early and prints what was seen.
- With the default filter it sees only what the broker lets that client subscribe to: an ACL that hides a
  topic hides it from `browse` too, and from the agent. A filter the broker refuses altogether ends the command
  with exit code 1 and "the broker refused the subscription".

### Sparkplug B

An `mqtt` input with `format: sparkplug_b` ([CONFIGURATION.md](CONFIGURATION.md#sparkplug-b)) reads Sparkplug B
edge nodes. The addresses are `<group>/<edge_node>[/<device>]|<metric>`; `examples/mqtt/config.yaml` has one.

What the agent follows, in short:

- **Births and deaths.** A node announces itself with an NBIRTH (its metrics, with names, aliases and data
  types) and each device with a DBIRTH; it says goodbye with an NDEATH or a DDEATH. The agent reports the
  agent device of the node or of the Sparkplug device born or dead as they say. A dead node publishes no data
  until it is born again, so data of a node or device the agent holds dead proves that its birth was lost: the
  device is alive again, its samples are kept, the agent counts `missed_birth` and, with `rebirth: true`, asks
  the node for a rebirth. A DBIRTH of a device under a node the agent holds dead proves the same of the node:
  the node is alive again with its device, counted and asked once in the same way. This is what happens after
  an agent outage with a persistent session: the broker queues the node's NDEATH (QoS 1) for the agent, but not
  its NBIRTH (QoS 0).
- **bdSeq.** Each NBIRTH carries a birth and death sequence number `bdSeq`, and the node's Last Will (its
  NDEATH, published by the broker if the node vanishes) carries the one of its birth. An NDEATH whose `bdSeq`
  is not the last NBIRTH's is an old Last Will and is ignored.
- **Aliases.** To save bytes a node can send data by a numeric alias, declared in the birth. The agent must have
  seen the birth to know a metric by its alias. Births are published when a node starts, not retained: **an
  agent that starts later sees `unknown_alias` for those metrics until the node publishes a birth again**, on
  its restart or when asked. With `rebirth: true` the agent asks (an `NCMD` with `Node Control/Rebirth`, at
  most once every 30 s per node); without it, restart the node.
- **seq.** Every message of a node and of its devices carries a counter from 0 to 255. A gap means a message was
  lost; the agent counts `sequence_gap` (and asks for a rebirth, if allowed, at most once every 30 s per node). Since the counter is shared by
  the node and its devices, the agent subscribes each node with all its devices; the messages of devices no
  point addresses are read only to follow the counter.

`probe` and `browse` work on a Sparkplug input as for JSON, through their own client ids, `-probe` and
`-browse`, and a clean session.

```bash
laraplate-edge probe sparkplug --config config.yaml --bootstrap bootstrap.yaml
```

```
line-1-node	line_speed	41.5	float	good
line-1-drive	motor_current	unknown_alias
line-1-drive	running	no message
```

- `probe` subscribes to the filters of the document and decodes the messages as the running input does. A point
  shows its first sample, or the reason it has none: `unknown_alias` (data by alias arrived, no birth in the
  window), `malformed_payload`, `payload_too_large`, `subscribe_refused` or `no message`. An unknown alias
  cannot be mapped to a metric name, so `unknown_alias` is shown for every point of that node or device without
  a sample. With `rebirth: true` it publishes one rebirth request per addressed node once subscribed, except a
  node whose filter the broker refused, so the births arrive within its wait; that is the only thing it writes.
  The running agent sees those births too and only learns from them.

```bash
laraplate-edge browse sparkplug --config config.yaml --bootstrap bootstrap.yaml --duration 20s
```

```
plant/line-1  42 msg  born
  plant/line-1|Line/Speed  float64
  plant/line-1|Node Control/Rebirth  bool
plant/line-1/drive  17 msg  born
  plant/line-1/drive|Motor/Current  float32
  plant/line-1/drive|Running  bool
plant/line-2  3 msg  -  1 malformed
```

- The default filter is `spBv1.0/#` (a Sparkplug input) and `--filter` and `--duration` work as for JSON. The
  scan stops after 1000 lines of nodes and devices with `... stopped after 1000 entries`.
- One line per group, node and device seen: `<group>/<edge_node>[/<device>]`, the number of messages, `born`
  when a birth was seen in the window (`-` otherwise) and, when there were any, the number of `malformed`
  payloads. A node seen only through its devices' messages has its own line too, `0 msg  -`, so every device
  line follows the line of its node.
- Each entry that had a birth is followed by one indented line per metric of the birth, `<address>  <type>`,
  sorted: the address is ready to copy into a point, and the type is the suggested point `type`: Int8 and Int16
  `int16`, Int32 `int32`, Int64 and DateTime `int64`, UInt8 and UInt16 `uint16`, UInt32 `uint32`, UInt64
  `uint64`, Float `float32`, Double `float64`, Boolean `bool`, String, Text and UUID `string`, and
  `unsupported:<DataType name>` for the rest. A node that was not born in the window lists no metrics: browse
  longer, or with `rebirth: true`, which makes browse publish one rebirth to each node the input's points
  address, at its first message in the window. A node no point addresses is listed but never written to, even
  with the default filter, which shows every node on the broker: a rebirth is a write to someone else's equipment.
- Neither command writes anything with `rebirth: false`, the default.

## Report files

The `file` driver ([CONFIGURATION.md](CONFIGURATION.md#the-file-driver)) reads the reports a measuring machine
writes into a directory, and its points are column names (`wide`) or keys (`long`) for CSV, and characteristic
numbers (`K2001`) or `#<n>` for Q-DAS. Two commands help, `probe` and `browse`; each takes the input id and the
usual two ways to find the document (`--config <file>`, or `--bootstrap <path>` for the last valid document of its
`data_dir`). Give `--bootstrap` with `--config`, or `--bootstrap` alone: the ledger of read files is under the
`data_dir` of the bootstrap, and with `--config` alone `probe` and `browse` do not know it and treat every file as
unread. Neither command moves, creates or changes anything: not a file, not a modification time, not the ledger.
They are safe beside a running agent.

### Reading the points once: `probe`

```bash
laraplate-edge probe cmm --config config.yaml --bootstrap bootstrap.yaml
```

```
cmm-1	bore	12.5	float	good
cmm-1	length	100	integer	good
cmm-1	roundness	missing_field
source: part-4471.csv
response time: 3.2ms
```

- It lists the directory once and takes the newest file that matches `pattern`, has been unchanged for at least
  `stable_for` and is not in the ledger. It reads that file as the running input would, without emitting,
  moving or recording it, and prints one line per sample, as for the other drivers: device, signal, value,
  kind and quality. `source: <file name>` names the file the samples came from. `probe` does not list the files
  waiting to be read: that is `browse`'s job.
- A point with no sample shows why instead of the value: `no file` (nothing qualifies), `missing_field` (the file has no such column or key), or, for a file refused as a whole,
  `malformed_file` or `file_too_large`, which `source:` then names. A `bad` sample ends with the read error
  kind that made it bad: `conversion`, `bad_timestamp` or `malformed_row`. The kinds are attributed per file,
  not per point: every bad sample of a file gets the first of the three kinds the file counted.
- With `format: qdas` the report is a `.dfq`, or a `.dfd` + `.dfx` pair taken together once both are stable, and
  `source:` names both (`a.dfd + a.dfx`). A report that holds only a description gives no sample and no error.
  A point that addresses an attributive characteristic shows `missing_field`.
- The sample time is the one of the file: the `timestamp` column (CSV), the `K0004` of the part (Q-DAS), or the
  file's modification time. The context
  is not printed; `--record <file>` writes the samples as for the other drivers.
- `probe` reads files only. The exit code is 0 when the directory could be read, also with `no file`, and 1
  when it cannot be listed ("the directory cannot be listed") or the document is invalid.

### Finding the files and the addresses: `browse`

```bash
laraplate-edge browse cmm --config config.yaml --bootstrap bootstrap.yaml --limit 5
```

```
part-4472.csv  311 B  2s  waiting
part-4471.csv  311 B  95s  ready
part-4470.csv  309 B  3600s  seen

addresses of part-4472.csv:
  bore  "12.5"
  length  "100"
```

- `--limit` is how many files to list, newest first, `20` by default, from 1 to 1000. `--node`, `--depth`,
  `--filter` and `--duration` belong to other drivers and are a usage error here, as `--limit` is for any
  other driver (exit 2).
- One line per file that matches `pattern`: the name, its size in bytes, its age in whole seconds and its
  state. `waiting`: changed less than `stable_for` ago, so not read yet. `ready`: stable and not read yet; the
  running agent reads it at its next scan. `seen`: its hash and modification time are in the ledger, so it
  has been read. The state `seen` needs the content of the file, so `browse` reads at most `--limit` files.
- After an empty line, `addresses of <file>:` and one line per address the newest readable file offers, in
  the form to copy into the `address` of a point, with a preview of its value (quoted, at most 40
  characters). With `wide` the addresses are the column names of the header and the preview is the cell of the
  first data row; with `long` they are the values of `key_column` and the preview is the cell of
  `value_column` in that row. Names and previews are escaped or quoted, so a file cannot disturb the terminal.
- `no file to read` when no file can be read as a CSV with the layout of the connection, or as a Q-DAS report.

**Q-DAS.** With `format: qdas` only `.dfq`, `.dfd` and `.dfx` names are listed. A `.dfd` shows `waiting` or
`ready` by its own age, and `seen` when the pair it belongs to has a ledger entry; it takes nothing else from its
`.dfx`. A `.dfx` whose `.dfd` is not in the directory shows the new state `incomplete`: the agent waits for the
`.dfd` and reads nothing until it comes (and is stable). `seen` is the state of a pair whose ledger entry exists.
The addresses are the characteristics in index order, one line each: the address (the `K2001` value, or `#<n>`
when it has none), the preview of the value in the first record, then the description, `nominal <n>`,
`limits <lower>..<upper>` (an absent side is left empty, as in `limits 12.4..`) and the unit, whichever are present, and
`attributive, not read` for an attributive characteristic. After an empty line, `context fields:` lists the
K-fields of the first record that can be used in `context`, with a preview of each:

```
bore.dfx  640 B  95s  incomplete
report.dfq  340 B  3600s  ready

addresses of report.dfq:
  bore  "12.503"  Bore diameter  nominal 12.5  limits 12.45..12.55  mm
  length  "100.02"  Overall length  nominal 100  mm
  #3  "0.011"

context fields:
  K0014  "SN-000417"
  K0053  "ORD-2026-118"
```

### Reading a report file

The troubleshooting table has the symptoms of a file that is not read. Some points of how the driver reads:

- **A file is read after it has been quiet.** Nothing is read before `stable_for` (at least `5s` by default)
  has passed since the last change, and the scan runs every `interval`. A report is in the backend some
  seconds after the machine finishes it, and in `done/` about a second later.
- **Times without an offset are local.** Most measuring software writes `14.03.2026 09:15:00` in the local
  time of the machine. The agent reads such a value in `timezone`, by default the local zone of the agent's own
  machine, which is not necessarily the one of the measuring PC: set `timezone` to an IANA name when the two
  differ. A file with no timestamp column takes its modification time, which is an exact instant.
- **A file read twice is harmless.** If the agent stops or crashes after it sent the samples of a file and
  before the file was committed, it reads the file again at the next start. The samples have the same
  timestamps and the same context, and the backend drops a measurement whose signal and timestamp are already
  stored.
- **The context of a sample** (`serial`, `order_ref`, `operation_ref`, `lot`) is set from the columns named
  in `connection.context`, and the backend uses it to attach a measurement to a quality check. A plugin input
  cannot set a context, and a plugin output receives samples without one. A `deadband`, `min_interval` or
  `debounce` transform drops the samples it holds back with their context, so do not use one on a
  measurement point.
- **Q-DAS reports.** Write the `pattern` so that it matches both names of a pair (`*.df*`). A report with several
  parts gives one sample per characteristic and part, each with the serial and the order of its own part (set
  them with `K0014/0` and `K0053/0` after each value line). Set `encoding: windows-1252` for exporters on Windows.

## Serial ports

The `serial` driver ([CONFIGURATION.md](CONFIGURATION.md#the-serial-driver)) reads a gauge, a multiplexer, a bench
instrument or a barcode reader on a serial port, and its points are regular expressions over the frames they
send. `examples/serial` is a complete document. Two commands help, `probe` and `browse`; each takes the input id
and the usual two ways to find the document (`--config <file>`, or `--bootstrap <path>`).

### Getting at the port

- **Linux.** The agent's user must be allowed to open the port: on most distributions the group that owns
  `/dev/ttyUSB0` and `/dev/ttyACM0` is `dialout` (`sudo usermod -aG dialout <user>`, then log in again; for a
  systemd service, `SupplementaryGroups=dialout` in the unit). Without it the log says "permission denied" and
  names the group, and `read_errors` `open` grows.
- **A stable name.** `/dev/ttyUSB0` becomes `/dev/ttyUSB1` when two adapters are plugged in another order. Use the
  path under `/dev/serial/by-id/`, which carries the vendor, the product and the serial number of the adapter
  and does not change: `browse` prints it.
- **Windows.** Use the name of the port, `COM4`; the Device Manager shows which COM port an adapter took.
- **Barcode readers.** Most USB readers are shipped as a keyboard (HID), which this driver does not read. Nearly
  all of them can instead present a virtual serial port (USB-CDC, "virtual COM", "serial emulation"): scan the
  programming barcode for it in the reader's manual, then use `browse` to find the port. Set the suffix of the
  reader to a carriage return (also a programming barcode) so that each scan is one frame, and check with `probe`.
- **The port is exclusive.** While the agent runs an input, no other program, `probe` included, can open its
  port: it gets "port busy". Stop the input (remove it from the document, or stop the agent) before probing it.
  On Linux this does not hold for root, which the kernel lets past the exclusive lock: run the agent as its own
  user in `dialout`, not as root. Two `serial` inputs naming the same `device` are refused by
  `config validate`.

### Finding the port: `browse`

`browse` needs an input, like every `browse` of the agent. Without a document for the machine yet, write one with
a single input and any `device`; the one below validates (the output is only there because a document needs one):

```yaml
schema: laraplate-edge-config/1
version: 1
inputs:
  - id: station
    driver: serial
    connection: {device: /dev/ttyUSB0, baud: 9600}
    devices:
      - device: gauge
        points: [{signal: value, address: '^(.+)$', type: string, read: event}]
outputs:
  - {id: laraplate, type: laraplate-http, url: "http://127.0.0.1:8000", token: "secret://env/LARAPLATE_EDGE_TOKEN"}
```

```bash
laraplate-edge browse station --config station.yaml
```

```
  /dev/ttyS0  -  -  -  -
* /dev/ttyUSB0  /dev/serial/by-id/usb-FTDI_FT232R_USB_UART_A10K8XYZ-if00-port0  0403:6001  FT232R USB UART  A10K8XYZ
```

- One line per port of the machine, sorted by name: the name, the stable `/dev/serial/by-id/` path on Linux, the
  USB `vid:pid`, the product and the serial number of the adapter, each `-` when unknown.
- The port the `device` of the input names (by name or by stable path) is marked `*`. When none is, a last line
  says `device <path>: not found`. Plug the adapter in and out and see which line appears: that is the port.
- Values come from the USB descriptors and are escaped, so a device cannot disturb the terminal. `browse` takes
  no flag for this driver (`--limit` and the others are a usage error, exit 2) and opens no port, so it is safe
  beside a running agent.

### Reading the points once: `probe`

```bash
laraplate-edge probe station --config config.yaml
```

```
gauge-bore	bore_diameter	1.25	float	good
gauge-depth	depth	no frame
context: serial=42
unmatched: "OK"
response time: 30.0s
```

- It opens the port once, sends the configured `requests` on their schedule (nothing else is ever written),
  routes the frames with the document's rules, and prints one line per point, as for the other drivers: device,
  signal, value, kind and quality, from the first frame that reached the point.
- It returns as soon as every point has a sample, and gives up after 30 s, the time limit every `probe` has,
  printing `no frame` for a point that stayed silent. Any silent point therefore makes the probe wait the whole
  30 s, including a point whose `address` repeats an earlier one (it never receives a frame: the first wins, and
  the document logs a warning for it). A gauge that sends only when its button is pressed must be pressed during
  the probe.
- After the point lines come the notes: `context: <key>=<value>` for each context key a scan set, and up to ten
  `unmatched: "<frame>"` lines, the frame quoted and cut at 80 bytes, so that a technician can write the
  expressions for an instrument whose output is not known. The probe is an operator tool: unlike the agent's
  log, it prints frames and context values on purpose.
- A port that cannot be opened is exit 1 with the cause: busy (the input may be running: stop it first),
  missing, or permission denied. `--record <file>` writes the samples as for the other drivers.

### Reading a serial port

The troubleshooting table has the symptoms. Some points of how the driver reads:

- **A frame is text between terminators.** The default terminator is `"\r"`, and a line feed after it is dropped.
  A gauge that sends something else (`"\r\n"` is fine as `"\r"`; `"\u0003"`, or a fixed `length`) needs `framing`.
  The quickest way to see what an instrument sends is `probe` with a catch-all point, `'^(.+)$'`, and the
  `unmatched` notes. Write `terminator`, `start` and `command` with ASCII characters only: they are JSON strings,
  and a character from `"\u0080"` up is sent and matched as two or more UTF-8 bytes.
- **The first frame after an open may be lost.** The agent (and `probe`) cannot know whether it opened the port in
  the middle of a frame, so it waits for a quiet moment (100 ms), a start character or a terminator before reading
  frames; a tail dropped this way counts `incomplete_frame`. A gauge that streams without pause loses the frame it
  was sending when the port opened, never reads it half.
- **Padded values read as numbers.** A numeric point drops the leading zeros of the captured text, so a Digimatic
  `01A+00012.345` with the address `'^01A([+-]?\d+\.\d+)$'` reads `12.345`.
- **RS-485 echo.** On a 2-wire RS-485 adapter that echoes what it sends, each request comes back as a frame and
  frees the request slot before the instrument answers; the answers are still routed to the right point by their
  expressions. Turn the echo off in the adapter if it can be, or expect `unmatched` counts for the echoes.
- **The part that a measurement belongs to is the one scanned before it was read.** A scan sets the context
  (`serial`, `order_ref`, `operation_ref`, `lot`), and every sample read afterwards carries it, until the next scan
  or `context_ttl`. A measurement read before the scan of the next part still belongs to the previous one, even if
  the agent routes it a moment later. Set `context_ttl` to a little more than the longest time a part stays at
  the station.
- **A reload forgets the part.** The context is in memory only; after a restart or a reload the first
  measurements carry none until the next scan. Unplugging the adapter does not clear it.
- **Silence is not death.** A gauge that sends nothing for hours stays alive. Only a port that stays closed beyond
  `death_tolerance` (or, with `requests`, no frame at all for that long) kills the devices.
- **Frames never reach the log at `info`.** The context change line (key and value, only when the value changes)
  and `--log-level debug` (unmatched frames and their summary, rate-limited) are the exceptions.
- **A flaky adapter backs off.** A port that opens and fails at once is reopened after 0.5 s, 1 s, 2 s and so on up
  to a minute, with one `warn` for the episode and `port_lost` counted every time; the waits start again from
  0.5 s, and the next loss is warned again, once the port delivers a frame or stays open for a minute.

## Running plugins

A plugin is an external process, built on `laraedge-sdk`, that provides an input driver
(`driver: plugin:<id>`), a processor (`processors[].plugin`) or an output (`type: plugin:<id>`); the
document side (the `plugins` entry, the hashes, the manifest, processors and plugin outputs) is in
[CONFIGURATION.md](CONFIGURATION.md#plugins). The agent starts a plugin only when an input, a processor or
an output uses it.

**Setting one up.** Put the binary and its `plugin.json` in one directory, pin them, then check:

```bash
laraplate-edge plugin hash plugins/simulated-counter     # prints sha256 and manifest_sha256
laraplate-edge config validate config.yaml               # files, hashes, manifest and inputs
laraplate-edge probe counter-line --config config.yaml   # one read through the real plugin
```

`examples/simulated-counter` shows the whole setup with the SDK's example input plugin, and
`examples/plugin-line` adds the SDK's `line-state` processor and `jsonl` output: machine and derived
samples written to a local file, no Laraplate needed.

**How the agent runs it.**

- No shell: the binary at `path` is executed directly, after its hash and the manifest's are recomputed
  and compared with the entry, at every start and restart.
- The environment is minimal: `PATH`, `TZ` and, on Windows, `SystemRoot`. Secrets never go in it; they
  reach the plugin only in the configuration of the input, processor or output that uses them. The
  working directory is the directory of the binary.
- The plugin listens on a socket in `data_dir/run/plugins/<id>/`, which the agent creates for each run
  and removes when the plugin stops; on Windows it listens on a named pipe instead and there is no such
  directory. It must answer the handshake within 10 seconds.
- What the plugin writes to stderr (and to stdout after the handshake) goes to the agent log at `INFO`
  with `plugin=<id>`, one log line per line of output. A line longer than 4 KiB is cut. Output is rate
  limited to 50 lines a second with a burst of 200; the lines above it are dropped and counted in one
  `WARN` ("plugin output lines dropped by the rate limit") a minute.
- A health check runs every 5 seconds, with a 2 second deadline. Three failures in a row, or the exit
  of the process, restart the plugin.
- With `max_memory`, the plugin's memory is checked every 10 seconds (resident set size on Linux,
  working set on Windows); above the limit the agent logs a `WARN` and restarts it. Where the platform
  cannot report the memory the limit is not enforced and a `WARN` says so.
- Stopping: the agent asks the plugin to shut down and waits 5 seconds, then sends SIGTERM and waits 5
  seconds more, then kills it. On Windows it kills the process after the first deadline.
- A plugin crash never stops the agent. While a plugin is down its inputs report one `bad` sample per
  point (the zero value of the point's kind) and `connected` false; their devices die after the
  input's `death_tolerance` unless the plugin is back before, and are born again at the first good
  read. Its processors go `down`: the machine data they observe flows to the outputs untouched, each
  derived signal is sent `bad` once and the derived devices die after the processor's
  `death_tolerance`, to be born again once the processor's stream is back. When the stream opens
  again the plugin first receives the current state of the observed devices (see "State at every
  opening" in [CONFIGURATION.md](CONFIGURATION.md#processors)), so after a shorter outage, or a
  restart of the plugin, a plugin deriving from that state sends its derived values again at once.
  Its outputs go to `backoff`:
  their batches stay in the buffer and are delivered in order once the plugin is back, which
  configures the output's instance again first. An output in `backoff` tries again as soon as its
  plugin is up, without waiting for the end of the backoff; one in `suspended_auth` (its secrets could
  not be resolved, or the plugin refused the credentials) still waits for a `SIGHUP` or its 5 minutes.
- Restarts back off from 1 second to 1 minute; the backoff starts again from 1 second after the plugin
  has run stable for one minute.

**Status and metrics.** `/status` has a `plugins` list: `id`, `state` (`starting`, `up`, `down`, or
`failed` for a plugin a rollback could not start again), `pid`, `restarts` and `last_error`.
`laraplate_edge_plugin_up{plugin}` is 1 while the process is up, and
`laraplate_edge_plugin_restarts_total{plugin,reason}` counts the restarts by reason (`exit`, `health`,
`memory`, `hash`). The restart counters, and `restarts` in `/status`, start from 0 again when a new
document restarts the plugin (not when only the section of one of its components changes).

`/status` also has a `processors` list: `id`, `plugin`, `state` (`up` once the plugin processes on its
open stream, from the first liveness tick or derived sample, `down` otherwise, a stream the plugin
refuses included, `failed` for a processor a rollback could not start again), `refused`,
`dropped` and `last_error`. The metrics are `laraplate_edge_processor_up{processor}`,
`laraplate_edge_processor_refused_total{processor}` and `laraplate_edge_processor_dropped_total{processor}`.
A plugin output appears among the `outputs` like any other, with its buffer, state and errors, but
without `clock_offset_seconds` and its metric: a plugin has no clock to compare. The same holds for a
`laraplate-mqtt` output.

**`probe` and `browse`.** Both work on a plugin input, by starting the plugin for the length of the
command (see "Trying transforms" and "Finding the addresses"). `browse` needs the plugin's manifest to
declare `browse`. With a `laraplate` provider document, give `--config` a copy of the document, whose
plugin paths are absolute.

**The built-in conformance.** The agent binary serves its own `simulated` driver as a plugin when it
runs under the name `laraedge-builtin-simulated` (`.exe` stripped): copy or link the binary under that
name into a directory. It is the reference the plugin SDK's conformance suite runs against in CI. To
use it as a plugin, generate its manifest from the binary you install, because the `plugin.json`
committed in the repository says version `dev`:

```bash
mkdir -p plugins/laraedge-builtin-simulated
cp laraplate-edge plugins/laraedge-builtin-simulated/laraedge-builtin-simulated
plugins/laraedge-builtin-simulated/laraedge-builtin-simulated --manifest > plugins/laraedge-builtin-simulated/plugin.json
laraplate-edge plugin hash plugins/laraedge-builtin-simulated
```

## Status endpoint

Read-only HTTP on `status_listen`, `GET` and `HEAD` only.

| Path | Answer |
|---|---|
| `/healthz` | `200 ok` while the process serves; never needs the token |
| `/readyz` | `200 {"ready":true}` once a configuration is applied and every input runs; otherwise `503 {"ready":false,"reason":"..."}` |
| `/status` | JSON: `agent_id`, `agent_version`, `uptime_seconds`, `config_applied`, `config_version`, `inputs` (`id`, `driver`, `state` `running` or `failed`, `last_error`, `transform_errors`, and for an input that reports its health, such as `modbus` and `opcua`, `connected` and `read_errors`, the counts since the input was last started, restarting from 0 when its configuration changes or a rollback restarts it, always the four kinds `timeout`, `connection`, `exception` and `decode`, at 0 until the first error), `plugins` (`id`, `state` `starting`, `up`, `down` or `failed`, `pid` while it is up, `restarts`, `last_error`), `processors` (`id`, `plugin`, `state` `up`, `down` or `failed`, `refused` and `dropped` since the processor started, `last_error`) and `outputs` (`id`, `type`, `state`, `clock_offset_seconds` only for a `laraplate-http` output that has not failed, `buffer.critical` and `buffer.bulk` with `records`, `bytes`, `oldest_unconfirmed_age_seconds`, `dropped` by reason, `corrupt_records`, `last_confirmation`, `last_error`, `last_error_at`) |
| `/metrics` | Prometheus text format 0.0.4, below |

With `status_token` set, every path but `/healthz` needs `Authorization: Bearer <token>`. The endpoint
is plain HTTP: on a non-loopback address the bearer crosses the network in clear, so bind a monitoring
network you trust (TLS on the endpoint is a later plan). If the status listener fails while the agent
runs, the error is logged and the agent keeps running without it. The server bounds a slow client: 5 s to
send the request headers, 10 s for the whole request, 10 s to write an answer. `uptime_seconds` counts from
the start of the agent process, not from the start of the status endpoint. The scheme of the
`Authorization` header is matched without regard to case (`bearer` and `Bearer` both work).

### Metrics

Every name starts with `laraplate_edge_`.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `laraplate_edge_config_version` | gauge | | version of the applied document, 0 when none |
| `laraplate_edge_input_up` | gauge | `input` | 1 when the input runs, 0 when it failed |
| `laraplate_edge_input_connected` | gauge | `input` | 1 when the input's connection to the machine is up, 0 when it is down; only inputs that run and keep a connection: the series of an input that failed or was removed ends (a stale series to Prometheus), so alert on `input_up == 0` for a failed input |
| `laraplate_edge_input_read_errors_total` | counter | `input`, `kind` | read errors since the input was last started, by `kind` (the series of an input that failed or was removed ends, like `input_connected`'s): `timeout` (no answer in time), `connection` (refused, reset or closed, or an invalid frame), `exception` (the device answered a Modbus exception; for `opcua`, a Bad status from the server), `decode` (a value that does not decode); all four series exist from the start, at 0, for every input that reports its health (an `mqtt` input counts only `connection` among them); an `mqtt` input adds the kinds `payload_too_large`, `malformed_json`, `bad_timestamp`, `conversion`, `availability`, `unmapped` and `subscribe_refused` (a point on a topic the broker refused to subscribe, once per connection), and with `format: sparkplug_b` `unknown_alias` (a data metric by an alias no birth declared), `sequence_gap` (a message whose `seq` does not follow), `missed_birth` (data of a node or device held dead by a death, or a DBIRTH under a node held dead, whose birth was lost) and `malformed_payload` (a payload that is not Sparkplug B) (CONFIGURATION.md, "The `mqtt` driver"), whose series appear at their first count; the series restart from 0 when the input's configuration changes or a rollback restarts it, a counter reset that `rate()` and `increase()` handle |
| `laraplate_edge_transform_errors_total` | counter | `input` | runtime errors of the input's transform chains since the agent started, across the restarts of the input; each one sent its sample `bad` (CONFIGURATION.md, "Transforms"). The series of a removed input disappears. |
| `laraplate_edge_plugin_up` | gauge | `plugin` | 1 when the plugin process is up, 0 otherwise; only plugins the applied document uses |
| `laraplate_edge_plugin_restarts_total` | counter | `plugin`, `reason` | restarts of the plugin process by `reason`: `exit` (the process died), `health` (three failed health checks), `memory` (above `max_memory`), `hash` (the files on disk no longer match); the four series exist from the start, at 0, and reset to 0 when a new document restarts the plugin |
| `laraplate_edge_processor_up` | gauge | `processor` | 1 once the processor's plugin processes on its open stream (from the first liveness tick or derived sample), 0 otherwise, a stream the plugin refuses included; machine data flows either way |
| `laraplate_edge_processor_refused_total` | counter | `processor` | what the processor's plugin sent outside its declared derived devices and signals, or with a value of another kind, refused and never routed; restarts from 0 when the processor instance restarts, which `rate()` handles as a counter reset. |
| `laraplate_edge_processor_dropped_total` | counter | `processor` | copies of observed records dropped because the processor's queue of 1,000 records was full, a copy or a record of the state was over the message limit, or the stream broke while a copy or a record of the state was being sent; restarts from 0 when the processor instance restarts, which `rate()` handles as a counter reset. Copies offered while the stream is down are superseded by the state at the next opening, so a large increase after an outage means superseded copies, not lost machine data (machine data is never touched). |
| `laraplate_edge_buffer_records` | gauge | `output`, `priority` | records not yet confirmed |
| `laraplate_edge_buffer_bytes` | gauge | `output`, `priority` | bytes of the queue on disk |
| `laraplate_edge_buffer_oldest_unconfirmed_seconds` | gauge | `output`, `priority` | age of the oldest unconfirmed record: agent clock minus the record's device `ts`, 0 when none |
| `laraplate_edge_dropped_samples_total` | counter | `output`, `reason` | samples dropped with a loss marker since the buffer was opened (`buffer_full`, `rejected_invalid`); a dropped device `birth` or `death` is not a sample and is not counted |
| `laraplate_edge_corrupt_records_total` | counter | `output` | corrupt records found since the buffer was opened, at the opening or while it runs; each one dropped the rest of its segment |
| `laraplate_edge_last_confirmation_timestamp_seconds` | gauge | `output` | Unix time of the last confirmed batch, 0 before any |
| `laraplate_edge_output_state` | gauge | `output`, `state` | 1 for the current state among `sending`, `backoff`, `suspended_auth`, `failed` |
| `laraplate_edge_clock_offset_seconds` | gauge | `output` | backend clock minus agent clock, from the `Date` header of the last response; only for `laraplate-http` outputs that have not failed (MQTT and plugins carry no server time) |
| `laraplate_edge_last_error_timestamp_seconds` | gauge | `output` | Unix time of the output's last error, 0 when none; the text is in `/status` |
| `laraplate_edge_output_settle_failures_total` | counter | `output` | failed attempts to settle a batch: to acknowledge a delivered batch in the buffer, or to save the loss marker or the split of a batch the destination refused (`422`, `413`, or "too large" from an MQTT broker). The batch stays in flight and is resent after a backoff, so a counter that keeps growing means the output is stuck on that batch; the text is in `/status` `last_error`. Restarts from 0 when the output restarts |

The plugin series exist only for plugins the applied document uses, the processor series only for its
processors. The connection and read error series exist only for inputs that report their health (`modbus`, `opcua` and `mqtt`, not `simulated`). The buffer series, the drop counters and the settle failure counter exist only for outputs that run (a `failed` output has no open
buffer). Counters restart from 0 when the agent restarts.

## Logs

One JSON object per line on stdout (`time`, `level`, `msg`, then attributes), for journald or the
service manager to collect and rotate. `--log-level` takes `debug`, `info` (default), `warn` or
`error`; the JSON `level` field is written in upper case: `DEBUG`, `INFO`, `WARN`, `ERROR`.

- At `info` and above the agent never logs a secret or a sample value. As a second line of defence any
  attribute whose key ends with `token`, `password`, `secret` or `api_key` is written as `[redacted]`.
- `--log-level debug` adds the details of each batch and the backend's `422` answer, which may quote
  sample values. It never logs secrets. It does not expire by itself (the expiring `debug --for` is a
  later plan): set it back to `info` after the investigation.
- On a disk that refuses every write the buffer logs its first failed write and its first dropped
  record of each queue in full, then at most one summary a minute (`write and drop failures repeated
  since the last report`, with `suppressed` and a count per `<queue>.<kind>`); after a quiet minute the
  next failure is logged in full again. The router logs a record the buffer refuses at `WARN`
  ("router: cannot buffer a record", with the output, device and signal) the first time in an
  episode, then at most one summary a minute ("router: records refused by a buffer repeated since the
  last report", with `suppressed` and a count per `<output>.<kind>`, kind being `dropped`, `too_large`,
  `not_durable`, `closed` or `failed`; a new kind in the same episode is logged in full). The summary is
  logged once the minute has passed even if the refusals stopped, within one to two minutes of the first
  one. Each refused record still reaches the buffer, whose `laraplate_edge_dropped_samples_total` counts it.
- A transform runtime error is logged at `WARN` the first time for each device, signal and step of an
  episode ("transform: runtime error, the sample is sent bad", with `input`, `device`, `signal`, `step`,
  `transform` and `error`, never the value); later ones are only counted, in at most one summary a
  minute ("transform: runtime errors repeated since the last report", with `suppressed` and
  `window_seconds`). A minute without errors ends the episode: the summary of the errors only counted
  is logged then, without waiting for another error. The count is in
  `laraplate_edge_transform_errors_total` and `/status`.

## Running under systemd

The agent speaks `sd_notify` without any library when `NOTIFY_SOCKET` is set (Linux only):

- `READY=1` once the last valid configuration is applied at start, or else once the provider's first
  attempt ended, whatever its outcome;
- `WATCHDOG=1` every half of `WATCHDOG_USEC` while the agent runs;
- `STOPPING=1` when the shutdown starts.

A unit sketch (packages with a sandboxed unit are a later plan):

```ini
[Service]
Type=notify
User=laraplate-edge
ExecStart=/usr/local/bin/laraplate-edge run --bootstrap /etc/laraplate-edge/bootstrap.yaml
RuntimeDirectory=laraplate-edge
RuntimeDirectoryMode=0700
ExecReload=/bin/kill -HUP $MAINPID
WatchdogSec=30s
TimeoutStartSec=90s
Restart=on-failure
```

`RuntimeDirectory=` creates `/run/laraplate-edge`, owned by the service user, at every start and removes
it at the stop: set `run_dir: /run/laraplate-edge` in the bootstrap to keep the plugin sockets there.

`TimeoutStartSec` must leave about 60 seconds for the first `laraplate` poll (each request is bounded
at 30 seconds) on a first start without a last valid document. The watchdog pings come from a timer:
they prove the process is alive, not that every component makes progress.

## Network

The agent only opens outbound connections to the URLs of its bootstrap and configuration document; it sends
nothing anywhere else. With a `laraplate-mqtt` output and a local configuration file the agent needs no access
to Laraplate: on that side it needs only the port of the broker (8883 by default, 1883 for a broker on the same
machine). HTTPS uses the system root certificates and TLS 1.2 or later; certificate verification cannot be
disabled. `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` are honoured (loopback addresses are never proxied). They
have no effect on MQTT: the `laraplate-mqtt` output ignores every proxy variable, but an `mqtt` input goes
through the proxy named by `all_proxy`, except for the hosts in `no_proxy`. A custom CA bundle for networks that
inspect TLS is not available for HTTPS in this build; the MQTT connections have `tls.ca_file`.

## Troubleshooting

`/status` shows each output's `state` and `last_error`; the logs give the details. The backend's side
is documented in `laraplate/Modules/MES/docs/MACHINE_CONNECTIVITY.md`.

| Symptom | Meaning | What to do |
|---|---|---|
| output `suspended_auth`, `last_error` `HTTP 401: token refused` | the token is missing, invalid, expired or revoked | issue a new token on the service account's user page and update the secret: with `secret://file/`, write the new token and send `SIGHUP`; with `secret://env/`, set the new value in the service environment and restart the agent. The agent keeps buffering and tries again every 5 minutes on its own. |
| output `suspended_auth`, `last_error` `HTTP 403: token refused` | the backend API is off (Core `expose_api`), the account or token lacks the permission (role `mes-machine-agent`), the address is outside the token's `allowed_cidrs`, the account is linked to no source, the source is inactive, or it is not an HTTP `canonical` source | fix it in Laraplate, then `SIGHUP` or wait for the next 5-minute retry. Nothing is lost while suspended, until the buffer is full. |
| output `suspended_auth`, `last_error` `token unavailable: ...` | the secret reference does not resolve (variable unset or empty, file missing or readable by others) | a `secret://file/` token: fix the file, then `SIGHUP`. A `secret://env/` token: the variable must be set in the environment the agent starts with; set it and restart the agent (a `SIGHUP` cannot see it). |
| `WARN` "the destination refused the batch as too large; split" | over HTTP `413`: the batch exceeds the backend's `mes.machine.max_samples` or `mes.machine.max_body_kb`. Over MQTT the batch exceeds the size limit of the broker | nothing: the agent splits the batch and the first half keeps its `source_seq`. Lower `batch.max_samples` or `batch.max_body` if it happens often. A single record that is still too large is dropped: a sample with a `rejected_invalid` loss marker, a device `birth` or `death` with an `ERROR` in the log only. |
| `WARN` "the destination refused the batch as invalid; dropping it ..." | `422`: the envelope failed the backend's validation; the field paths are logged | a defect to report with the log line. The batch is dropped with a `rejected_invalid` loss marker, so the backend records the gap. `--log-level debug` logs the backend's answer. |
| output `backoff`, `last_error` `HTTP 429` | rate limited (`mes.machine.rate_limit_per_minute`, 600 a minute per service account) | nothing, or raise the limit or `batch.max_samples`: the agent backs off, honouring `Retry-After` |
| output `backoff`, `last_error` `HTTP 5xx` or `network error: ...` | the backend or the network is down | nothing: backoff from 1 second to 5 minutes with jitter, the batch is resent identical, the buffer holds the data |
| `ERROR` "unexpected destination response; check the output url ..." | a `3xx` or another `4xx`, often a wrong `url` or a proxy page | fix `url`; the agent retries with backoff and never drops data for it |
| `WARN` "the agent clock differs from the backend's; check NTP" | offset above 2 seconds | fix NTP on the gateway; `laraplate_edge_clock_offset_seconds` shows the offset |
| a `laraplate-mqtt` output `backoff`, `last_error` `PUBACK 0x10: no bridge is subscribed to the topic ...`, `WARN` "the broker did not take the batch; backing off" | the broker has nobody to give the message to, so it threw it away. The bridge has never connected to this broker, its session there has expired, or the topic is not the one of the source | start `php artisan mes:machine-bridge` on the Laraplate side and check that it uses the same broker. Compare `config.topic` with the topic of the source in Laraplate, letter by letter. Nothing is lost meanwhile, until the buffer is full: the agent sends the same batch again on its own. |
| a `laraplate-mqtt` output `suspended_auth`, `last_error` `PUBACK 0x87: the broker does not authorize publishing on the topic ...` (or `DISCONNECT 0x87: ...`) | the connection works, but the broker's access list (ACL) does not let this user write to the topic | allow the user to write to the topic on the broker, or correct `config.topic`. Then `SIGHUP`, or wait for the next 5-minute retry. Records keep buffering. |
| a `laraplate-mqtt` output `suspended_auth`, `last_error` `CONNACK 0x86: the broker refused the user name or password` (or `CONNACK 0x87`, `0x8A`, `0x8C`) | the broker refuses the credentials (`0x86`), does not authorize the client (`0x87`), has banned it (`0x8A`), or wants another authentication method (`0x8C`) | correct the user or the password. A `secret://file/` password: write the new value, then `SIGHUP`. A `secret://env/` password: set it in the service environment and restart the agent. For the other codes look at the broker's log and rules. |
| a `laraplate-mqtt` output `suspended_auth`, `last_error` `password unavailable: ...` or `config.tls...: cannot be ...` | the secret reference of the password does not resolve, or a file of `config.tls` is missing, not readable by the agent's user or not valid PEM. The broker was not contacted | fix the secret as for an output token, or the file named in the message, then `SIGHUP` |
| a `laraplate-mqtt` output `backoff`, `last_error` `the certificate of the broker cannot be verified; ...` | the certificate of the broker is not signed by a CA the agent trusts, has expired, or does not name the host of `config.broker` | set `config.tls.ca_file` to the CA that signed it. When the certificate names another host, use that name in `config.broker`, or set `config.tls.server_name`. Check the dates of the certificate and the clock of the gateway. The check cannot be turned off. |
| a `laraplate-mqtt` output `backoff`, `last_error` with `the broker may not support MQTT 5` | the broker refused the protocol version, or closed the connection without an answer. With a client certificate, `last_error` adds that the broker may have refused it | check that the broker speaks MQTT 5 (Mosquitto 1.6 or later) and that it is enabled on that listener. Check that the port is the one of the broker's MQTT listener. With `config.tls.cert_file`, check that the broker trusts the CA of that certificate. The broker's log says why it closed the connection. |
| `ERROR` "another client took over the session; the client id must be unique on the broker" with `client_id`, sometimes `last_error` `DISCONNECT 0x8E: ...` | another client connected to the broker with the client id of this output: a cloned agent with the same `agent_id`, or an explicit `client_id` used twice. The two disconnect each other. The output connects again and loses nothing, but the error comes back | give each agent its own `agent_id`, or each output its own `config.client_id` |
| a `laraplate-mqtt` output `backoff`, `last_error` `network error: ...`, `no answer from the broker within the time limit` or `no PUBACK from the broker within the time limit` | the broker is down, or the network or a firewall is in the way. When only the batches fail, the broker may close the connection because they are too large (`last_error` `the connection ended before the PUBACK: ...`) | nothing if it is an outage: the same batch is sent again. Otherwise check the host and port from the gateway, and that the port is a TLS one for `mqtts://`. If small batches pass and large ones do not, lower `batch.max_body` below the broker's limit. |
| `WARN` "the broker accepts smaller packets than batch.max_body; batches are limited to fit" with `limit` | the broker announced a size limit below `batch.max_body` | nothing, if the limit is larger than the largest device `birth` (about 70 bytes per signal, more with long names): the agent makes smaller batches. A single sample above the limit is dropped with a `rejected_invalid` loss marker. A `birth` above it is dropped with an `ERROR` in the log only: raise the broker's limit. |
| a `laraplate-mqtt` output `sending`, its confirmations recent, but no data in Laraplate | the broker took the messages. The bridge is down, or Laraplate refused them | check that the bridge runs, and look for `bridge_down` and `message_failed` incidents in Laraplate. Start the bridge soon: the broker keeps only a limited number of messages for it (CONFIGURATION.md, "MQTT output"). |
| `WARN` "the backend refused the agent token or its permissions" (provider) | `401`/`403` on the configuration route | as for the output; the provider tries again at the next poll |
| `INFO` "the backend has no active configuration for this agent" | `404`: nothing published for the source | publish a configuration on the source page in Laraplate |
| `/status` `connected` false for a `modbus` input, `read_errors` `connection` or `timeout` growing, devices reported dead after `death_tolerance` | the agent cannot reach the device or gets no answer (after timeouts alone, `connected` turns false only once no unit of the input has answered for `death_tolerance`) | check from the gateway: the `host` and `port` (the device may use another port than 502), the cable and the firewall between the two, that no other master holds a device that accepts one TCP client (many PLCs do), and the `unit_id`; for a serial-to-Ethernet gateway, its serial settings and the `unit_id` of the device behind it. Try `probe` for the exact failure. The agent reconnects on its own with backoff up to 1 minute and reports the devices born again at the first successful read. |
| `/status` `connected` true for a `modbus` input, but one device reported dead and `read_errors` `timeout` growing | on a shared serial line or behind a gateway, one unit does not answer: it is off, its unit id is not the configured `unit_id` or `@unit`, or its wiring or serial settings are wrong | the other units keep being read at their intervals and the connection is kept: it is reopened only on an I/O error (on `tcp` also a short frame or a protocol error) or when no unit has answered for `death_tolerance`. Check that device and its unit id; `timeout` grows by one at every poll of each of its blocks. Each such timeout holds the line for `timeout`, so keep `timeout` short on a shared line; on `tcp` a short `timeout` is safe (a late answer is skipped by its transaction id), but on `rtu` and `rtuovertcp` keep it above the slowest unit's answer time for its largest block (255 bytes for 125 registers, about 1.15 ms a byte at 9600 baud, so about 290 ms, plus the device's turnaround): a later answer stays on the line and the next request of the same unit, function and length takes it as its own, undetected (CONFIGURATION.md, "Choosing `timeout`"). |
| a `modbus` block always `bad`, `read_errors` `exception` growing | the device refuses the request with exception 1 to 4: usually one address of the block is not mapped, or the area is wrong (`hr` for `ir`) | a block is one request, so a single unmapped address fails all its points. Split the points around the unmapped address (leave a gap of at least one address between them, or give them another `poll` interval) and check the area and the offset in the device manual. `probe` shows which points are `bad`. |
| a `modbus` value is wrong, a huge number or noise | the byte order or the offset is wrong | try the other `byte_order` values (a `float32` from a PLC is often `CDAB`); offsets are zero-based, so the legacy `40011` is `hr:10`; a point read one register off pairs unrelated words. Check with `probe`. A `decode` error is a value that cannot be carried (`uint64` above 9223372036854775807, NaN or infinity, a string that is not UTF-8). |
| `WARN` "server certificate not trusted, thumbprint ...; trust it with: laraplate-edge opcua trust ...", an `opcua` input `connected` false, `read_errors` `connection` growing, devices reported dead after `death_tolerance` | the server's certificate is not in `data_dir/opcua/pki/trusted/` (a copy is in `rejected/`). The warning comes once per thumbprint per run of the input. | compare the thumbprint with the server's own, then run `laraplate-edge opcua trust <input> ...` (above). The running agent picks it up at its next attempt, within a minute. |
| the same warning with another thumbprint, for a server that worked | the server was reinstalled, or its certificate renewed or replaced | check that this is expected (a different thumbprint can also be another machine at that address), then `opcua trust` again. The old file stays in `trusted/`: delete it to withdraw that trust. |
| an `opcua` input `connected` false, `read_errors` `connection` or `timeout` growing, no warning | the endpoint is not reachable (host, port, firewall), the server offers no endpoint with the configured `security_policy` and `security_mode`, it does not offer the user token `auth` needs, it refuses the agent's certificate, or it refuses the session | `probe` prints the status code or the reason; `--log-level debug` logs each failed attempt. Compare the policy and mode with the server's endpoints, and add `data_dir/opcua/pki/own/cert.der` to the server's trusted client certificates. The agent retries with backoff up to 1 minute. |
| an `opcua` input cannot connect, a session limit reached on the server | the server allows few sessions. The agent keeps one per input, `probe` and `browse` open another while they run, and a session lost without being closed stays on the server until its timeout (the agent asks for 60 s). | stop the extra clients, wait for the old session to expire, or raise the server's limit. The agent reconnects on its own. |
| the document is `rolled_back` (or `browse`, `probe` exit) with `opcua pki: <path> has mode 0640, want 0600 or narrower (chmod 600 it)` | on Linux or another Unix system, the agent's key `data_dir/opcua/pki/own/key.pem` is readable by its group or by others: another user may have read it | `chmod 600` the file named, and fix what widened it (a copy, a backup restore, an `umask`). If other users may have read it, delete `own/` instead: a new pair is created at the next start, and the server must trust the new `own/cert.der`. |
| `WARN` "input ...: OPC UA connection is unprotected (security_policy None)" at every start | the input uses `security_policy: None`: values travel in the clear and can be altered, and nothing authenticates the server | intended only on a network you control. Otherwise set `Basic256Sha256` (the default) and trust the server's certificate with `opcua trust`. |
| an `opcua` point always `bad` with the zero of its type, `read_errors` `exception` growing | the server answers a Bad status for the node, usually `BadNodeIdUnknown`: the NodeId is wrong, or its namespace index changed (a server reinstalled or reconfigured). A subscribed point is `bad` once at each connect; a polled point at each poll. | `probe` shows which points are `bad`. Find the node with `browse` and use the `nsu=` form of the address, which does not depend on the index. |
| an `opcua` point `bad` right after each connect, `exception` +1 per connect, with a `deadband` of `N%` | the server refuses a percent deadband for a variable without an `EURange` | give the variable an `EURange` on the server, or use an absolute deadband (a number). The refused item is created again only at the next connect. |
| `read_errors` `decode` growing for an `opcua` point | the value does not convert to the point's `type`: a float to an integer type, a number too large for the type, an array or a structure, a string that is not UTF-8 | set the `type` the node holds (`browse` shows its data type); the conversion rules are in CONFIGURATION.md, "Conversion". |
| an `opcua` input `connected` true, its devices alive, but the values are stale or `bad` | the liveness is the server's: while the server answers, the devices are alive even if the machine behind it is off. A Bad status gives `bad` samples, `read_errors` `exception` grows; an unchanged value gives no sample at all with a subscription. | look at the machine and at the server's own status of the nodes. The devices are reported dead only when the server stops answering for `death_tolerance`. |
| the agent stops with a Go panic whose trace is in the OPC UA library | the library panicked in one of its own goroutines (malformed data from a server): this cannot be caught | the service manager restarts the agent (`Restart=` under systemd). Report it with the trace; `--log-level debug` logs the library's lines with `source=gopcua`. |
| an `mqtt` input `connected` false, `read_errors` `connection` growing, devices reported dead after `death_tolerance` | the agent cannot hold a connection to the broker: host, port or firewall wrong, a TLS handshake that fails (the CA in `tls.ca_file`, a certificate that does not name the host, an `mqtt://` broker behind a TLS port or the reverse), refused credentials, or a `secret://` password that does not resolve | check the address and the scheme (`mqtts://` for 8883), the CA and the host name in the certificate, the user and the secret. The log at `debug` has the fixed error texts, never the address or the password. `probe` shows the same failure from the command line. |
| `WARN` "the connection keeps dropping right after connecting; another client may be using the same client_id", an `mqtt` input connected and dropped again and again, `connection` growing, devices dying and born again | another client uses the same `client_id`: the broker disconnects the older one at each connect, so the two take turns. The agent warns once after three connections in a row that lasted less than 5 seconds, naming the id, and again only after a connection that lasted longer. The default id is `laraplate-edge-<agent_id>-<input_id>`, so a clone of an agent (a copied bootstrap, a cloned machine or disk image) with the same `agent_id` collides, and so does an explicit `client_id` reused on another agent or by another program. Two inputs of one document with one id on one broker are refused at validation | give each agent its own `agent_id`; an explicit `client_id` must be unique on its broker, across every agent and program that connects to it. `probe` and `browse` use `<client_id>-probe` and `<client_id>-browse` and never collide with the agent. |
| `WARN` "the broker refused the subscription of a topic ...", `read_errors` `subscribe_refused`, the devices of that topic dead while the input stays `connected` | the broker's ACL does not let the user read the topic named in the warning (or an availability topic). The agent keeps the connection and the other topics; a device whose points are all on refused topics dies after `death_tolerance`. There is no retry timer | allow the user to read the topic on the broker, then reload the configuration (`SIGHUP`) or restart the agent: the next connection subscribes it again. Or take the point away. `probe` shows `subscribe_refused` for those points. A broker that drops the whole connection instead shows as `connection` errors (the first `mqtt` row). |
| an `mqtt` point never gets a sample, no read error | the message arrives but the path is not in it (a message without the path gives no sample, since devices send partial updates), the topic is spelled differently (topics are case-sensitive), or nothing is published there | `browse --filter` on the topic shows the payload and the exact `topic\|path` address of each leaf to copy |
| `read_errors` `malformed_json`, `bad_timestamp` or `conversion` growing, `mqtt` points `bad` | the payload is not JSON where an address has a path, a `timestamp` is set for a topic whose payload has none (every point of the topic, plain ones included, is `bad`), or a value does not convert to the point's `type` (`3.0` or `1e3` to an integer type, `70000` to `int16`, a JSON string to a number) | look at the payload with `browse`; set the `type` the value has; give the `timestamp` only to the JSON topics, per topic under `topics` |
| `read_errors` `payload_too_large` growing | a message above `max_payload` (256 KiB by default) is dropped | raise `max_payload` (up to 16 MiB) if the message is expected; the topic is probably not one for a point |
| `read_errors` `unmapped` counts a few messages after a reload or a rollback | the persistent session still held messages of a topic the new document no longer uses: they are dropped, never sent, and the topic is unsubscribed at the first connection of the new document (after a rollback, of the restored one), since the subscription set in `data_dir/mqtt/topics/` survives both | nothing: it stops once that connection is made. If it keeps growing, the file was lost (a `data_dir` wiped or not writable): connect once with `persistent_session: false`, which clears the session, or clear the session of the client id on the broker |
| a Sparkplug B input: no samples after the agent restarted, `read_errors` `unknown_alias` growing | the node sends its data by alias and declared the aliases in a birth the agent did not see: births are published when the node starts, not retained | set `rebirth: true`, so the agent asks the node for a new birth (at most once every 30 s per node; the broker user must be allowed to publish on `spBv1.0/<group>/NCMD/<edge_node>`), or restart the node. `probe` shows `unknown_alias` for those points. |
| a Sparkplug B input: devices reported dead after an agent outage (an update, a maintenance, a network cut), `read_errors` `missed_birth` | the node restarted while the agent was away: the broker kept its NDEATH (QoS 1) in the agent's persistent session and delivered it at the reconnection, but not its NBIRTH and DBIRTH (QoS 0) | nothing to do: the node's next data, or the next DBIRTH of one of its devices, revives the node's device, and each Sparkplug device's next data revives that device. A device of a node that publishes only by exception stays dead until it publishes; `rebirth: true` makes the agent ask the node for its births at the first data or DBIRTH that proves a missed birth (at most once every 30 s per node). |
| a Sparkplug B input: the devices of a node dead after an NDEATH, still dead | the node died and has published nothing since: an NDEATH puts dead the node and every device under it, until a birth or the next data | check the node; restart it if it does not come back. |
| a Sparkplug B node reported dead right after it was born, or never reported dead when it vanished | the Last Will of the node (its NDEATH) carries an old `bdSeq`, which the agent ignores as a stale will of an earlier session, or the node has no Last Will | check that the node publishes the `bdSeq` of its NBIRTH in its will. An NDEATH with no `bdSeq` is honoured. |
| `read_errors` `sequence_gap` growing on a Sparkplug B input | messages of the node, or of one of its devices (also devices no point addresses), were lost or reordered, or the node restarts without an NBIRTH | check the node and the broker's QoS and session settings; `rebirth: true` makes the agent ask for a fresh birth at a gap, at most once every 30 s per node. A gap across a connection loss is not counted. |
| `read_errors` `malformed_payload` growing on a Sparkplug B input | the payload on a `spBv1.0` topic is not a Sparkplug B protobuf (JSON, a different version, a truncated message) | look at the node with `browse`, which counts the malformed messages per node |
| the broker keeps queuing messages for the client id of an `mqtt` input that was removed from the document | the persistent session of the removed input stays on the broker, which queues its QoS 1 messages until it expires the session or the session is cleared | before removing an input, apply once a document with `persistent_session: false` for it; afterwards, clear the session of its client id on the broker (or let the broker's session expiry remove it) |
| a file of a `file` input is never read, nothing in `done/` | it is younger than `stable_for` (5 s at least by default, and its size or modification time must stay unchanged that long: a file a program keeps writing or touching never settles), its name does not match `pattern` (matched case-insensitively against the whole name, so `*.csv` misses `report.csv.gz`), it starts with `.` or ends in `.tmp`, `.part` or `~` (always skipped), it is in a subdirectory (only the top level is read), or it is already in the ledger (same content and modification time as a file read before) | `browse` shows each file as `waiting`, `ready` or `seen`, so a file that is `waiting` is still changing, and one that is `seen` was read already. A writer that holds the file open (Windows) is tried again at each scan. `--log-level debug` logs the files that cannot be opened. |
| a `file` input reads a report, but the log says outcome `duplicate` and no samples reach the backend | the file has the same content and modification time as one read before: a copy that kept its time, or a report restored after a ledger loss | nothing: that is the ledger doing its job, and the file moves to `done/`. A report that must be read again needs a new modification time (`touch`), or a `seen_retention` that has run out. |
| a `file` input with `move`: the files stay where they are, `read_errors` `move_failed` +1 per file, `WARN` "the file cannot be moved after reading" | the agent may read the share but not write to it (read-only mount, no permission to create `done/` or to rename) | the file is not read again, so nothing is lost. Give the agent's user write permission, or use `after_read: keep`, which leaves the files in place and relies on the ledger alone. |
| a report was sent again after the agent crashed or was restarted | the file was read and its samples emitted, but the agent stopped before the commit that comes about a second later, so the file was still unrecorded | nothing: the samples have the same timestamps and context, and the backend drops a measurement whose signal and timestamp are already stored. |
| `WARN` "ledger of read files is corrupt, starting with an empty one" | `data_dir/file/seen/<input id>.json` did not parse (a disk fault, a hand edit); the agent renamed it `<input id>.json.corrupt-<unix seconds>` and started with an empty ledger | keep the renamed file for the report and check the disk. The reports still in the directory are read again, and the backend drops their repeated samples; with `keep`, every file present is read once more. |
| the timestamps of a `file` input are hours off | a time written without an offset is read in `timezone`, by default the local zone of the machine the agent runs on, which may not be the one of the measuring PC | set `timezone` to the IANA name of the zone the machine writes in. A file with no `timestamp` column takes its modification time, which is exact. |
| `read_errors` `malformed_file` growing, files in `error/`, a `wide` file with several rows among them | a `wide` file with more than one data row and no `timestamp`: the parts would share one timestamp and the backend would keep only the first. Other causes: text not valid in the `encoding`, a `timestamp` or `context` column that is not in the header, an addressed column name that appears twice, a header row that is not there (`header_row` too large) | add `timestamp: {column, format}` for a file of many rows, or fix the name or the `encoding` (`windows-1252` for most Windows exports). `probe` shows `malformed_file` for every point, with the file in `source:`; the log names the file and the kind, never its content. |
| `read_errors` `conversion` or `malformed_row` growing, `file` points `bad` | a value does not convert to the point's `type`, or a row has another number of fields than the header (an unquoted delimiter in a value). With `decimal: ","` a number that contains a `.` is a conversion error: thousands separators are not accepted. | set the `delimiter` and `decimal` the export uses (`;` and `,` for most European Excel files); `browse` shows the addresses and a preview of the first row; `probe` shows the kind of each bad sample. |
| `read_errors` `missing_field` growing, a point of a `file` input has no samples | the file has no such column (`wide`) or no row with that key (`long`): the header name differs in spelling or case, or the characteristic is not in this report | take the address from `browse`, exactly as written. An empty cell gives no sample and no error: a characteristic not measured on a part. |
| `read_errors` `file_too_large` growing, a file in `error/` | the file is above `max_file_size` (16 MiB at most) and is not read. Under `keep` it is refused again after every restart, since it is never hashed. | raise `max_file_size`, or ask the export to write smaller reports; a file that large is probably not a report. |
| a `file` input `connected` false, `read_errors` `listing` growing, devices reported dead after `death_tolerance` | the directory cannot be listed (`probe` and `browse` then exit 1): it does not exist, the network share is not mounted or the permission was lost. Silence never kills a device: only this does. Nothing is read, moved or recorded while it lasts. | mount the share, check the path (it must be absolute) and that the agent's user can read it. The devices are born again at the first successful listing, and the files present are read normally. |
| a `.dfx` is never read, `browse` shows it `incomplete` | its `.dfd` is not in the directory, is named differently (the stems must match exactly, only the extension case is free: `PART.dfd` and `part.dfx` do not pair, even on Windows), or `pattern` does not match both names (`*.dfx` leaves the `.dfd` out). A `.dfd` shared by `.dfx` files of other names is not supported. | write the `.dfd` with the name of the `.dfx`, or widen `pattern` to `*.df*`. An orphan `.dfd` is never moved or read. |
| a point of a Q-DAS input never has a sample, `read_errors` `missing_field` or nothing | the address is not a `K2001` value of the file (`browse` shows them as written), `#<n>` is used on a characteristic that has a `K2001`, the characteristic is attributive (`K2004` 1, not read), its value is empty, or its attribute (`K0002`) is `255` or `256`, excluded | take the address from `browse`; use `#<n>` only for a characteristic without `K2001`. An excluded or empty value gives no sample and no error by design. |
| `read_errors` `malformed_file` on a Q-DAS input, files in `error/`, `probe` shows `malformed_file` | a `K1xxx` index above 1 (several part types in one file, not supported), several records of which one has no `K0004`, a `K0xxx` index above the number of characteristics (`K0100`, or else the highest `K2xxx` index), a `K0100` that is not a number or is negative, a coded line of a wrong shape, a value before any characteristic is defined, a repeated addressed `K2001`, or text not valid in the `encoding` | fix the export so that it writes one part type per file and a `K0004` per part, and set `encoding: windows-1252` for Windows exporters. The log names the file and the kind, never its content. |
| `read_errors` `conversion` on a Q-DAS input | a value written with a decimal comma: only `.` is read | set the exporter to write a decimal point |
| `read_errors` `availability` growing | a message on the availability topic is neither the `online` nor the `offline` string of the entry; the comparison is exact, case and spaces included | fix the two strings to what the device publishes (`browse` shows it) |
| an `mqtt` device dead while the broker is connected, then born again at its first message | its availability topic holds `offline`: the device (or its Last Will, which a broker may retain) said so. The device stays dead until `online` or a sample arrives, however long it is silent | check what the device publishes on the topic; publish `online`, or clear a stale retained `offline` on the broker |
| `mqtt` samples carry the time of the connection though the data is old | the sample time is the arrival time unless the document sets a `timestamp`, and a retained message (or one replayed by a persistent session) arrives at each connection | set `timestamp: {path, format}` for the topic, so the payload's own time is used; without it the first sample after a connection can be a stale value stamped now |
| messages published while the agent was down did not arrive, with `persistent_session: true` | the broker did not keep them: it was restarted without persistence, it expires or drops sessions by policy, the `client_id` changed, or the publisher or the input uses QoS 0 (the delivery is at the lower of the two QoS, and a broker queues only QoS 1 and 2 for an offline client) | publish at QoS 1, keep `qos: 1`, keep the `client_id` stable, and enable session persistence and a long enough expiry on the broker. The agent subscribes again at every connection but cannot recover what the broker dropped. |
| the document is `rolled_back` with an `mqtt` input error naming `connection.tls.ca_file` (or another `tls` field) | `Start` cannot read the file: it is missing or unreadable, or a relative path was read against the agent's working directory | give an absolute path, readable by the agent's user |
| a `serial` input `connected` false, `read_errors` `open` growing, the log says the port is missing, busy or permission denied, devices reported dead after `death_tolerance` | the port path is wrong or the adapter is unplugged (`browse` shows the ports), another program (a terminal, `probe`) holds it (the port is exclusive: "busy"), or the agent's user is not in the group that owns it (`dialout` on most Linux distributions) | check the path, prefer `/dev/serial/by-id/...`, close the other program or stop the input before `probe`, add the user to the group and log in again. The input never fails its start for this: it opens the port when it can, and the devices are born at the first open. |
| a `serial` input `read_errors` `port_lost` growing | an adapter unplugged, a loose cable or a USB hub that resets; the agent closes the port and opens it again with a backoff. A half frame is dropped, never joined to the next one, and the context survives. A port that keeps failing right after it opens is warned once per episode and backs off up to a minute. | fix the cable or the hub; devices die only after `death_tolerance` |
| a `serial` input: no samples, `read_errors` `unmatched` growing | frames arrive but no `address` matches them: a wrong expression, or a wrong `encoding`, `baud`, `parity` or `framing` that makes the text different from what the instrument shows | `probe` shows the unmatched frames quoted; write the expressions from them. `--log-level debug` logs them too, rate-limited. |
| a `serial` input: `read_errors` `frame_too_long` growing, values missing | a frame above `max_frame` (the terminator is not the one the instrument sends, or `framing` is missing), or a frame of exactly `max_frame` bytes followed by more than two trailing CR, LF or NUL bytes | set the right `terminator`, `length` or `gap`; raise `max_frame` for an instrument that pads its frames with line ends |
| a `serial` input: `read_errors` `incomplete_frame` growing | bytes of a frame were left 2 s without news: noise on a line with the wrong settings, a cable pulled mid-message, or a terminator that never comes. One count at each open of the port is normal for an instrument that streams: the tail of the frame it was sending is dropped. | check `baud`, `data_bits`, `parity` and the `terminator`; `probe` |
| a `serial` input: `read_errors` `decode` growing | a frame is not valid in the `encoding`: an instrument that sends `Ø` or `°` in `windows-1252` under the default `utf-8` | set `encoding: windows-1252` (or `iso-8859-1`); the next frame is read normally |
| a `serial` input: `read_errors` `no_response` growing | a command got no frame within `request_timeout`: a channel with no instrument, a wrong command or terminator, or an `every` shorter than the instrument takes | check the `command` (in YAML the escape `\r` works only in double quotes), raise `request_timeout`; the other channels are still asked every cycle |
| a `serial` input: `conversion` growing on values that look right, such as `+00012.345` | not the leading zeros, which a numeric point drops: a decimal comma, a unit or spaces inside the capture, or a value beyond the point's `type` | capture only the number (`'^01A([+-]?\d+\.\d+)'`), or use a `string` point and `regex_extract`; `probe` shows the frame |
| a `serial` input: samples carry the wrong part, or none | the context is the one set by the last scan before the frame was read, expired by `context_ttl`, or lost by a restart or reload (it is kept in memory only) | set `context_ttl` a little above the longest time a part stays at the station; scan the part again after a restart. A rule that does not match the barcode shows as `unmatched` in `probe`. |
| the document is `rolled_back` with `cannot open the serial port: it does not exist`, `cannot open the serial port: permission denied` or plain `cannot open the serial port` | the `rtu` input could not open the port: `does not exist` is a wrong `device` path, `permission denied` is a user without access to it, and the plain text is any other failure (on Windows also a port another process already has open) | check the path (`ls -l /dev/ttyUSB0`, adapters change number when replugged: prefer `/dev/serial/by-id/...`), and that the agent's user belongs to the group that owns the port (`dialout` on most Linux distributions). On Linux a second open of the port succeeds, so never run `probe` on an `rtu` input while the agent runs: both would read the same port and corrupt each other's frames. |
| a document is `rejected` with `plugins.N.sha256: does not match the plugin binary` (or `manifest_sha256 ... plugin.json`) | the file at `path`, or its `plugin.json`, is not the one the entry pins: a rebuilt or replaced plugin, or a hash copied from another build | run `laraplate-edge plugin hash <dir>` on the files you mean to deploy and put the two values in the entry. Nothing changed: the previous document keeps running. If the binary on disk changes under a running plugin, its next restart stops on the same check (restart reason `hash`) and the plugin stays down, `last_error` `the plugin files on disk do not match their hashes`, until the files match again or a new document pins the new ones. While the binary on disk differs from the pinned hash, every new document that keeps that plugin entry is rejected, even one that changes only something else, until the entry's hashes are updated with `plugin hash`. |
| a document is `rejected` with `plugins.N.path: plugins are disabled: set plugins_dir in the bootstrap` | the agent uses the `laraplate` provider and the bootstrap has no `plugins_dir`, so no plugin may run | set `plugins_dir` in the bootstrap to the directory that holds the plugins and restart the agent (the key is read at start). |
| a document is `rejected` with `plugins.N.path: must be inside plugins_dir` | the binary at `path`, after symlinks are resolved, is outside `plugins_dir` (a `..`, an absolute path elsewhere, or a link pointing out) | install the plugin under `plugins_dir` and use a path inside it; with the `laraplate` provider a relative `path` resolves against `plugins_dir`. `plugins.N.path: plugins_dir cannot be resolved` means the directory itself is missing or unreadable. |
| a plugin `down`, `last_error` `the plugin printed no handshake line within 10s` | the process started but did not announce its socket in 10 seconds: it is not built on `laraedge-sdk`, it blocks at start, or the machine is overloaded | run the binary by hand: it must print the handshake line on stdout. Read its stderr in the agent log (`plugin=<id>`). The agent retries with backoff. |
| a plugin `down`, `last_error` `the plugin exited before the handshake with exit code N` | the binary fails at start: wrong platform or architecture, a missing library, no permission to execute | run it by hand and read the error; it also appears in the log with `plugin=<id>` |
| a plugin's `restarts` grows, `WARN` "plugin down, restarting" repeating (a crash loop) | the plugin dies or fails its health checks again and again; the log gives `reason` and `error`, and the plugin's own stderr lines come before it | the agent restarts it with a backoff that grows from 1 second to 1 minute, and starts again from 1 second after the plugin ran stable for one minute; its inputs report `bad` samples and then device deaths meanwhile. Fix the plugin from its stderr; the agent and the other inputs are not affected. |
| `WARN` "plugin memory above max_memory", `laraplate_edge_plugin_restarts_total{reason="memory"}` grows | the plugin process holds more than the entry's `max_memory` (resident set size on Linux, working set on Windows), checked every 10 seconds | find the leak in the plugin or raise `max_memory`. A restart empties the plugin, so the plugin keeps working between restarts. |
| `WARN` "max_memory is not enforced" | the platform cannot report a process's memory | the plugin runs without the limit; use an operating system limit (systemd `MemoryMax`) instead |
| an input of a plugin stays down, its devices dead, after a plugin restart, with a config error in the log | the plugin refused the input's section when the agent configured it again (a `secret://` value that resolves to something it rejects, for instance); the error names the path, never the value | fix the value and apply a document; a plugin restart does not roll back the document |
| a plugin output `backoff`, `last_error` `the plugin "<id>" is not running` or `send: the plugin did not answer in time` | the output's plugin is down, restarting, or took more than 30 seconds to answer a batch | nothing for the data: the batches stay in the buffer and are resent identical, in order, once the plugin answers; a batch the plugin had already stored is answered `DUPLICATE` and confirmed. Look at the plugin's `state` and `last_error` and at its stderr lines (`plugin=<id>`). |
| a plugin output `suspended_auth`, `last_error` `the plugin refused the credentials` | the plugin answered `SUSPEND_AUTH`: its destination refused the credentials of its `config` (the SDK's `jsonl` does it while a file `<path>.suspend` exists) | fix the credentials (for a `secret://file/` one, write the new value), then `SIGHUP`; otherwise the agent tries again every 5 minutes. Records keep buffering meanwhile. |
| a plugin output `suspended_auth`, `last_error` `outputs.<id>.config.<key>: the secret cannot be resolved`, `WARN` "plugin output secrets cannot be resolved, the output is suspended" | a `secret://` reference in the output's `config` does not resolve when the agent configures the plugin again (after a plugin restart or a `SIGHUP`); the plugin was not contacted | fix the file or the environment as for an output token, then `SIGHUP` (a `secret://env/` value needs a restart). At apply the same problem rolls the document back instead. |
| a plugin output `backoff`, `WARN` "plugin refused the configuration of the output, retrying" with the paths | the plugin refused the output's section when the agent configured it again after a plugin restart or a `SIGHUP` | fix the value and apply a document. The output keeps buffering and retries with backoff; nothing is dropped. |
| `WARN` "plugin output rejected a batch as invalid" | the plugin answered `REJECT_INVALID`: the batch is dropped with a `rejected_invalid` loss marker; the `reason` is the plugin's, secrets removed | a defect of the plugin or of the data to report with the log line; the drop is counted in `laraplate_edge_dropped_samples_total{reason="rejected_invalid"}`. |
| a processor `down`, `WARN` "plugin processor stream ended", derived signals `bad` and then the derived devices dead | the processor's plugin died, restarts or closed the stream; the machine data is not affected | look at the plugin's `state`, `restarts` and stderr lines. The agent opens the stream again once the plugin is back and sends it the current state of the observed devices first; derived devices that died are born again, and a plugin deriving from that state sends its derived values again at once. |
| a processor `down` after a plugin restart, `WARN` "plugin refused the configuration after a restart, the processor stays down" | the plugin refused the processor's section when the agent configured it again (a `secret://` value it rejects, for instance) | fix the value and apply a document; a plugin restart does not roll back the document |
| a processor's `refused` grows, `WARN` "plugin processor sample refused: ..." with `device` and `signal` | the plugin sends a device it did not declare, an undeclared signal, or a value of another kind than the signal's `type`; logged once per reason, device and signal | declare the device and signal in `processors[].devices` with the `type` the plugin sends, or fix the plugin. Refused samples never reach an output. |
| a processor's `dropped` grows | the plugin reads the copies more slowly than the observed devices produce them (or not at all, when it hangs), and the queue of 1,000 records was full | the machine data is not affected; observe fewer devices, or fix the plugin's speed. After an outage the count also includes copies superseded by the state at the next opening, which is not a loss. |
| the apply refused naming the error (first apply), or a plugin `down` with `last_error` (restart after it was up): `... socket path too long: N bytes, the platform allows at most 107 ...` | the plugin's socket under an explicit `run_dir` (`run_dir/plugins/<id>/`) does not fit the Unix limit, because `run_dir` is deep. Without `run_dir` the agent falls back on its own to a short directory under the temporary one. | use a shorter absolute `run_dir` (for example `/run/laraplate-edge`) and restart the agent (at the first apply, apply again; a plugin that was up and restarts is retried with backoff) |
| the apply refused naming the error (first apply), or a plugin `down` with `last_error` (restart after it was up): `plugin socket directory <path> is too long for a Unix socket ...: set a short absolute run_dir in the bootstrap` | there is no `run_dir`, `data_dir` is too deep for the socket limit, and so is the fallback under both the system temporary directory and `/tmp` | set a short absolute `run_dir` (for example `/run/laraplate-edge`) and restart the agent (at the first apply, apply again; a plugin that was up and restarts is retried with backoff) |
| the apply refused naming the error (first apply), or a plugin `down` with `last_error` (restart after it was up): `plugin socket directory <temp>/laraplate-edge-<hash> is a symbolic link` (or `has mode ..., want 0700`, `is not owned by the agent's user`, `is not a directory`) | `data_dir` is too deep for the socket limit, so the agent uses its fallback directory under the system temporary directory (or `/tmp` when that one is too deep), and that path already exists without being a directory private to the agent's user: another user or a stale copy holds it | remove that path if nothing of yours uses it, or set a short absolute `run_dir` (a plugin that was up and restarts: the agent retries the start with backoff, after the fix; at the first apply, fix and apply again) |
| `WARN` "provider: the backend answered again the configuration version last attempted and not applied, instead of 304; polling less often until it changes" with `version`, `outcome` and `applied_version` | the backend's active configuration for this agent is the version the agent last attempted and rejected or rolled back, for example one older than the one it runs (the backend ignores `?version=`) | publish a new version, newer than `applied_version`. Meanwhile the agent keeps running the applied one and polls less often, doubling the interval up to 30 minutes (or `poll_seconds`, when it is longer); it picks up a new version at its next poll. |
| `/readyz` `503` "input ... is failed" | an input could not start again during a rollback | see its `last_error`; it is retried only when a new document is applied |
| `WARN` "supervisor: an abandoned start of the input has not returned; starting the input again anyway" | an input's start did not finish within the start timeout (30 seconds), and the next start of the same id (a rollback restoring it, or a later document) waited one more start timeout for the abandoned start to return and close its connection; it did not | the driver's start hangs: report it with the log. The input is started anyway, and later starts of it no longer wait for that start (`still_running` counts the starts left running); a driver holding an exclusive resource (a serial port) may then fail to open it: after a rollback the input is then `failed` until a new document is applied, and a new document is rolled back |
| start fails with `data_dir ... has format N, newer than this agent supports` | the data directory was written by a newer agent | run the newer agent; an older one never rewrites a newer layout |
| `ERROR` "buffer: corrupt record inside a segment, dropped the rest of the segment" (or "... inside an evicted segment ..."), `corrupt_records` grows | a record of the output buffer failed its checksum or could not be read back: a disk fault, bit rot, a file changed by hand. It is found at start or while the agent runs. | nothing for the agent: it drops the rest of that segment (at most 16 MiB of that queue), counts it and keeps sending; the log line names the queue, the segment and the offset, never a value. The gap has no loss marker (the protocol has no reason for it), so the backend does not see it: check the disk (kernel log, SMART, file system). |
| `ERROR` "a device event was dropped, without a loss marker; the backend will not see it" with `kind`, `device`, `size` and `limit` | a `birth` or `death` was dropped by the output. With a `size` above the `limit` its message is larger than `batch.max_body`, or than the size limit the broker announced. Otherwise the destination refused the batch that carried it (the log line beside this one says why). With `reason` `buffer_full` instead of a size, the full buffer had dropped it | a `birth` that is too large is dropped again at every start and reconnection: raise the size limit of the broker above it (about 70 bytes per signal, more with long names) or `batch.max_body`, or split the device into smaller ones. A lost `birth` or `death` is not repeated by itself: the next one of the device sets its state again. |
| `WARN` "a device death was dropped; the backend will not see it" | a `death` was lost with a full buffer; a `birth` or `death` is not a sample, so no loss marker counts it | nothing: the next `death` or `birth` of the device sets its state again. Look at the drop that caused it. |
| `WARN` "transform: runtime error, the sample is sent bad", `transform_errors` grows | a step of the logged device, signal and `step` cannot compute a sample; `error` says why: `no mapping for the value` (`map`), `no match` or `capture cannot be converted` (`regex_extract`), `invalid BCD digit` or `negative value is not BCD` (`bcd`), `result is not finite` (`scale`, `offset`), `count cannot be saved` (`edge_counter`) | the samples go on, sent `bad`. Record what the machine sends with `probe --record`, fix the chain (a missing `map` key or a `default`, the pattern) and check it with `config test` before publishing it. |
| `ERROR` "transform: the state file cannot be read and was renamed aside; edge counters start from 0" | `inputs/{id}/transform-state.json` was truncated, corrupt or of another version | nothing for the agent: the input runs, its `edge_counter` counts restart from 0 (the backend reads a counter reset). Keep the `transform-state.json.corrupt-<unix seconds>` file named in the log for the report and check the disk. |
| `ERROR` "transform: the state file cannot be written; dropped counters stay in it until the next count" | the state file could not be rewritten at start without the counts no chain uses any more | check the permissions and the free space of `data_dir/inputs/{id}`; the next count writes the file again. Until then, a restart with the old chain back could resume its old count. |
| `WARN` "supervisor: cannot remove the transform state of an input not in the configuration" | the directory `data_dir/inputs/{id}` of an input the applied document does not have could not be removed (`error` names it) | check the permissions of `data_dir/inputs`; the next applied document, or the next start, tries again. Until then, an input of that id added back would resume its old counts. |
| `WARN` "supervisor: cannot remove the transform state of an input restarted by a rollback" | a rollback restarted an input the failed document did not have (a rename rolled back), and its directory `data_dir/inputs/{id}` could not be removed (`error` names it) | check the permissions of `data_dir/inputs`; the input then resumes its old counts, which the backend may read as parts produced after the failed attempt counted the same signal under the new id |

**A corrupt state file.** The small state files of `data_dir` are written atomically, so a crash never
leaves one half written; a disk fault or a hand edit can. An input's `transform-state.json` is moved
aside by the agent itself (see the table above). An output whose state file does not load does not
start: the document that starts it is `rolled_back` (at start nothing runs and `/readyz` answers
`503`), with an error naming the output and the file. Stop the agent, move the file aside (keep it for
the report), start again:

| Error in the outcome or the log | File to move aside | What is lost |
|---|---|---|
| `outputs.N: output: parse inflight: ...`, `output: inflight ...` | `outputs/{id}/inflight` | `source_seq` restarts at 0 and the batch in flight is sealed again under a new `message_id`: if the backend had accepted it, its samples are stored twice. The backend raises no gap for a lower `source_seq`, and its gap check stays blind until the new numbering passes the old one. |
| `outputs.N: buffer: parse losses: ...`, `buffer: losses ...` | `outputs/{id}/losses` | the pending loss markers: the backend never hears of those drops |
| `outputs.N: buffer: parse acked: ...`, `buffer: acked has version ...` | `outputs/{id}/acked` | the confirmed positions: every record still in the queues is sent again under new message ids, so the samples already delivered are stored twice |
| `outputs.N: buffer: critical queue: ... segment_size ...` (or `bulk`) | `outputs/{id}/critical/segment_size` (or `bulk/`) | nothing in this build: every queue was created with 16 MiB segments, the size written again |
| `ERROR` "provider: cannot read the last valid configuration" with `config: ... last valid document ...` | `config/last-valid.json` | the offline start: the agent runs nothing until the provider brings a document (the `file` provider at once, `laraplate` at its first answer), which writes the file again |
| `WARN` "provider: cannot read the provider state ..." with `laraplate-state.json is corrupt` | `config/laraplate-state.json` (optional: the agent already goes on without it and rewrites it at the next report) | the undelivered configuration reports and the last attempted version: a rejected or rolled back version may be attempted, and reported, once more |

## Running the end-to-end test

The end-to-end test builds the binary and runs it as a subprocess against a fake Laraplate that validates
every envelope against the backend's `laraplate-machine-1.schema.json` (Unix only):

```bash
go test -tags e2e -race ./internal/e2e
```

It covers a network cut (`503`, then dropped connections, across several backoff steps), two `kill -9`
with restarts on the same `data_dir` (a batch held unanswered, and a batch accepted whose answer never
left), the `laraplate` provider applying version 1, then version 2, reporting both and polling with
`304` afterwards, and a run with transform chains (`map` on `state`, `scale` and `deadband` on
`press_force`), whose samples are checked against companion points without a chain and whose births
announce the chains' data types. It checks that `source_seq` has no gap and is never reused, that every
resend is byte-identical, that the simulated counters arrive as 0, 1, 2, ... with nothing lost or
repeated, and that the four status endpoints answer. A separate run has a `modbus` input read the Modbus TCP server
of the Go library, started by the test: it checks the decoded values (a `float32` in byte order `CDAB`, a
negative `int16`, a string, a coil, a unit override, a transform chain), the births, that no write is ever
sent, the death of both devices after the death tolerance when the server stops, `connected` and
`read_errors` in `/status` and the metrics, and the births and data again when the server is back. A third run has an `opcua` input read the OPC UA
server of the Go library, behind a TCP proxy that simulates the loss of the network, over `Basic256Sha256`
`SignAndEncrypt`: it runs the built binary's `opcua trust` first (a wrong `--thumbprint` trusts nothing, the right one stores the
certificate), then checks the births, a subscribed value, a polled one and a value changed on the server, the death of both devices after
the death tolerance when the proxy drops the connection and refuses the next ones, the births and data again
once it accepts (the session and the subscription created anew), and that no log line holds the endpoint or a
sample value. A fourth run builds the SDK's `simulated-counter` and runs it as a plugin pinned by `plugin hash`: it checks that its data reaches the backend, that killing the plugin process gives a `bad` sample, a restart and data again (`/status` and the metrics follow), and that a new document with a wrong binary hash is `rejected` while the previous one keeps delivering. A fifth run builds the SDK's `simulated-counter`, `line-state` and `jsonl` and runs them as an input, a processor and an output: it checks that machine and derived samples land in the `jsonl` file, that killing `jsonl` loses nothing, that the `.suspend` file puts the output in `suspended_auth` and that removing it with a `SIGHUP` resumes delivery, that killing `line-state` while its binary is away leaves machine data flowing, sends the derived signal `bad` and then the derived device dead, and that the derived data comes back once the plugin restarts. At the end the file must hold every `source_seq` once, no loss marker, every machine sample (the counter in steps of 1) and only derived values equal to the machine value of the same instant. A sixth run (Linux only) has a `serial` input read a pseudo-terminal: a scanned serial followed by two measurements reaches the backend as two samples with `context.serial`, and a second input with a `requests` command writes it to the port and turns the answer into a sample. It is not part of `go test ./...`; CI runs it in
its own job on Linux amd64.

## Running against a local Laraplate

Optional, by hand, with Laraplate and its MES module running on `http://127.0.0.1:8000`:

1. Seed the MES module (`MESDatabaseSeeder` creates the `api` role `mes-machine-agent`) and turn on
   Core's `expose_api` setting.
2. Create a service account (a user marked as service account) in the Core user resource and give it
   the `api` role `mes-machine-agent`.
3. Create a machine source with transport `http` and normalizer `canonical`, linked to that account.
4. On the service account's user page, issue an API token with the role's three abilities and
   `allowed_cidrs` that include `127.0.0.1`. It is shown once.
5. `export LARAPLATE_EDGE_TOKEN=<token>` and run `examples/simulated` as in the quick start. To try the
   `laraplate` provider instead, publish the document of `examples/simulated/config.yaml` as JSON on the
   source page, with the scenario inline (`connection.scenario`) or `scenario_file` as an absolute path,
   and point a bootstrap with `provider: laraplate` at `http://127.0.0.1:8000`.
6. Check `laraplate-edge status` and the source's messages and agent reports in Laraplate.
