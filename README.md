<p>&nbsp;</p>
<p align="center">
	<a href="https://github.com/getlaraplate" target="_blank">
		<img src="https://raw.githubusercontent.com/getlaraplate/brand/main/logos/blueprint/edge.svg" width="160" alt="LaraEdge" />
    </a>
</p>
<p>&nbsp;</p>

# laraplate-edge

> ⚠️ **Caution**: This project is a **work in progress**. **Don't use this in production or use at your own risk**—no guarantees are provided... or better yet, collaborate with me to create the definitive Laravel boilerplate; that's the right place to introduce your ideas. Let me know your ideas...

Shop-floor edge agent for the Laraplate MES. It reads machines, probes, operator terminals and
measurement files, and delivers their samples to Laraplate over the `laraplate-machine/1` protocol
(HTTP or MQTT) without losing data across network outages, restarts or power loss.

The agent core is built: the `simulated`, `modbus` (TCP, RTU, RTU over TCP) and `opcua` (subscribe or poll, signed and
encrypted sessions with explicitly trusted server certificates), `mqtt` (JSON and plain payloads over MQTT 3.1.1, TCP or
TLS), `file` (CSV and Q-DAS measurement reports) and `serial` (gauges, multiplexers and barcode readers on a serial port) input drivers, the
`laraplate-http` and `laraplate-mqtt` (MQTT 5 broker) outputs, a durable disk buffer per output with loss markers, versioned configuration from a local file or from Laraplate, a
local status endpoint with Prometheus metrics, JSON logs and the systemd watchdog. The level-1
transforms of points are built too, with `probe` and `config test` to try them offline. Derived
signals and packages come with later plans. The design lives in the
Laraplate stack: `docs/superpowers/specs/2026-10-12-laraplate-edge-agent-design.md`.

Input drivers, processors and outputs can also run as external **plugins**, separate processes built on the
plugin SDK (`laraedge-sdk`): the agent pins each one by the SHA-256 of its binary and manifest, supervises and
restarts it, and reports it in `/status` and the metrics. A processor derives signals on devices of its own
from copies of the machine data, which it can never change, drop or delay; a plugin output gets the same disk
buffer and delivery guarantees as the built-in outputs. See [Plugins in the configuration](docs/CONFIGURATION.md#plugins),
[Running plugins](docs/USAGE.md#running-plugins) and the demos in `examples/simulated-counter` (an input) and
`examples/plugin-line` (an input, a processor and an output).

- [docs/USAGE.md](docs/USAGE.md): build, run, bootstrap file, signals, `probe` and `config test`, plugins, status
  endpoint and metrics, logs, systemd, troubleshooting.
- [docs/CONFIGURATION.md](docs/CONFIGURATION.md): the configuration document, the transforms, the buffer
  and the known limits of this build.

## Download

Every version tag publishes a [GitHub Release](https://github.com/getlaraplate/laraedge/releases) with the binary for
Linux amd64, arm64 and armv7 (`.tar.gz`) and Windows amd64 (`.zip`), a `SHA256SUMS` file and the version's changelog.
Versions `0.x` are pre-releases. Check an archive with `sha256sum -c SHA256SUMS --ignore-missing`.

## Build and run

Requires Go 1.27 or newer. The agent is one static binary (no CGO).

```bash
go build -o laraplate-edge ./cmd/laraplate-edge
./laraplate-edge version
cd examples/simulated && LARAPLATE_EDGE_TOKEN=... ../../laraplate-edge run --bootstrap bootstrap.yaml
```

Commands: `run --bootstrap <path>`, `config validate <file>`, `config test <file> --input <samples.jsonl>`,
`probe <input>`, `browse <input>`, `opcua trust <input>`, `plugin hash <dir>`, `status [--listen addr]`, `version`.

Tests:

```bash
gofmt -l .                              # must print nothing
go vet ./...
go test -race ./...
GOARCH=386 go test ./...                # 32-bit, the stand-in for linux/armv7
go test -tags e2e -race ./internal/e2e   # end to end with the built binary (Unix)
```

CI runs all of them (the end-to-end test on Linux amd64).

## License

laraplate-edge is open-source software licensed under the [GNU AGPL v3](https://www.gnu.org/licenses/agpl-3.0.html).
The plugin SDK and protobuf definitions are licensed separately under Apache-2.0 in `laraplate-edge-sdk`.

Copyright (c) 2026 Marco P. The full licence text is in [LICENSE](LICENSE).
