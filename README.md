<img src="assets/icon.svg" width="64" height="64" alt="">

# HubSync

Hub-and-spoke PostgreSQL sync engine in Go: store-and-forward row replication over HTTPS between one hub and many spokes, with commit-ordered batches and idempotent apply.

- Spec: [docs/spec.md](docs/spec.md)
- Agent rules: [AGENTS.md](AGENTS.md)

## Quick start

```
make build
./bin/hubsync --help
make test
```