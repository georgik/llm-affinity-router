# llm-affinity-router

Session-aware HTTP router for on-prem LLM servers.

Most load balancers in front of LLM servers round-robin requests. That's wrong for agentic
workloads: a conversation's KV cache lives on one server, so bouncing requests between instances
throws away the prefix cache and pays a full re-prefill on every turn. `llm-affinity-router` makes
a routing decision **per request** and keeps each session on one backend for its lifetime — while
still spreading *new* sessions across the fleet by load.

It speaks the standard chat-completions API, so it sits in front of any LLM server that exposes
one — no client changes required.

## What it does

- **Session affinity** — a request that names its conversation is pinned to one backend, so the
  backend's KV/conversation checkpoints stay warm. The router reads a session id from a set of
  common session-identifier headers (the recognized list is defined in `SESSION_HEADERS` in the
  source) or a `session_id` / `prompt_cache_key` field in the JSON body. Measured on a 2-instance
  fleet: sticky TTFT ~1.05 s vs ~1.74 s round-robin.
- **Load spread** — a *new* session (or a session-less request) goes to the least-loaded backend,
  scored from each backend's `/metrics` (active slots, queue depth, KV pressure). Spreading sessions
  measured +47% per-session throughput vs pinning everything on one instance.
- **Congestion switch** — a pinned session is re-pinned off a congested backend (all slots busy or a
  queue forming) onto one with headroom. Better to lose some cache warmth than to stall behind a
  busy card's queue.
- **Staleness re-placement** — if a session has been silent longer than `stale_after_secs`
  (default 60 s), its KV cache is likely cold anyway, so it's re-placed by load.
- **Failover** — if the chosen backend is unreachable, the request is retried on another healthy
  backend and the session re-pinned there. The cost is one full re-prefill; the alternative is
  dropping the request.

The router also serves its own endpoints:

- `GET /health` — 200 when at least one backend is healthy (k8s-probe friendly).
- `GET /router/status` — JSON: backends, per-backend scores, session count.

Every routed response carries an `x-affinity-router-backend` response header naming the backend that
served it — handy for validating placement.

## Build

```bash
cargo build --release
# binary: target/release/llm-affinity-router
```

## Usage

```bash
# Quick start — backends as name=url, repeatable:
llm-affinity-router \
  --backend server-a=http://127.0.0.1:8080 \
  --backend server-b=http://127.0.0.1:8081 \
  --bind-port 30890

# Or via TOML (CLI flags override the file):
llm-affinity-router --config router.toml
```

```toml
# router.toml
bind_addr = "0.0.0.0"
bind_port = 30890
metrics_interval_secs = 2      # background poller: refresh scores + health
max_sessions = 4096
stale_after_secs = 60          # idle longer → cache assumed cold → re-place by load
switch_on_congestion = true    # re-pin sessions off congested backends

[[backend]]
name = "server-a"
url  = "http://127.0.0.1:8080"

[[backend]]
name = "server-b"
url  = "http://127.0.0.1:8081"
```

Point any chat-completions client at the router's port and it just works — session identity is
picked up automatically from the headers/body fields above.

## Backend-agnostic by design

Load scoring reads a structured `/metrics` JSON when a backend exposes one — but that's an
enhancement, not a requirement. A backend that exposes no such endpoint is treated as
*optimistically healthy* with load score 0: session affinity, congestion handling and failover all
still apply, and load spread degrades gracefully to pin tie-breaks. A backend that *was* healthy and
stops answering `/metrics` still goes unhealthy after the freshness window, so a dead backend is
never masked. `/router/status` reports `metrics` and `optimistic` per backend so you can see which
mode each backend is in.

## Implementation notes

- Speaks HTTP/1.1 directly (hyper); no reverse-proxy dependency.
- Request bodies are buffered up to 64 MiB (LLM request bodies are JSON; anything beyond that is
  refused rather than buffered without bound).
- Hop-by-hop headers are stripped between hops.
- A background poller keeps `/metrics`-derived scores and backend health fresh; a backend whose
  last successful poll is older than 15 s is treated as down.
- Session-less requests are scored with an idle epsilon: when both backends look idle, a pin
  tie-break decides instead of polling-lag noise.
- Logging via `RUST_LOG` (default level `info`).

## Limitations

- **HTTP only — no TLS.** The router speaks plain HTTP/1.1 on both legs: clients
  connect to it over HTTP, and it forwards to backends over HTTP (it has no TLS
  client). Two consequences:
  - **Keep it on a trusted network.** Traffic is unencrypted end to end, so the
    router is intended for localhost / LAN / cluster-internal use. Do not expose
    it on an untrusted network without terminating TLS in front of it (an ingress
    or a reverse proxy such as the `proxy`-style bridge in front of it).
  - **HTTPS-only backends need a shim.** If a backend only speaks HTTPS, put a
    TLS-terminating proxy in front of it and point the router at that proxy's HTTP
    endpoint.
- **Session pins are in-memory and per-replica.** The session→backend table lives in
  each replica's memory and is not shared or persisted. Running multiple replicas
  splits the table (each replica only sees the sessions routed to it), and a restart
  drops all pins — sessions are simply re-placed on their next request. Pins are a
  routing hint, not durable state; run a single replica for strict fleet-wide
  affinity.

## Deploying

Run it as a container in a Kubernetes / k3s cluster: see
**[docs/deploy-k3s.md](docs/deploy-k3s.md)** for the container build, example
manifests (`deploy/`), registry setup, probes, and operational notes.

## License

MIT