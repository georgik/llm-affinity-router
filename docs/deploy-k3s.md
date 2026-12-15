# Deploying llm-affinity-router to k3s

This guide walks through running the router as a container in a [k3s](https://k3s.io)
cluster. Example manifests live in [`deploy/`](../deploy); the container build
definition is the [`Containerfile`](../Containerfile) at the repo root.

> **Backends must be plain HTTP.** The router speaks HTTP/1.1 to its backends and
> has no TLS client. If a backend only speaks HTTPS, put a TLS-terminating proxy
> (e.g. an ingress or a small reverse proxy) in front of it and point the router at
> that proxy's HTTP endpoint.

## 0. Prerequisites

- A running k3s cluster and `kubectl` pointed at it (`kubectl config current-context`).
- A container image build tool: `podman` (or `docker`).
- A container registry your cluster can pull from. This guide uses a **local
  registry** (`localhost:5000`) to keep the example self-contained; substitute
  GHCR / Docker Hub / your own registry if you prefer.
- Your LLM backends reachable from the cluster (in-cluster Service DNS names or
  host:port).

## 1. Build the image

From the repo root:

```bash
podman build -t localhost:5000/llm-affinity-router:latest .
```

The `Containerfile` is a two-stage build: a `rust:1-slim` stage compiles the
release binary, and a `debian:stable-slim` stage carries only the binary, running
as a non-root user (uid 1000). A `.containerignore` keeps `target/` and `.git/`
out of the build context.

## 2. Run a local registry (skip if using a real registry)

If you don't already have one, run a registry on the k3s node:

```bash
podman run -d --name registry --restart=always \
  -p 127.0.0.1:5000:5000 docker.io/library/registry:2
```

k3s uses **containerd**, which by default will not pull from an insecure
(`http://`) registry. Teach containerd to trust `localhost:5000` by creating a
mirror config and restarting k3s:

```bash
sudo mkdir -p /etc/rancher/k3s
sudo tee /etc/rancher/k3s/registries.yaml <<'EOF'
mirrors:
  "localhost:5000":
    endpoint:
      - "http://localhost:5000"
EOF
sudo systemctl restart k3s
```

> The path above assumes a standard k3s install. Adjust if your config lives
> elsewhere. On a multi-node cluster, apply the same `registries.yaml` to every
> node that will pull the image.

Then push the image:

```bash
podman push localhost:5000/llm-affinity-router:latest
```

## 3. Edit the manifests

The three files in [`deploy/`](../deploy) are ready to apply as-is for a quick
test, but you should edit them for your setup:

- **`configmap.yaml`** — the router's `router.toml`. Set each `[[backend]]` to a
  real backend URL. In-cluster Service DNS looks like
  `http://<service>.<namespace>.svc.cluster.local:<port>`.
- **`deployment.yaml`** — set `image:` to the registry/tag your cluster pulls from,
  and review the `resources` block. The probes hit `/health`.
- **`service.yaml`** — `NodePort` exposes the router on every node's IP. Change
  `nodePort` if 30890 is taken, or switch to `ClusterIP` and front it with an
  ingress.

Optionally uncomment the `namespace:` lines in each file to install into a
dedicated namespace (and create it first: `kubectl create namespace llm-router`).

## 4. Apply

```bash
kubectl apply -f deploy/configmap.yaml
kubectl apply -f deploy/deployment.yaml
kubectl apply -f deploy/service.yaml
```

## 5. Verify

```bash
# Pod is running and ready:
kubectl get pods -l app=llm-affinity-router

# The router is listening and reports its backends:
kubectl port-forward svc/llm-affinity-router 30890:30890 &
curl -s http://127.0.0.1:30890/health          # 200 when >=1 backend is healthy
curl -s http://127.0.0.1:30890/router/status   # JSON: backends, scores, sessions
```

`/router/status` is the quickest way to confirm placement: each backend row shows
`healthy`, `metrics` (whether a structured `/metrics` was polled), `optimistic`
(healthy-without-metrics fallback), `score`, and `pinned_sessions`.

A quick end-to-end routing check:

```bash
curl -s http://127.0.0.1:30890/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'x-session-id: smoke-test' \
  -d '{"model":"<your-model>","messages":[{"role":"user","content":"Say OK"}],"max_tokens":8}' \
  -D - -o /dev/null | grep -i x-affinity-router-backend
```

The `x-affinity-router-backend` response header names the backend that served the
request.

## Configuration reference

The router reads everything from the `router.toml` mounted by the ConfigMap (or
from CLI flags, which override the file). Keys:

| Key | Default | Meaning |
| --- | --- | --- |
| `bind_addr` | `0.0.0.0` | Interface to listen on. |
| `bind_port` | `30890` | Port to serve on. |
| `metrics_interval_secs` | `2` | How often the background poller refreshes scores/health. |
| `max_sessions` | `4096` | Cap on tracked session pins (FIFO-evicted). |
| `stale_after_secs` | `60` | A session idle longer than this is re-placed by load. |
| `switch_on_congestion` | `true` | Re-pin sessions off congested backends. |
| `[[backend]]` | — | `name` + `url`; at least one required. |

See the [main README](../README.md) for the routing behaviour these settings tune.

## Operational notes

- **Probes.** Both liveness and readiness use `GET /health`, which returns 200 when
  at least one backend is healthy. A backend that never answers a structured
  `/metrics` is treated as *optimistically healthy* (see the README), so the router
  stays up even in front of backends that expose no metrics endpoint.
- **Scaling.** The router keeps session pins in memory, so running multiple replicas
  splits the session table per pod (each replica only sees the sessions routed to
  it). For strict fleet-wide affinity run a single replica, or put a sticky layer in
  front. A single replica is plenty for most on-prem fleets.
- **Security.** The container runs as uid 1000, read-only root filesystem, all
  capabilities dropped, no privilege escalation. It writes nothing to disk (logs go
  to stdout).
- **Logs.** `RUST_LOG` controls verbosity (default `info`); logs go to stdout and
  are collected by the cluster's normal log pipeline.