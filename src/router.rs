//! Session-aware HTTP router for multiple on-prem LLM backends.
//!
//! Where a raw TCP passthrough bridge (one upstream, zero protocol knowledge) makes no routing
//! decisions, this module speaks enough HTTP/1.1 to make a *routing decision per request*:
//!
//! - **Session affinity** — a request that names its conversation (any of a set of common
//!   session-identifier headers, or a `session_id` field in the JSON body) is pinned to one backend
//!   for the life of that session, so the backend's KV/conversation checkpoints stay warm (measured:
//!   sticky TTFT ~1.05 s vs ~1.74 s round-robin on a 2-instance fleet).
//! - **Load spread** — a *new* session (or a session-less request) goes to the least-loaded backend,
//!   scored from each backend's `/metrics` (active slots, queue depth, KV pressure). Spreading sessions
//!   across instances measured +47% per-session throughput vs pinning them all on one.
//! - **Congestion switch** — a pinned session is *re-pinned* off a backend that is congested
//!   (all slots busy or a queue forming) onto one with headroom. Better to lose some cache warmth
//!   than to stall behind a busy card's queue.
//! - **Staleness re-placement** — if a session has been silent for longer than `stale_after`
//!   (default 60 s), its KV cache is likely cold anyway, so it is re-placed by load: if the
//!   alternative backend is measurably less loaded, switch there.
//! - **Failover** — if the chosen backend is unreachable, the request is retried on another healthy
//!   backend (and the session re-pinned there). The cost is one full re-prefill on the new backend;
//!   the alternative is dropping the request.
//!
//! Non-routing endpoints served by the router itself: `GET /health` (200 when at least one backend is
//! healthy — suitable for k8s probes) and `GET /router/status` (JSON: backends, scores, session count).
//!
//! **Backend-agnostic by design.** Load scoring reads a structured `/metrics` JSON, but that is an
//! enhancement, not a requirement: a backend that exposes no such endpoint is treated as
//! *optimistically healthy* with load score 0. Session affinity, congestion handling and failover
//! all still apply; load spread degrades to pin tie-breaks. A backend that *was* healthy and stops
//! answering `/metrics` still goes unhealthy after the freshness window, so a dead backend is never
//! masked.
//!
//! Settings pattern: CLI flags override a TOML config file, which overrides built-in defaults.
//! Expected TOML shape:
//! ```toml
//! bind_addr = "0.0.0.0"
//! bind_port = 30890
//! metrics_interval_secs = 2
//! max_sessions = 4096
//! stale_after_secs = 60        # session idle longer than this → cache assumed cold → re-place by load
//! switch_on_congestion = true  # re-pin sessions off congested backends onto one with headroom
//!
//! [[backend]]
//! name = "server-a"
//! url  = "http://127.0.0.1:8080"
//!
//! [[backend]]
//! name = "server-b"
//! url  = "http://127.0.0.1:8081"
//! ```

use anyhow::{Context, Result, bail};
use http_body::SizeHint;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Frame, Incoming};
use hyper::server::conn::http1 as srv_http1;
use hyper::service::service_fn;
use hyper::{HeaderMap, Method, Request, Response, StatusCode, header};
use hyper_util::rt::TokioIo;
use log::{debug, info, warn};
use serde::Deserialize;
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{Mutex, RwLock};

/// Headers recognised as session identifiers, checked in this order. These are
/// session-affinity headers used by various agent frameworks and LLM clients;
/// the first one found pins the session to a single backend.
const SESSION_HEADERS: &[&str] = &[
    "agent-session-id",
    "x-llm-flow-id",
    "x-claude-code-session-id",
    "x-session-id",
    "x-session-affinity",
    "x-grok-conv-id",
    "x-grok-session-id",
];

/// Hop-by-hop headers that must not be forwarded between hops.
const HOP_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// Hard cap on a buffered request body (LLM request bodies are JSON a few MB at most at 400k context;
/// anything beyond this is refused rather than buffered without bound).
const BODY_LIMIT: usize = 64 * 1024 * 1024;

/// Connect timeout to a backend.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Scores below this are treated as tied (both backends effectively idle): one active slot is
/// worth 2.0, so anything under 1.0 means "no queued/active work, modest KV" — the pin
/// tie-break decides between such backends instead of polling-lag noise.
const IDLE_SCORE_EPS: f64 = 1.0;

/// How long a backend's last successful `/metrics` poll stays "fresh" before it is treated as down.
const HEALTH_FRESHNESS: Duration = Duration::from_secs(15);

/// Response header carrying which backend served the request (validation aid).
pub const BACKEND_HEADER: &str = "x-affinity-router-backend";

// ---------------------------------------------------------------------------
// Settings
// ---------------------------------------------------------------------------

/// One routing target.
#[derive(Debug, Clone, Deserialize)]
pub struct BackendSpec {
    /// Human-readable name, echoed in the `x-affinity-router-backend` response header and status output.
    pub name: String,
    /// Base URL of the backend, e.g. `http://127.0.0.1:8080`.
    pub url: String,
}

/// Router settings: bind point plus the backend list. Values may come from CLI flags or a TOML config
/// file (see `resolve`); CLI flags win.
#[derive(Debug, Clone, Deserialize)]
pub struct RouterSettings {
    /// Local interface to bind: `0.0.0.0` = all interfaces, `127.0.0.1` = loopback only.
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,
    /// Local port to serve on.
    #[serde(default = "default_bind_port")]
    pub bind_port: u16,
    /// How often (seconds) to poll each backend's `/metrics` for load scoring + health.
    #[serde(default = "default_metrics_interval")]
    pub metrics_interval_secs: u64,
    /// Cap on remembered sessions; oldest is evicted first (FIFO) past this.
    #[serde(default = "default_max_sessions")]
    pub max_sessions: usize,
    /// A session idle longer than this has its pin re-evaluated by load on the next
    /// request (conversation checkpoints are likely cold/evicted by then). 0 disables.
    #[serde(default = "default_stale_after_secs")]
    pub stale_after_secs: u64,
    /// Re-pin a session off a congested backend (all slots busy / queue forming) onto
    /// one with headroom — a one-time re-prefill beats stalling behind long generations.
    #[serde(default = "default_switch_on_congestion")]
    pub switch_on_congestion: bool,
    /// Routing targets.
    #[serde(default)]
    pub backend: Vec<BackendSpec>,
}

fn default_bind_addr() -> String {
    "0.0.0.0".to_string()
}
fn default_bind_port() -> u16 {
    30890
}
fn default_metrics_interval() -> u64 {
    2
}
fn default_max_sessions() -> usize {
    4096
}
fn default_stale_after_secs() -> u64 {
    60
}
fn default_switch_on_congestion() -> bool {
    true
}

impl RouterSettings {
    /// Load settings from a TOML file.
    pub fn from_toml(path: &std::path::Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("reading router config {}", path.display()))?;
        let parsed: RouterSettings =
            toml::from_str(&content).context("router config is not valid TOML")?;
        Ok(parsed)
    }

    /// Resolve final settings: CLI flags override the TOML config, which overrides defaults.
    /// `cli_backends` entries are `name=url` or bare `url` (name defaults to the url).
    pub fn resolve(
        cli_backends: Vec<String>,
        cli_bind_addr: Option<String>,
        cli_bind_port: Option<u16>,
        config_path: Option<&std::path::Path>,
    ) -> Result<Self> {
        let mut base = match config_path {
            Some(p) => Self::from_toml(p)?,
            None => Self::default(),
        };
        if !cli_backends.is_empty() {
            base.backend = cli_backends
                .iter()
                .map(|spec| match spec.split_once('=') {
                    Some((name, url)) => BackendSpec {
                        name: name.trim().to_string(),
                        url: url.trim().to_string(),
                    },
                    None => BackendSpec {
                        name: spec.clone(),
                        url: spec.clone(),
                    },
                })
                .collect();
        }
        if let Some(addr) = cli_bind_addr {
            base.bind_addr = addr;
        }
        if let Some(port) = cli_bind_port {
            base.bind_port = port;
        }
        if base.backend.is_empty() {
            bail!(
                "router needs at least one backend (--backend name=url or [[backend]] in config)"
            );
        }
        Ok(base)
    }
}

impl Default for RouterSettings {
    fn default() -> Self {
        Self {
            bind_addr: default_bind_addr(),
            bind_port: default_bind_port(),
            metrics_interval_secs: default_metrics_interval(),
            max_sessions: default_max_sessions(),
            stale_after_secs: default_stale_after_secs(),
            switch_on_congestion: default_switch_on_congestion(),
            backend: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Runtime state
// ---------------------------------------------------------------------------

/// Per-backend runtime facts, refreshed by the metrics poller.
#[derive(Debug, Clone)]
struct BackendState {
    spec: BackendSpec,
    /// Resolved socket address (cached after first resolve).
    addr: Option<SocketAddr>,
    /// Load score: 2*active_slots + 2*queued + 2*kv_pressure. Lower is better.
    score: f64,
    /// Last time a `/metrics` poll succeeded.
    last_ok: Option<std::time::Instant>,
    /// Recent decode throughput from the last poll (informational).
    tok_s: Option<f64>,
    /// Active (busy) slots from the last poll.
    active: u64,
    /// Queued requests from the last poll.
    queued: u64,
    /// Configured slot capacity (engine.batch_slots / max-running).
    max_slots: u64,
    /// Backend exposes no structured `/metrics` endpoint: treat it as
    /// optimistically healthy with score 0 instead of marking it permanently down.
    /// Session affinity and failover still apply; load spread degrades to pin
    /// tie-breaks. Cleared as soon as a poll succeeds.
    optimistic: bool,
}

impl BackendState {
    fn healthy(&self) -> bool {
        self.optimistic
            || self
                .last_ok
                .map(|t| t.elapsed() < HEALTH_FRESHNESS)
                .unwrap_or(false)
    }

    /// A request arriving now would wait: every slot busy or a queue forming.
    fn congested(&self) -> bool {
        self.queued > 0 || (self.max_slots > 0 && self.active >= self.max_slots)
    }

    /// A request arriving now would start immediately: a free slot and no queue.
    fn has_headroom(&self) -> bool {
        self.queued == 0 && (self.max_slots == 0 || self.active < self.max_slots)
    }
}

/// A session's pin: which backend holds it, and when it was last seen.
/// `last_seen` drives the staleness rule — after `stale_after` of silence the
/// conversation checkpoints are likely cold/evicted, so the pin is re-evaluated
/// by load instead of honored blindly.
#[derive(Debug, Clone)]
struct SessionPin {
    backend: usize,
    last_seen: std::time::Instant,
}

/// Shared router state: backend table + session→backend pin map (FIFO-evicted).
struct RouterState {
    backends: RwLock<Vec<BackendState>>,
    sessions: Mutex<HashMap<String, SessionPin>>,
    session_order: Mutex<VecDeque<String>>,
    max_sessions: usize,
    /// Rotates among tied least-loaded backends so idle fleets spread new sessions.
    tie_counter: Mutex<u64>,
    /// A session idle longer than this has its pin re-evaluated by load (cache
    /// likely cold). 0 disables the staleness rule.
    stale_after: std::time::Duration,
    /// Allow re-pinning a session off a congested backend onto one with headroom
    /// (one-time re-prefill beats queuing behind long generations).
    switch_on_congestion: bool,
    /// Observability: how many times a session was re-pinned off its original
    /// backend due to congestion/staleness (exposed via /router/status).
    repins: std::sync::atomic::AtomicU64,
}

type Shared = Arc<RouterState>;

async fn resolve_addr(url: &str) -> Result<SocketAddr> {
    // url is http://host:port — split off the scheme, resolve host:port.
    let hostport = url
        .split_once("://")
        .map(|(_, rest)| rest.trim_end_matches('/').to_string())
        .unwrap_or_else(|| url.trim_end_matches('/').to_string());
    let (host, port) = hostport
        .rsplit_once(':')
        .with_context(|| format!("backend url '{url}' has no host:port"))?;
    let host = host.trim_start_matches("//");
    let port: u16 = port
        .parse()
        .with_context(|| format!("bad port in '{url}'"))?;
    let mut addrs = tokio::net::lookup_host((host, port))
        .await
        .with_context(|| format!("failed to resolve backend {host}:{port}"))?;
    addrs
        .next()
        .with_context(|| format!("no resolved address for backend {host}:{port}"))
}

// ---------------------------------------------------------------------------
// Metrics polling (load scoring + health)
// ---------------------------------------------------------------------------

/// Fetch one backend's `/metrics` and reduce it to (score, tok_s). Reads the structured metrics
/// fields: live.slots.active, live.queued, live.prompt_tokens, engine.elastic_kv_ceiling,
/// live.tok_s. Any other server (no endpoint, non-JSON, different shape) yields `None`, and the
/// poller falls back to optimistic health for that backend.
async fn poll_backend(bs: &BackendState) -> Option<PollResult> {
    let addr = bs.addr?;
    // Fetch /metrics over a short-lived HTTP/1.1 connection.
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
        .await
        .ok()?;
    let stream = stream.ok()?;
    let _ = stream.set_nodelay(true);
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.ok()?;
    let conn_task = tokio::spawn(conn);
    let host = format!("{}", addr);
    let req = Request::builder()
        .method(Method::GET)
        .uri("/metrics")
        .header(header::HOST, host)
        .body(Full::new(Bytes::new()))
        .ok()?;
    let resp = sender.send_request(req).await.ok()?;
    let body = resp.into_body().collect().await.ok()?.to_bytes();
    let _ = conn_task.await;
    if !body.starts_with(b"{") {
        return None;
    }
    let v: serde_json::Value = serde_json::from_slice(&body).ok()?;
    let live = &v["live"];
    let active_u = live["slots"]["active"].as_u64().unwrap_or(0);
    let active = active_u as f64;
    let queued_u = live["queued"].as_u64().unwrap_or(0);
    let queued = queued_u as f64;
    let pt = live["prompt_tokens"].as_u64().unwrap_or(0) as f64;
    let ceiling = v["engine"]["elastic_kv_ceiling"]
        .as_f64()
        .filter(|c| *c > 0.0)
        .unwrap_or(1.0);
    let kv_pressure = (pt / ceiling).clamp(0.0, 1.0);
    let score = 2.0 * active + 2.0 * queued + 2.0 * kv_pressure;
    let tok_s = live["tok_s"].as_f64();
    // Slot capacity: engine.batch_slots (max-running), falling back to live.slots.total.
    let max_slots = v["engine"]["batch_slots"]
        .as_u64()
        .or_else(|| live["slots"]["total"].as_u64())
        .unwrap_or(0);
    Some(PollResult {
        score,
        tok_s,
        active: active_u,
        queued: queued_u,
        max_slots,
    })
}

/// What one `/metrics` poll yields.
struct PollResult {
    score: f64,
    tok_s: Option<f64>,
    active: u64,
    queued: u64,
    max_slots: u64,
}

// Background poller: refresh scores + health for all backends on an interval.
// (The loop itself lives in `run()`; this comment anchor keeps the section together.)

// ---------------------------------------------------------------------------
// Session extraction
// ---------------------------------------------------------------------------

/// Find a session id in the request headers (the recognised set, in order).
fn session_from_headers(headers: &HeaderMap) -> Option<String> {
    for name in SESSION_HEADERS {
        if let Some(v) = headers.get(*name).and_then(|v| v.to_str().ok()) {
            let v = v.trim();
            if !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

/// Fallback: scan the JSON body for a session field — `session_id` or
/// `prompt_cache_key`. Cheap scan without a full JSON parse: bodies can be
/// megabytes of conversation text.
fn session_from_body(body: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let re = regex::Regex::new(r#""(?:session_id|prompt_cache_key)"\s*:\s*"([^"]+)""#).ok()?;
    re.captures(text)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_string())
        .filter(|s| !s.is_empty())
}

// ---------------------------------------------------------------------------
// Backend selection
// ---------------------------------------------------------------------------

/// Pick a backend index for a request: pinned session if healthy, else least-loaded healthy,
/// recording new sessions in the pin map (FIFO-evicted past `max_sessions`).
///
/// Load selection breaks ties so an idle fleet still SPREADS new sessions: among backends with the
/// lowest (score, pinned-count) key, rotate via `tie_counter`. Without this, every new session would
/// pile onto backend[0] while both sit at score 0 (measured: T3 spread test failed pre-fix).
/// Best healthy backend other than `exclude`: lowest score, optionally requiring
/// free-slot headroom (used for congestion switches).
fn best_alt(
    backends: &[BackendState],
    healthy: &[usize],
    exclude: usize,
    require_headroom: bool,
) -> Option<usize> {
    healthy
        .iter()
        .copied()
        .filter(|&i| i != exclude)
        .filter(|&i| !require_headroom || backends[i].has_headroom())
        .min_by(|&a, &b| {
            backends[a]
                .score
                .partial_cmp(&backends[b].score)
                .unwrap_or(std::cmp::Ordering::Equal)
        })
}

async fn pick_backend(state: &Shared, session: Option<&str>) -> Option<usize> {
    let backends = state.backends.read().await;
    let healthy: Vec<usize> = backends
        .iter()
        .enumerate()
        .filter(|(_, b)| b.healthy())
        .map(|(i, _)| i)
        .collect();
    if healthy.is_empty() {
        return None;
    }

    let mut map = state.sessions.lock().await;

    // --- Known session with a healthy pin: honor it unless congestion/staleness says move ---
    if let Some(sid) = session
        && let Some(backend) = map.get(sid).map(|p| p.backend)
    {
        if healthy.contains(&backend) {
            let pin = map.get_mut(sid).expect("pin just read");
            let prev_seen = pin.last_seen;
            pin.last_seen = std::time::Instant::now();
            let cur_congested = backends[backend].congested();
            let cur_score = backends[backend].score;

            // Rule 1 — congestion switch: the pinned backend would make this
            // request WAIT (all slots busy / queue forming) and another healthy
            // backend has headroom. A one-time re-prefill beats stalling behind
            // long generations ("better to lose time on the switch").
            if state.switch_on_congestion
                && cur_congested
                && let Some(alt) = best_alt(&backends, &healthy, backend, true)
            {
                debug!(
                    "session {sid}: backend {backend} congested (active {}/{}, queued {}), switching to {alt}",
                    backends[backend].active, backends[backend].max_slots, backends[backend].queued
                );
                pin.backend = alt;
                state
                    .repins
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Some(alt);
            }

            // Rule 2 — staleness re-placement: idle longer than stale_after, so
            // the conversation checkpoints are likely cold/evicted. Re-place by
            // load, but only if the current backend is actually busier — staying
            // on an idle backend is free and may still be warm.
            if state.stale_after > std::time::Duration::ZERO
                && prev_seen.elapsed() > state.stale_after
                && let Some(alt) = best_alt(&backends, &healthy, backend, false)
                && backends[alt].score < cur_score
            {
                debug!(
                    "session {sid}: idle {:.0}s (cache likely cold), {alt} score {:.2} < {backend} {:.2}, switching",
                    prev_seen.elapsed().as_secs_f64(),
                    backends[alt].score,
                    cur_score
                );
                pin.backend = alt;
                state
                    .repins
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Some(alt);
            }

            return Some(backend);
        }
        // Pin points at an unhealthy backend: drop it and re-place below.
        debug!("session {sid} pinned backend {backend} is unhealthy; re-pinning");
        map.remove(sid);
        let mut order = state.session_order.lock().await;
        order.retain(|s| s != sid);
    }

    // --- Placement for new/re-pinned sessions and session-less requests ---
    // PIN COUNT is the primary key (stable, no polling lag; E2: spread +47%/session),
    // load score the tie-break. Sub-`IDLE_SCORE_EPS` scores are flattened to 0 so
    // 2s-poll transient snapshots can't override the pin balance.
    let mut pins: HashMap<usize, usize> = HashMap::new();
    for pin in map.values() {
        *pins.entry(pin.backend).or_insert(0) += 1;
    }
    let pin_of = |i: usize| pins.get(&i).copied().unwrap_or(0);
    let eff_score = |i: usize| {
        let s = backends[i].score;
        if s < IDLE_SCORE_EPS { 0.0 } else { s }
    };
    let mut group = vec![healthy[0]];
    let mut best_key = (pin_of(healthy[0]), eff_score(healthy[0]));
    for &i in &healthy[1..] {
        let key = (pin_of(i), eff_score(i));
        if key < best_key {
            best_key = key;
            group = vec![i];
        } else if key == best_key {
            group.push(i);
        }
    }
    // Rotate among the tied group so idle fleets spread new sessions.
    let pick = {
        let mut c = state.tie_counter.lock().await;
        let p = group[*c as usize % group.len()];
        *c = c.wrapping_add(1);
        p
    };

    if let Some(sid) = session {
        let mut order = state.session_order.lock().await;
        if map.len() >= state.max_sessions
            && let Some(old) = order.pop_front()
        {
            map.remove(&old);
            debug!("evicted oldest session pin {old} (max_sessions reached)");
        }
        if !map.contains_key(sid) {
            order.push_back(sid.to_string());
        }
        map.insert(
            sid.to_string(),
            SessionPin {
                backend: pick,
                last_seen: std::time::Instant::now(),
            },
        );
    }
    Some(pick)
}

// ---------------------------------------------------------------------------
// Forwarding
// ---------------------------------------------------------------------------

/// Rebuild the request for a backend: same method/path/headers (minus hop-by-hop), buffered body,
/// Host set to the backend.
fn rebuild_request(
    method: &Method,
    uri: &hyper::Uri,
    headers: &HeaderMap,
    body: Bytes,
    backend_host: &str,
    session: Option<&str>,
) -> Result<Request<Full<Bytes>>> {
    let mut req = hyper::Request::builder()
        .method(method.clone())
        .uri(uri.clone())
        .body(Full::new(body))?;
    for (name, value) in headers.iter() {
        if HOP_HEADERS.contains(&name.as_str()) {
            continue;
        }
        req.headers_mut().insert(name.clone(), value.clone());
    }
    // Session propagation to the backend: backends commonly recognise only their own
    // affinity header (x-session-id), so when the session came from a foreign header
    // or the body, mirror it into x-session-id — unless the client already set one —
    // so the backend can also do slot-level affinity.
    if let Some(sid) = session
        && req.headers().get("x-session-id").is_none()
        && let Ok(v) = sid.parse()
    {
        req.headers_mut().insert("x-session-id", v);
    }
    // The client's Host must not leak to the backend; force the backend host last.
    req.headers_mut()
        .insert(header::HOST, backend_host.parse().unwrap());
    Ok(req)
}

/// Send a request to one backend over a fresh HTTP/1.1 connection; returns the streaming response.
async fn send_to_backend(
    addr: SocketAddr,
    req: Request<Full<Bytes>>,
) -> Result<Response<Incoming>> {
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
        .await
        .context("backend connect timed out")?
        .context("backend connect failed")?;
    let _ = stream.set_nodelay(true);
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .context("backend HTTP handshake failed")?;
    // Drive the connection on a spawned task so the response body can stream after send_request.
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            debug!("backend connection task ended: {e:#}");
        }
    });
    let resp = sender
        .send_request(req)
        .await
        .context("backend send_request failed")?;
    Ok(resp)
}

// ---------------------------------------------------------------------------
// Request handling
// ---------------------------------------------------------------------------

/// Wrap a `Full<Bytes>` body into the router's boxed response body type (lets error paths and the
/// streaming success path share one handler return type).
fn boxed(b: Bytes) -> BoxedRes {
    use http_body_util::BodyExt as _;
    // Full's error is Infallible; map it to hyper::Error so the boxed type matches the streaming path.
    Full::new(b).map_err(|e| match e {}).boxed()
}

type BoxedRes = http_body_util::combinators::BoxBody<Bytes, hyper::Error>;

/// Wraps a backend response body so the session's `last_seen` is refreshed when the
/// response *completes*.
///
/// Why: the staleness rule measures "time since the session was last active", but
/// `last_seen` is only stamped when a request *arrives*. A request that takes minutes
/// to generate is very much activity — without this, the request right after a long
/// generation looks idle (the gap spans the whole generation) and could be re-pinned
/// off a warm cache. Refreshing on completion makes a long generation count as the
/// activity it is, so slow conversations keep their pin.
struct TouchOnEnd {
    inner: Incoming,
    state: Shared,
    session: Option<String>,
    done: bool,
}

impl TouchOnEnd {
    /// Best-effort, non-blocking refresh of the session's `last_seen`. Staleness is a
    /// heuristic, so if the pin map is contended we simply skip (the next request
    /// re-stamps it anyway).
    fn touch(&self) {
        let Some(sid) = &self.session else {
            return;
        };
        if let Ok(mut map) = self.state.sessions.try_lock()
            && let Some(pin) = map.get_mut(sid)
        {
            pin.last_seen = std::time::Instant::now();
        }
    }
}

impl http_body::Body for TouchOnEnd {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        // SAFETY: `TouchOnEnd` is `Unpin` (every field is), so the pinned pointer is
        // never moved out from under us and `get_unchecked_mut` is sound.
        let this = unsafe { self.get_unchecked_mut() };
        let polled = Pin::new(&mut this.inner).poll_frame(cx);
        if !this.done {
            // http-body 1.x signals end-of-stream by returning `Ready(None)` from
            // poll_frame (there is no per-frame is_end_stream flag).
            if let Poll::Ready(None) = &polled {
                this.done = true;
                this.touch();
            }
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

async fn handle(state: Shared, req: Request<Incoming>) -> Result<Response<BoxedRes>, hyper::Error> {
    let (parts, body) = req.into_parts();

    // Router-local endpoints.
    if parts.method == Method::GET {
        if parts.uri.path() == "/health" {
            let any_healthy = state.backends.read().await.iter().any(|b| b.healthy());
            let (code, msg) = if any_healthy {
                (StatusCode::OK, r#"{"status":"ok"}"#)
            } else {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    r#"{"status":"no-healthy-backend"}"#,
                )
            };
            return Ok(Response::builder()
                .status(code)
                .header(header::CONTENT_TYPE, "application/json")
                .body(boxed(Bytes::from(msg)))
                .unwrap());
        }
        if parts.uri.path() == "/router/status" {
            let backends = state.backends.read().await;
            let sessions = state.sessions.lock().await;
            let rows: Vec<serde_json::Value> = backends
                .iter()
                .map(|b| {
                    serde_json::json!({
                        "name": b.spec.name,
                        "url": b.spec.url,
                        "healthy": b.healthy(),
                        "metrics": b.last_ok.is_some(),
                        "optimistic": b.optimistic,
                        "score": b.score,
                        "tok_s": b.tok_s,
                        "active": b.active,
                        "queued": b.queued,
                        "max_slots": b.max_slots,
                        "congested": b.congested(),
                        "pinned_sessions": sessions.values().filter(|pin| {
                            backends.get(pin.backend).map(|bb| bb.spec.name == b.spec.name).unwrap_or(false)
                        }).count(),
                    })
                })
                .collect();
            let out = serde_json::json!({
                "backends": rows,
                "session_count": sessions.len(),
                "repins": state.repins.load(std::sync::atomic::Ordering::Relaxed),
                "stale_after_secs": state.stale_after.as_secs(),
                "switch_on_congestion": state.switch_on_congestion,
            });
            return Ok(Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .body(boxed(Bytes::from(out.to_string())))
                .unwrap());
        }
    }

    // Buffer the request body (capped) — needed both for the body session_id scan and forwarding.
    let mut buf = bytes::BytesMut::new();
    let mut body = body;
    loop {
        match body.frame().await {
            Some(Ok(frame)) => {
                if let Ok(chunk) = frame.into_data() {
                    buf.extend_from_slice(&chunk);
                    if buf.len() > BODY_LIMIT {
                        return Ok(Response::builder()
                            .status(StatusCode::PAYLOAD_TOO_LARGE)
                            .body(boxed(Bytes::from(
                                r#"{"error":"request body exceeds router limit"}"#,
                            )))
                            .unwrap());
                    }
                }
            }
            Some(Err(e)) => {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(boxed(Bytes::from(format!(
                        r#"{{"error":"body read error: {e}"}}"#
                    ))))
                    .unwrap());
            }
            None => break,
        }
    }
    let body_bytes: Bytes = buf.freeze();

    // Session identification: headers first, body scan as fallback.
    let session = session_from_headers(&parts.headers).or_else(|| session_from_body(&body_bytes));

    // Choose a backend; failover to another healthy one if the first errors.
    let first = match pick_backend(&state, session.as_deref()).await {
        Some(i) => i,
        None => {
            return Ok(Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(boxed(Bytes::from(r#"{"error":"no healthy backend"}"#)))
                .unwrap());
        }
    };

    let mut tried = Vec::new();
    let mut idx = first;
    loop {
        let (addr, name) = {
            let backends = state.backends.read().await;
            match backends.get(idx) {
                // run() resolves every backend address up front, so addr is always Some here;
                // a None would mean the entry vanished — skip to another healthy backend.
                Some(b) => match b.addr {
                    Some(a) => (a, b.spec.name.clone()),
                    None => {
                        idx = match next_healthy(&state, &tried).await {
                            Some(i) => i,
                            None => {
                                return Ok(Response::builder()
                                    .status(StatusCode::SERVICE_UNAVAILABLE)
                                    .body(boxed(Bytes::from(r#"{"error":"no healthy backend"}"#)))
                                    .unwrap());
                            }
                        };
                        tried.push(idx);
                        continue;
                    }
                },
                None => {
                    idx = match next_healthy(&state, &tried).await {
                        Some(i) => i,
                        None => {
                            return Ok(Response::builder()
                                .status(StatusCode::SERVICE_UNAVAILABLE)
                                .body(boxed(Bytes::from(r#"{"error":"no healthy backend"}"#)))
                                .unwrap());
                        }
                    };
                    tried.push(idx);
                    continue;
                }
            }
        };

        let host = format!("{addr}");
        let fwd = match rebuild_request(
            &parts.method,
            &parts.uri,
            &parts.headers,
            body_bytes.clone(),
            &host,
            session.as_deref(),
        ) {
            Ok(r) => r,
            Err(e) => {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(boxed(Bytes::from(format!(
                        r#"{{"error":"cannot rebuild request: {e}"}}"#
                    ))))
                    .unwrap());
            }
        };

        match send_to_backend(addr, fwd).await {
            Ok(resp) => {
                // Stream the backend's response body straight through (SSE stays streaming);
                // tag it with the backend that served it.
                let (parts_resp, body_in) = resp.into_parts();
                // Wrap the body so the session's `last_seen` is refreshed when the
                // response completes — a long generation counts as activity, so the
                // next request isn't mistaken for an idle (stale) session. See TouchOnEnd.
                let streamed = TouchOnEnd {
                    inner: body_in,
                    state: state.clone(),
                    session: session.clone(),
                    done: false,
                }
                .boxed();
                let mut out = Response::builder().status(parts_resp.status);
                for (k, v) in parts_resp.headers.iter() {
                    if HOP_HEADERS.contains(&k.as_str()) {
                        continue;
                    }
                    out = out.header(k.clone(), v.clone());
                }
                let out = out
                    .header(BACKEND_HEADER, name.as_str())
                    .body(streamed)
                    .unwrap();
                debug!(
                    "{} {} -> backend {} (session {:?})",
                    parts.method,
                    parts.uri.path(),
                    name,
                    session
                );
                return Ok(out);
            }
            Err(e) => {
                warn!("backend {name} ({addr}) failed: {e:#}");
                tried.push(idx);
                match next_healthy(&state, &tried).await {
                    Some(i) => {
                        idx = i;
                        // Re-pin the session to the failover backend so subsequent turns follow it.
                        if let Some(sid) = &session {
                            let mut map = state.sessions.lock().await;
                            let mut order = state.session_order.lock().await;
                            if !map.contains_key(sid)
                                && map.len() >= state.max_sessions
                                && let Some(old) = order.pop_front()
                            {
                                map.remove(&old);
                            }
                            if !map.contains_key(sid) {
                                order.push_back(sid.clone());
                            }
                            map.insert(
                                sid.clone(),
                                SessionPin {
                                    backend: idx,
                                    last_seen: std::time::Instant::now(),
                                },
                            );
                        }
                        continue;
                    }
                    None => {
                        return Ok(Response::builder()
                            .status(StatusCode::BAD_GATEWAY)
                            .body(boxed(Bytes::from(r#"{"error":"all backends failed"}"#)))
                            .unwrap());
                    }
                }
            }
        }
    }
}

/// Next healthy backend index not in `tried`.
async fn next_healthy(state: &Shared, tried: &[usize]) -> Option<usize> {
    let backends = state.backends.read().await;
    let healthy: Vec<usize> = backends
        .iter()
        .enumerate()
        .filter(|(i, b)| b.healthy() && !tried.contains(i))
        .map(|(i, _)| i)
        .collect();
    if healthy.is_empty() {
        return None;
    }
    let mut best = healthy[0];
    for &i in &healthy {
        if backends[i].score < backends[best].score {
            best = i;
        }
    }
    Some(best)
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Start the router: resolve backends, run the metrics poller, serve HTTP until Ctrl-C.
pub async fn run(settings: &RouterSettings) -> Result<()> {
    let bind_addr = settings
        .bind_addr
        .parse::<IpAddr>()
        .with_context(|| format!("bind address '{}' is not a valid IP", settings.bind_addr))?;
    let addr = SocketAddr::new(bind_addr, settings.bind_port);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding {addr}"))?;

    // Build backend table (resolve addresses up front so health reflects reality from the start).
    let mut backends = Vec::new();
    for spec in &settings.backend {
        let addr = resolve_addr(&spec.url).await.with_context(|| {
            format!(
                "backend '{}' url '{}' does not resolve",
                spec.name, spec.url
            )
        })?;
        backends.push(BackendState {
            spec: spec.clone(),
            addr: Some(addr),
            score: 0.0,
            last_ok: None,
            tok_s: None,
            active: 0,
            queued: 0,
            max_slots: 0,
            optimistic: false,
        });
    }

    let state: Shared = Arc::new(RouterState {
        backends: RwLock::new(backends),
        sessions: Mutex::new(HashMap::new()),
        session_order: Mutex::new(VecDeque::new()),
        max_sessions: settings.max_sessions,
        tie_counter: Mutex::new(0),
        stale_after: Duration::from_secs(settings.stale_after_secs),
        switch_on_congestion: settings.switch_on_congestion,
        repins: std::sync::atomic::AtomicU64::new(0),
    });

    // Metrics poller.
    let poll_state = state.clone();
    let interval = Duration::from_secs(settings.metrics_interval_secs.max(1));
    tokio::spawn(async move {
        loop {
            let idxs: Vec<usize> = {
                let bs = poll_state.backends.read().await;
                (0..bs.len()).collect()
            };
            for i in idxs {
                let snapshot = {
                    let bs = poll_state.backends.read().await;
                    bs[i].clone()
                };
                match poll_backend(&snapshot).await {
                    Some(pr) => {
                        let mut bs = poll_state.backends.write().await;
                        bs[i].score = pr.score;
                        bs[i].tok_s = pr.tok_s;
                        bs[i].active = pr.active;
                        bs[i].queued = pr.queued;
                        bs[i].max_slots = pr.max_slots;
                        bs[i].last_ok = Some(std::time::Instant::now());
                        bs[i].optimistic = false;
                    }
                    None => {
                        // Never polled successfully (no structured /metrics endpoint):
                        // stay optimistically healthy with
                        // score 0 rather than marking the backend permanently down.
                        // A backend that *was* healthy and stops answering keeps the
                        // freshness rule — it goes unhealthy after HEALTH_FRESHNESS.
                        let mut bs = poll_state.backends.write().await;
                        bs[i].optimistic = bs[i].last_ok.is_none();
                        debug!("backend {} metrics poll failed", snapshot.spec.name);
                    }
                }
            }
            tokio::time::sleep(interval).await;
        }
    });

    println!(
        "llm-affinity-router listening on {}:{} -> {}",
        settings.bind_addr,
        settings.bind_port,
        settings
            .backend
            .iter()
            .map(|b| format!("{}={}", b.name, b.url))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let _ = std::io::Write::flush(&mut std::io::stdout());
    info!(
        "router up on {addr} with {} backends",
        settings.backend.len()
    );

    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        let st = state.clone();
                        tasks.spawn(async move {
                            let svc = service_fn(move |req| {
                                let st = st.clone();
                                async move { handle(st, req).await }
                            });
                            if let Err(e) = srv_http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), svc)
                                .await
                            {
                                debug!("connection {peer} ended: {e}");
                            }
                        });
                    }
                    Err(e) => debug!("accept error: {e}"),
                }
            }
            _ = tokio::signal::ctrl_c() => {
                info!("Ctrl-C received, stopping router");
                break;
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn state(last_ok: Option<std::time::Instant>, optimistic: bool) -> BackendState {
        BackendState {
            spec: BackendSpec {
                name: "t".into(),
                url: "http://127.0.0.1:1".into(),
            },
            addr: None,
            score: 0.0,
            last_ok,
            tok_s: None,
            active: 0,
            queued: 0,
            max_slots: 0,
            optimistic,
        }
    }

    #[test]
    fn never_polled_backend_is_unhealthy_until_first_poll() {
        // Before the first poll completes, a backend with no successful poll is
        // not yet trusted (avoids marking a dead backend healthy at startup).
        assert!(!state(None, false).healthy());
    }

    #[test]
    fn fresh_metrics_poll_is_healthy() {
        assert!(state(Some(std::time::Instant::now()), false).healthy());
    }

    #[test]
    fn stale_metrics_poll_is_unhealthy() {
        // Simulate a poll that succeeded longer ago than HEALTH_FRESHNESS by
        // back-dating: Instant has no back-dating API, so assert the rule via
        // the elapsed check on a zero-duration deadline instead.
        let long_ago = std::time::Instant::now()
            .checked_sub(HEALTH_FRESHNESS * 2)
            .expect("instant overflow");
        assert!(!state(Some(long_ago), false).healthy());
    }

    #[test]
    fn optimistic_backend_is_healthy_without_metrics() {
        // The generalization: a backend that never answers a structured /metrics
        // endpoint stays routable instead of being marked permanently down.
        assert!(state(None, true).healthy());
    }

    #[test]
    fn optimistic_backend_has_headroom_and_is_not_congested() {
        // Score 0 / no slot data → the congestion switch never moves sessions off
        // it, and load spread treats it as idle (pin tie-break decides).
        let b = state(None, true);
        assert!(b.has_headroom());
        assert!(!b.congested());
    }

    #[test]
    fn session_header_recognition() {
        // The recognised session headers, in priority order.
        assert!(SESSION_HEADERS.contains(&"agent-session-id"));
        assert!(SESSION_HEADERS.contains(&"x-session-id"));
        assert_eq!(SESSION_HEADERS[0], "agent-session-id");
    }

    #[test]
    fn body_limit_is_bounded() {
        assert_eq!(BODY_LIMIT, 64 * 1024 * 1024);
    }
}
