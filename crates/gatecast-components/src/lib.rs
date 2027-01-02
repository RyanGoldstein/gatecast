//! WebAssembly component plugins for gatecast — the Rust host.
//!
//! A plugin is a `.wasm` component built against the WIT world in
//! `wit/module.wit` (`gatecast:module@0.6.0`, world `module`). It exports a
//! manifest (its name and the phases it implements) and the HTTP phases
//! (`authenticate`, `on-request`, `on-response`); it reads the request's
//! CONTEXT (a record marshalled in) and calls the host through the REQUEST
//! HANDLE (a resource this crate implements). The same `.wasm` runs under
//! Node through jco (`packages/gatecast/src/plugins/`), with the same results.
//!
//! ## Compiled once, instantiated from a pool
//!
//! [`load_dir`] compiles every component in a folder ONCE (cranelift), links
//! it against the host's imports into an `InstancePre`, and checks its exports
//! against the world (`ModulePre::new`): a file that is not a component, was
//! built against another version of the world, or imports something the host
//! does not offer is refused at load, naming the file. One instance is made
//! then, to read its manifest, and kept. Calls take a ready instance from the
//! plugin's pool (up to [`Limits::instances`] at once; more callers wait) and
//! give it back; an instance that trapped or ran out of time is discarded.
//! Instances come from wasmtime's pooling allocator, sized from the limits.
//!
//! ⚠ An instance serves many requests, one at a time, so a plugin's globals
//! outlive a request. Per-request state belongs in the context's `local`.
//!
//! ## The sandbox
//!
//! - **No files, no environment, no sockets**: WASI is linked with nothing
//!   granted (no preopened directory, no variables, no TCP/UDP/DNS), and
//!   stdout/stderr go nowhere.
//! - **Outgoing HTTP** (`wasi:http/outgoing-handler`) only to the authorities
//!   [`Limits::allow_http`] lists — anything else is answered
//!   `HTTP-request-denied` without a connection ([`http_allowed`]).
//! - **Time**: each phase call has [`Limits::timeout_ms`] of wall time. WASM
//!   execution is interrupted through epochs (a ticker thread advances them;
//!   between ticks the guest yields to the executor, so a long computation
//!   never holds a tokio worker), and the whole call — awaits included — is
//!   bounded by a timer.
//! - **Memory**: each linear memory is capped at [`Limits::memory_bytes`]; a
//!   `memory.grow` past it fails inside the guest.
//!
//! ## Async
//!
//! wasmtime runs the guest on a fiber (`async_support`), so a host call that
//! waits — the request body arriving, an outgoing HTTP response — suspends the
//! guest and frees the thread instead of blocking it.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use wasmtime::component::{Component, HasSelf, Linker, Resource, ResourceTable};
use wasmtime::{Config, Engine, InstanceAllocationStrategy, PoolingAllocationConfig, Store, UpdateDeadline};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};
use wasmtime_wasi_http::{WasiHttpCtx, WasiHttpCtxView, WasiHttpHooks, WasiHttpView};

mod bindings {
    wasmtime::component::bindgen!({
        path: "wit",
        world: "module",
        imports: {
            "gatecast:module/types.[method]request-handle.body": async | trappable,
            "gatecast:module/types.[method]request-handle.response-body": async | trappable,
            default: trappable,
        },
        exports: { default: async },
        with: { "gatecast:module/types.request-handle": super::RequestState },
    });
}

pub use bindings::gatecast::module::types::{
    AuthResult, Context, Denial, Flow, Manifest, Phase, PhaseResult, Principal, Reply, ResponseHead,
};

/// The WIT package and world a plugin must be built against.
pub const WORLD: &str = "gatecast:module/module@0.6.0";

/// The WIT itself, for tools and error messages.
pub const WIT: &str = include_str!("../wit/module.wit");

// ── Limits ───────────────────────────────────────────────────────────────────

/// The sandbox's limits — `pluginLimits` in both runtimes, with the same names
/// (`memoryBytes`, `timeoutMs`, `instances`, `allowHttp`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Largest linear memory, in bytes. Default 128 MiB.
    pub memory_bytes: u64,
    /// Wall time for one phase call, in milliseconds. Default 100.
    pub timeout_ms: u64,
    /// Instances per plugin that may run at once. Default 16.
    pub instances: u32,
    /// Authorities (`host` or `host:port`) outgoing HTTP may reach. Default none.
    pub allow_http: Vec<String>,
}

impl Default for Limits {
    fn default() -> Self {
        Limits { memory_bytes: 128 << 20, timeout_ms: 100, instances: 16, allow_http: Vec::new() }
    }
}

/// Whether outgoing HTTP to `authority` (`host[:port]`, as the guest set it)
/// is allowed: an entry `host:port` allows that authority exactly, an entry
/// `host` allows the host on any port. Case-insensitive; IPv6 in brackets.
/// ⇄ TypeScript `pluginHttpAllowed` (pinned by
/// `packages/gatecast/test/fixtures/plugin-http-allow.json`).
pub fn http_allowed(allow: &[String], authority: &str) -> bool {
    let authority = authority.trim().to_ascii_lowercase();
    if authority.is_empty() {
        return false;
    }
    let host = host_of(&authority);
    allow.iter().any(|entry| {
        let entry = entry.trim().to_ascii_lowercase();
        if entry.is_empty() {
            return false;
        }
        if has_port(&entry) {
            entry == authority
        } else {
            entry == host
        }
    })
}

fn has_port(authority: &str) -> bool {
    match authority.rfind(']') {
        Some(end) => authority[end..].contains(':'),
        None => authority.contains(':'),
    }
}

fn host_of(authority: &str) -> &str {
    if has_port(authority) {
        authority.rsplit_once(':').map_or(authority, |(host, _)| host)
    } else {
        authority
    }
}

// ── The request handle ───────────────────────────────────────────────────────

/// A body the host reads only if the guest asks.
pub type BodyRead = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = std::io::Result<Bytes>> + Send>> + Send>;

/// A body's state across one call.
pub enum BodyState {
    /// There is none.
    Absent,
    /// Not read yet: reading it is a host call that waits.
    Unread(BodyRead),
    /// In hand — read before the call, or during it.
    Buffered(Bytes),
}

/// The request handle's host state for ONE call: what the guest can ask for,
/// and, afterwards, what it did. The caller builds it from its context and
/// reads it back ([`Call::request`]).
pub struct RequestState {
    pub url: String,
    pub client_address: Option<String>,
    pub body: BodyState,
    /// The guest read or replaced the body: the caller must send these bytes.
    pub body_touched: bool,
    pub response_body: BodyState,
    /// The guest read or replaced the response body.
    pub response_body_touched: bool,
}

impl RequestState {
    pub fn new(url: String, client_address: Option<String>) -> Self {
        RequestState {
            url,
            client_address,
            body: BodyState::Absent,
            body_touched: false,
            response_body: BodyState::Absent,
            response_body_touched: false,
        }
    }
}

async fn read(state: &mut BodyState) -> Result<Vec<u8>, String> {
    match std::mem::replace(state, BodyState::Absent) {
        BodyState::Absent => Ok(Vec::new()),
        BodyState::Buffered(bytes) => {
            let out = bytes.to_vec();
            *state = BodyState::Buffered(bytes);
            Ok(out)
        }
        BodyState::Unread(read) => match read().await {
            Ok(bytes) => {
                let out = bytes.to_vec();
                *state = BodyState::Buffered(bytes);
                Ok(out)
            }
            Err(err) => Err(err.to_string()),
        },
    }
}

impl bindings::gatecast::module::types::HostRequestHandle for HostState {
    fn url(&mut self, handle: Resource<RequestState>) -> wasmtime::Result<String> {
        Ok(self.table.get(&handle)?.url.clone())
    }

    fn client_address(&mut self, handle: Resource<RequestState>) -> wasmtime::Result<Option<String>> {
        Ok(self.table.get(&handle)?.client_address.clone())
    }

    async fn body(&mut self, handle: Resource<RequestState>) -> wasmtime::Result<Result<Vec<u8>, String>> {
        let state = self.table.get_mut(&handle)?;
        let was_absent = matches!(state.body, BodyState::Absent);
        let out = read(&mut state.body).await;
        if out.is_ok() && !was_absent {
            state.body_touched = true;
        }
        Ok(out)
    }

    fn body_was_read(&mut self, handle: Resource<RequestState>) -> wasmtime::Result<bool> {
        let state = self.table.get(&handle)?;
        Ok(matches!(state.body, BodyState::Buffered(_)))
    }

    fn set_body(&mut self, handle: Resource<RequestState>, body: Vec<u8>) -> wasmtime::Result<()> {
        let state = self.table.get_mut(&handle)?;
        state.body = BodyState::Buffered(Bytes::from(body));
        state.body_touched = true;
        Ok(())
    }

    async fn response_body(&mut self, handle: Resource<RequestState>) -> wasmtime::Result<Result<Vec<u8>, String>> {
        let state = self.table.get_mut(&handle)?;
        let out = read(&mut state.response_body).await;
        if out.is_ok() {
            state.response_body_touched = true;
        }
        Ok(out)
    }

    fn set_response_body(&mut self, handle: Resource<RequestState>, body: Vec<u8>) -> wasmtime::Result<()> {
        let state = self.table.get_mut(&handle)?;
        state.response_body = BodyState::Buffered(Bytes::from(body));
        state.response_body_touched = true;
        Ok(())
    }

    fn drop(&mut self, _handle: Resource<RequestState>) -> wasmtime::Result<()> {
        // The host owns the handle and takes it back after the call.
        Ok(())
    }
}

impl bindings::gatecast::module::types::Host for HostState {}

// ── The store's data ─────────────────────────────────────────────────────────

/// What one instance's store holds.
pub struct HostState {
    table: ResourceTable,
    wasi: WasiCtx,
    http: WasiHttpCtx,
    hooks: AllowList,
    /// When the call in progress must stop.
    deadline: Instant,
}

impl WasiView for HostState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView { ctx: &mut self.wasi, table: &mut self.table }
    }
}

impl WasiHttpView for HostState {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView { ctx: &mut self.http, table: &mut self.table, hooks: &mut self.hooks }
    }
}

/// Outgoing HTTP, only where the limits allow.
struct AllowList {
    allow: Arc<Vec<String>>,
}

type IoFuture = Box<dyn Future<Output = Result<(), wasmtime_wasi_http::Error>> + Send>;
type SendFuture =
    Box<dyn Future<Output = wasmtime_wasi_http::Result<(http::Response<wasmtime_wasi_http::WasiBody>, IoFuture)>> + Send>;

impl WasiHttpHooks for AllowList {
    fn send_request(
        &mut self,
        request: http::Request<wasmtime_wasi_http::WasiBody>,
        options: Option<wasmtime_wasi_http::RequestOptions>,
        fut: IoFuture,
    ) -> SendFuture {
        let authority = request.uri().authority().map(|a| a.as_str().to_string()).unwrap_or_default();
        if !http_allowed(&self.allow, &authority) {
            return Box::new(async { Err(wasmtime_wasi_http::Error::HttpRequestDenied) });
        }
        drop(fut);
        Box::new(async move {
            use http_body_util::BodyExt;
            let (response, io) = wasmtime_wasi_http::default_send_request(request, options).await?;
            Ok((response.map(BodyExt::boxed_unsync), Box::new(io) as IoFuture))
        })
    }
}

fn new_state(allow: &Arc<Vec<String>>) -> HostState {
    // ⚠ Nothing granted: no preopened directory, no environment, no
    // arguments, no sockets, and stdio goes nowhere.
    let wasi = WasiCtx::builder().allow_tcp(false).allow_udp(false).allow_ip_name_lookup(false).build();
    HostState {
        table: ResourceTable::new(),
        wasi,
        http: WasiHttpCtx::new(),
        hooks: AllowList { allow: Arc::clone(allow) },
        deadline: Instant::now(),
    }
}

// ── Observing ────────────────────────────────────────────────────────────────

/// An instance's state in its plugin's pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceState {
    /// Running a call.
    Busy,
    /// Ready for the next call.
    Idle,
}

impl InstanceState {
    pub fn as_str(self) -> &'static str {
        match self {
            InstanceState::Busy => "busy",
            InstanceState::Idle => "idle",
        }
    }
}

/// Where the host's measurements go — the embedder records them as metrics
/// (`proxy.plugin.*` in gatecast-proxy).
pub trait Observer: Send + Sync {
    /// A component was compiled and linked, in `ms`.
    fn compiled(&self, _plugin: &str, _ms: f64) {}
    /// An instance was made, in `ms`.
    fn instantiated(&self, _plugin: &str, _ms: f64) {}
    /// An instance entered (`delta` 1) or left (-1) a state.
    fn instances(&self, _plugin: &str, _state: InstanceState, _delta: i64) {}
}

/// An observer that records nothing.
pub struct NoObserver;
impl Observer for NoObserver {}

// ── Errors ───────────────────────────────────────────────────────────────────

/// Why a call failed. The caller answers 500 and logs this; the instance is
/// discarded.
#[derive(Debug)]
pub enum CallError {
    /// The call ran past [`Limits::timeout_ms`].
    Timeout,
    /// The guest trapped (a panic, an allocation past the memory limit, …).
    Trap(String),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Timeout => f.write_str("ran past its time limit"),
            CallError::Trap(why) => write!(f, "trapped: {why}"),
        }
    }
}

impl std::error::Error for CallError {}

// ── The engine ───────────────────────────────────────────────────────────────

/// How often the epoch advances: the time limit's granularity, and how often
/// a running guest yields to the executor.
const TICK: Duration = Duration::from_millis(2);

/// Per component, at most this many core instances, memories and tables.
const CORE_INSTANCES_PER_COMPONENT: u32 = 32;
const MEMORIES_PER_COMPONENT: u32 = 4;
const TABLES_PER_COMPONENT: u32 = 8;

/// Install `ring` as the process's rustls provider, for a plugin's outgoing
/// HTTPS calls. With only `ring` compiled in, rustls picks it on its own; a
/// build that also links `aws-lc-rs` has two, and rustls then refuses to
/// choose: a panic on the first TLS connection. Idempotent; a provider the
/// host installed first wins (gatecast-proxy installs the same one).
fn ensure_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn engine(limits: &Limits, plugins: u32) -> wasmtime::Result<Engine> {
    ensure_crypto_provider();
    let slots = plugins.max(1) * limits.instances.max(1);
    let mut pool = PoolingAllocationConfig::new();
    pool.total_component_instances(slots)
        .total_core_instances(slots * CORE_INSTANCES_PER_COMPONENT)
        .total_memories(slots * MEMORIES_PER_COMPONENT)
        .total_tables(slots * TABLES_PER_COMPONENT)
        .total_stacks(slots)
        .max_core_instances_per_component(CORE_INSTANCES_PER_COMPONENT)
        .max_memories_per_component(MEMORIES_PER_COMPONENT)
        .max_tables_per_component(TABLES_PER_COMPONENT)
        .max_memories_per_module(2)
        .max_tables_per_module(4)
        .table_elements(200_000)
        .max_core_instance_size(8 << 20)
        .max_component_instance_size(8 << 20)
        .max_memory_size(usize::try_from(limits.memory_bytes).unwrap_or(usize::MAX));
    let mut config = Config::new();
    // Async (fibers) is on by construction in wasmtime 52: `*_async` calls
    // run the guest on a fiber.
    config
        .wasm_component_model(true)
        .epoch_interruption(true)
        .allocation_strategy(InstanceAllocationStrategy::Pooling(pool));
    let engine = Engine::new(&config)?;
    // The ticker lives as long as the engine does, and no longer.
    let weak = engine.weak();
    std::thread::Builder::new()
        .name("gatecast-plugin-epoch".into())
        .spawn(move || loop {
            std::thread::sleep(TICK);
            match weak.upgrade() {
                Some(engine) => engine.increment_epoch(),
                None => break,
            }
        })
        .map_err(wasmtime::Error::from)?;
    Ok(engine)
}

fn linker(engine: &Engine) -> wasmtime::Result<Linker<HostState>> {
    let mut linker = Linker::new(engine);
    wasmtime_wasi::p2::add_to_linker_async(&mut linker)?;
    wasmtime_wasi_http::p2::add_only_http_to_linker_async(&mut linker)?;
    bindings::Module::add_to_linker::<_, HasSelf<_>>(&mut linker, |state| state)?;
    Ok(linker)
}

// ── A plugin ─────────────────────────────────────────────────────────────────

struct Slot {
    store: Store<HostState>,
    module: bindings::Module,
}

/// One loaded plugin: its manifest, its compiled component and its pool.
pub struct Plugin {
    name: String,
    phases: Vec<Phase>,
    file: PathBuf,
    pre: bindings::ModulePre<HostState>,
    engine: Engine,
    limits: Arc<Limits>,
    allow: Arc<Vec<String>>,
    idle: Mutex<Vec<Slot>>,
    permits: tokio::sync::Semaphore,
    observer: Arc<dyn Observer>,
    compile_ms: f64,
    size: usize,
}

/// One phase call's answer, and the request handle's state after it.
pub struct Call<T> {
    pub result: T,
    pub request: RequestState,
}

type PhaseCall<'a, T> = Pin<Box<dyn Future<Output = wasmtime::Result<T>> + Send + 'a>>;

impl Plugin {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn phases(&self) -> &[Phase] {
        &self.phases
    }

    pub fn implements(&self, phase: Phase) -> bool {
        self.phases.contains(&phase)
    }

    pub fn file(&self) -> &Path {
        &self.file
    }

    /// How long compiling and linking took, in ms.
    pub fn compile_ms(&self) -> f64 {
        self.compile_ms
    }

    /// The component's size in bytes.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Time allowed to instantiate and describe: the phase limit, but at least
    /// a second — start-up work is not a request's.
    fn setup_limit(&self) -> Duration {
        Duration::from_millis(self.limits.timeout_ms.max(1000))
    }

    async fn instantiate(&self) -> wasmtime::Result<Slot> {
        let started = Instant::now();
        let mut store = Store::new(&self.engine, new_state(&self.allow));
        store.epoch_deadline_callback(|ctx| {
            if Instant::now() >= ctx.data().deadline {
                Ok(UpdateDeadline::Interrupt)
            } else {
                Ok(UpdateDeadline::Yield(1))
            }
        });
        store.data_mut().deadline = Instant::now() + self.setup_limit();
        store.set_epoch_deadline(1);
        let module = self.pre.instantiate_async(&mut store).await?;
        self.observer.instantiated(&self.name, started.elapsed().as_secs_f64() * 1000.0);
        Ok(Slot { store, module })
    }

    fn give_back(&self, slot: Slot) {
        if let Ok(mut idle) = self.idle.lock() {
            idle.push(slot);
            self.observer.instances(&self.name, InstanceState::Idle, 1);
        }
    }

    /// Run `f` on an instance within the time limit. An instance that failed
    /// is dropped; one that succeeded goes back to the pool.
    async fn with_instance<T, F>(&self, request: RequestState, f: F) -> Result<Call<T>, CallError>
    where
        F: for<'a> FnOnce(&'a mut Slot, Resource<RequestState>) -> PhaseCall<'a, T>,
        T: Send,
    {
        let Ok(_permit) = self.permits.acquire().await else {
            return Err(CallError::Trap("the plugin is closed".into()));
        };
        let taken = self.idle.lock().ok().and_then(|mut idle| idle.pop());
        let mut slot = match taken {
            Some(slot) => {
                self.observer.instances(&self.name, InstanceState::Idle, -1);
                slot
            }
            None => self.instantiate().await.map_err(|err| CallError::Trap(format!("{err:#}")))?,
        };
        self.observer.instances(&self.name, InstanceState::Busy, 1);
        let timeout = Duration::from_millis(self.limits.timeout_ms);
        slot.store.data_mut().deadline = Instant::now() + timeout;
        slot.store.set_epoch_deadline(1);
        let handle = match slot.store.data_mut().table.push(request) {
            Ok(handle) => handle,
            Err(err) => {
                self.observer.instances(&self.name, InstanceState::Busy, -1);
                return Err(CallError::Trap(err.to_string()));
            }
        };
        let rep = Resource::<RequestState>::new_own(handle.rep());
        let outcome = tokio::time::timeout(timeout, f(&mut slot, handle)).await;
        self.observer.instances(&self.name, InstanceState::Busy, -1);
        match outcome {
            Err(_) => Err(CallError::Timeout),
            Ok(Err(err)) => {
                let interrupted = err.downcast_ref::<wasmtime::Trap>().is_some_and(|trap| *trap == wasmtime::Trap::Interrupt);
                if interrupted {
                    Err(CallError::Timeout)
                } else {
                    Err(CallError::Trap(format!("{err:#}")))
                }
            }
            Ok(Ok(result)) => match slot.store.data_mut().table.delete(rep) {
                Ok(request) => {
                    self.give_back(slot);
                    Ok(Call { result, request })
                }
                Err(err) => Err(CallError::Trap(err.to_string())),
            },
        }
    }

    /// The `authenticate` phase.
    pub async fn authenticate(&self, ctx: Context, request: RequestState) -> Result<Call<AuthResult>, CallError> {
        self.with_instance(request, move |slot, handle| {
            Box::pin(async move {
                let http = slot.module.gatecast_module_http();
                http.call_authenticate(&mut slot.store, &ctx, handle).await
            })
        })
        .await
    }

    /// The `on-request` phase.
    pub async fn on_request(&self, ctx: Context, request: RequestState) -> Result<Call<PhaseResult>, CallError> {
        self.with_instance(request, move |slot, handle| {
            Box::pin(async move {
                let http = slot.module.gatecast_module_http();
                http.call_on_request(&mut slot.store, &ctx, handle).await
            })
        })
        .await
    }

    /// The `on-response` phase.
    pub async fn on_response(&self, ctx: Context, request: RequestState) -> Result<Call<PhaseResult>, CallError> {
        self.with_instance(request, move |slot, handle| {
            Box::pin(async move {
                let http = slot.module.gatecast_module_http();
                http.call_on_response(&mut slot.store, &ctx, handle).await
            })
        })
        .await
    }
}

impl Drop for Plugin {
    fn drop(&mut self) {
        if let Ok(idle) = self.idle.lock() {
            if !idle.is_empty() {
                self.observer.instances(&self.name, InstanceState::Idle, -(idle.len() as i64));
            }
        }
    }
}

// ── Loading ──────────────────────────────────────────────────────────────────

/// Why a plugins folder did not load. Names the file and what is wrong.
#[derive(Debug)]
pub struct LoadError(pub String);

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LoadError {}

/// The refusal for a JavaScript plugin: gatecast-server has no JavaScript to
/// run it in. Names the command that fixes it. ⇄ TypeScript `jsPluginRefusal`.
pub fn js_plugin_refusal(file: &str) -> String {
    let stem = Path::new(file).file_stem().and_then(|s| s.to_str()).unwrap_or("plugin");
    format!(
        "plugin {file} is JavaScript, which runs only when gatecast runs under Node — \
         compile it to a component with `gatecast compile {file} -o {stem}.wasm`"
    )
}

/// Every plugin in a folder, by name.
pub struct PluginSet {
    plugins: HashMap<String, Arc<Plugin>>,
}

impl PluginSet {
    /// An empty set (no folder configured).
    pub fn empty() -> Self {
        PluginSet { plugins: HashMap::new() }
    }

    pub fn get(&self, name: &str) -> Option<&Arc<Plugin>> {
        self.plugins.get(name)
    }

    pub fn names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self.plugins.keys().map(String::as_str).collect();
        names.sort_unstable();
        names
    }

    pub fn len(&self) -> usize {
        self.plugins.len()
    }

    pub fn is_empty(&self) -> bool {
        self.plugins.is_empty()
    }
}

/// A plugin file's kind, by extension: `.wasm` a component, a JavaScript or
/// TypeScript source a Node-only plugin, anything else not a plugin.
fn is_js(path: &Path) -> bool {
    matches!(path.extension().and_then(|e| e.to_str()), Some("js" | "mjs" | "cjs" | "ts" | "mts"))
}

fn is_wasm(path: &Path) -> bool {
    path.extension().and_then(|e| e.to_str()) == Some("wasm")
}

/// Load every `.wasm` in `dir` (not recursively), in name order. A JavaScript
/// file is refused ([`js_plugin_refusal`]); other files are ignored. Fails on
/// the first file that is not a plugin, naming it — a folder that quietly
/// skipped a plugin would serve its routes without it.
pub async fn load_dir(dir: &Path, limits: Limits, observer: Arc<dyn Observer>) -> Result<PluginSet, LoadError> {
    let entries = std::fs::read_dir(dir).map_err(|err| LoadError(format!("plugins folder {}: {err}", dir.display())))?;
    let mut files: Vec<PathBuf> = entries.filter_map(|entry| entry.ok().map(|e| e.path())).collect();
    files.sort();
    if let Some(js) = files.iter().find(|path| is_js(path)) {
        let name = js.file_name().and_then(|n| n.to_str()).unwrap_or("?");
        return Err(LoadError(js_plugin_refusal(name)));
    }
    let mut loaded = Vec::new();
    for path in files.into_iter().filter(|path| is_wasm(path)) {
        let bytes = std::fs::read(&path).map_err(|err| LoadError(format!("plugin {}: {err}", path.display())))?;
        loaded.push((path, bytes));
    }
    load(loaded, limits, observer).await
}

/// Load plugins from `(file, bytes)` pairs — [`load_dir`] without the folder.
pub async fn load(files: Vec<(PathBuf, Vec<u8>)>, limits: Limits, observer: Arc<dyn Observer>) -> Result<PluginSet, LoadError> {
    if files.is_empty() {
        return Ok(PluginSet::empty());
    }
    if limits.instances == 0 {
        return Err(LoadError("pluginLimits.instances must be at least 1".into()));
    }
    let count = u32::try_from(files.len()).unwrap_or(u32::MAX);
    let engine = engine(&limits, count).map_err(|err| LoadError(format!("plugins: {err:#}")))?;
    let linker = linker(&engine).map_err(|err| LoadError(format!("plugins: {err:#}")))?;
    let limits = Arc::new(limits);
    let allow = Arc::new(limits.allow_http.clone());
    let mut plugins: HashMap<String, Arc<Plugin>> = HashMap::new();
    for (file, bytes) in files {
        let shown = file.display().to_string();
        let started = Instant::now();
        let component = Component::new(&engine, &bytes)
            .map_err(|err| LoadError(format!("plugin {shown} is not a WebAssembly component: {}", first_line(&err))))?;
        let pre = linker.instantiate_pre(&component).map_err(|err| {
            LoadError(format!("plugin {shown} imports what gatecast does not provide ({WORLD}): {}", first_line(&err)))
        })?;
        let pre = bindings::ModulePre::new(pre)
            .map_err(|err| LoadError(format!("plugin {shown} does not implement the world {WORLD}: {}", first_line(&err))))?;
        let compile_ms = started.elapsed().as_secs_f64() * 1000.0;
        let mut plugin = Plugin {
            name: String::new(),
            phases: Vec::new(),
            file: file.clone(),
            pre,
            engine: engine.clone(),
            limits: Arc::clone(&limits),
            allow: Arc::clone(&allow),
            idle: Mutex::new(Vec::new()),
            permits: tokio::sync::Semaphore::new(limits.instances as usize),
            observer: Arc::clone(&observer),
            compile_ms,
            size: bytes.len(),
        };
        // The manifest, from the first instance — which is kept.
        let mut slot = plugin
            .instantiate()
            .await
            .map_err(|err| LoadError(format!("plugin {shown} did not instantiate: {}", first_line(&err))))?;
        slot.store.data_mut().deadline = Instant::now() + plugin.setup_limit();
        slot.store.set_epoch_deadline(1);
        let manifest = tokio::time::timeout(
            plugin.setup_limit(),
            slot.module.gatecast_module_plugin().call_describe(&mut slot.store),
        )
        .await
        .map_err(|_| LoadError(format!("plugin {shown}: describe ran past its time limit")))?
        .map_err(|err| LoadError(format!("plugin {shown}: describe failed: {}", first_line(&err))))?;
        if manifest.name.trim().is_empty() {
            return Err(LoadError(format!("plugin {shown} has an empty name")));
        }
        if let Some(existing) = plugins.get(&manifest.name) {
            return Err(LoadError(format!(
                "plugins {} and {shown} are both named {:?}",
                existing.file.display(),
                manifest.name
            )));
        }
        plugin.name = manifest.name.clone();
        plugin.phases = manifest.phases;
        observer.compiled(&plugin.name, compile_ms);
        plugin.give_back(slot);
        plugins.insert(manifest.name, Arc::new(plugin));
    }
    Ok(PluginSet { plugins })
}

fn first_line(err: &wasmtime::Error) -> String {
    format!("{err:#}").lines().next().unwrap_or("").to_string()
}
