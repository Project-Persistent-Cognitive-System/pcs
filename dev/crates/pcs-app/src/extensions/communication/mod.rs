//! Generation-scoped communication registry. Only the operator grants endpoints.
//! Binary traffic and short-lived challenges never enter the cognitive buses.
mod access;
mod calls;
mod endpoints;
mod inbox;
use super::{
    bridge::Call,
    check,
    package::{plain, Binding},
    Result as WireResult,
};
use access::{Peer, Policy};
use calls::Link;
pub(super) use inbox::Inbox;
use pcs_adapters::control_plane::{secure_directory, Operation};
use pcs_core::{
    action_ctx::ActionContext,
    clock::TimeSource,
    error::PcsError,
    future::BoxFuture,
    ports::{AdapterHostContext, CapabilityPlugin, EffectorPort},
    schema::{
        ActionDescriptor, ActionEnvelope, ActionExecutionReport, ArenaTrackView, Percept,
        PerceptOriginClass, PerformativeSegment, SegmentAck, TrackId,
    },
    security::{
        ArenaCap, ArenaKey, ArenaVerifier, ConfidentialityScope, IntegrityLevel, SecurityLabel,
    },
    state::WorldState,
};
use pcs_plugin_ipc::{
    wire::{self, Body},
    Sender,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const LOGIN: &str = "interaction.v1";
const ENDPOINT: &str = "endpoint.v1";
const MEDIA: &str = "media.v1";
const MIN: IntegrityLevel = IntegrityLevel::UntrustedExternal;
type Api<T> = Result<T, u16>;

fn digest(parts: &[&str]) -> ring::digest::Digest {
    let mut ctx = ring::digest::Context::new(&ring::digest::SHA256);
    for part in parts {
        ctx.update(&(part.len() as u64).to_be_bytes());
        ctx.update(part.as_bytes());
    }
    ctx.finish()
}
fn hash(parts: &[&str]) -> String {
    digest(parts)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
fn protected(path: PathBuf) -> WireResult<PathBuf> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    #[cfg(windows)]
    let _ = &mut builder;
    match builder.create(&path) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err("private_directory"),
        _ => {}
    }
    let meta = path.symlink_metadata().map_err(|_| "private_directory")?;
    check(meta.is_dir() && plain(&meta), "private_directory")?;
    secure_directory(&path, &meta).map_err(|_| "private_permissions")?;
    let path = path.canonicalize().map_err(|_| "private_directory")?;
    // Node's permission model rejects verbatim Windows paths even when
    // --allow-fs-read is given the exact same absolute directory.
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        let is_drive = matches!(path.components().next(),Some(Component::Prefix(prefix)) if matches!(prefix.kind(),Prefix::VerbatimDisk(_)));
        if is_drive {
            let normal = PathBuf::from(
                path.to_str()
                    .and_then(|p| p.strip_prefix(r"\\?\"))
                    .ok_or("native_directory")?,
            );
            check(
                normal.canonicalize().is_ok_and(|p| p == path),
                "native_directory",
            )?;
            return Ok(normal);
        }
    }
    Ok(path)
}
pub(super) fn private_directory(root: &Path, b: &Binding) -> WireResult<PathBuf> {
    let base = protected(root.join("extensions-private.d"))?;
    protected(base.join(hash(&["native", &b.id, &b.instance, &b.sha256])))
}
fn valid(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 128 && !s.chars().any(char::is_control)
}
fn field<'a>(value: &'a Value, key: &str) -> WireResult<&'a str> {
    value[key].as_str().filter(|s| valid(s)).ok_or("port_field")
}
fn send(out: &Sender, channel: &str, id: u64, v: &Value) -> WireResult<()> {
    let json = serde_json::to_vec(v).map_err(|_| "port_json")?;
    check(json.len() <= 65536, "port_json")?;
    out.try_send(Body::Port(wire::Port {
        channel: channel.into(),
        id,
        json: json.into(),
        data: Default::default(),
    }))
    .map_err(|_| "port_busy")
}
struct Client {
    binding: Binding,
    generation: Uuid,
    out: Sender,
    calls: mpsc::Sender<Call>,
    stop: CancellationToken,
    voice_action: Option<String>,
    account: Option<String>,
    state: String,
    reason: Option<String>,
    peers: BTreeMap<String, Peer>,
    policy: Policy,
    revision: u64,
    // A refresh retains the public UUID but supersedes outstanding replies.
    session: Option<(Uuid, u64)>,
    retired: Option<Uuid>,
    pending: BTreeMap<u64, (&'static str, oneshot::Sender<Value>)>,
    next: u64,
    incoming: mpsc::Sender<inbox::Delivery>,
    recent: VecDeque<Uuid>,
    messages: VecDeque<Instant>,
    ring: Option<(String, String)>,
    pending_ring: Option<Uuid>,
    rate: (Instant, u32),
}
impl Client {
    fn has(&self, f: &str) -> bool {
        self.binding.features.iter().any(|x| x == f) && !self.stop.is_cancelled()
    }
    fn voice(&self) -> bool {
        self.has(MEDIA)
            && self.voice_action.is_some()
            && self.binding.settings["realtime"] == true
            && !self.has(ENDPOINT)
    }
    fn arena(&self, p: &Peer) -> ArenaKey {
        let k = hash(&[
            &self.binding.id,
            &self.binding.instance,
            self.account.as_deref().unwrap_or(""),
            &p.kind,
            &p.id,
        ]);
        ArenaKey::from(format!("remote.{k}").as_str())
    }
    fn rpc(&mut self, channel: &'static str, v: Value) -> Api<oneshot::Receiver<Value>> {
        self.pending.retain(|_, (_, tx)| !tx.is_closed());
        if !self.has(channel) || self.pending.len() >= 8 {
            return Err(503);
        }
        self.next = self.next.checked_add(1).ok_or(503u16)?;
        let (tx, rx) = oneshot::channel();
        send(&self.out, channel, self.next, &v).map_err(|_| 503u16)?;
        self.pending.insert(self.next, (channel, tx));
        Ok(rx)
    }
}
async fn reply(rx: oneshot::Receiver<Value>) -> Api<Value> {
    tokio::time::timeout(Duration::from_secs(15), rx)
        .await
        .map_err(|_| 503u16)?
        .map_err(|_| 503u16)
}
#[derive(Default)]
struct Registry {
    clients: BTreeMap<String, Client>,
    links: BTreeMap<String, Link>,
    base: Vec<ArenaTrackView>,
    updates: Option<mpsc::Sender<Vec<ArenaTrackView>>>,
    deferred: Option<Vec<ArenaTrackView>>,
    dynamic: BTreeMap<ArenaKey, (String, String, access::Grants, Uuid)>,
}
struct Inner {
    root: PathBuf,
    host: AdapterHostContext,
    clock: Arc<dyn TimeSource>,
    world: WorldState,
    verifier: ArenaVerifier,
    state: Mutex<Registry>,
}
#[derive(Clone)]
pub(crate) struct Comms(Arc<Inner>);
pub(super) struct Registration {
    comm: Comms,
    id: String,
    generation: Uuid,
    scoped: bool,
}
impl Comms {
    pub(crate) fn new(
        root: PathBuf,
        host: AdapterHostContext,
        clock: Arc<dyn TimeSource>,
        world: WorldState,
        verifier: ArenaVerifier,
    ) -> Self {
        Self(Arc::new(Inner {
            root,
            host,
            clock,
            world,
            verifier,
            state: Mutex::default(),
        }))
    }
    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub(crate) fn configure(
        &self,
        base: Vec<ArenaTrackView>,
        updates: mpsc::Sender<Vec<ArenaTrackView>>,
    ) {
        let mut state = self.lock();
        state.base = base;
        state.updates = Some(updates);
    }
    pub(super) fn attach(
        &self,
        b: &Binding,
        generation: Uuid,
        out: Sender,
        calls: mpsc::Sender<Call>,
        voice_action: Option<String>,
        stop: CancellationToken,
    ) -> WireResult<(Registration, mpsc::Receiver<inbox::Delivery>)> {
        let mut r = self.lock();
        check(!r.clients.contains_key(&b.instance), "port_collision")?;
        let (incoming, events) = mpsc::channel(32);
        let c = Client {
            binding: b.clone(),
            generation,
            out,
            calls,
            stop,
            voice_action,
            account: None,
            state: "offline".into(),
            reason: None,
            peers: Default::default(),
            policy: Default::default(),
            revision: 0,
            session: None,
            retired: None,
            pending: Default::default(),
            next: 0,
            incoming,
            recent: Default::default(),
            messages: Default::default(),
            ring: None,
            pending_ring: None,
            rate: (Instant::now(), 0),
        };
        let scoped = c.has(ENDPOINT) || c.voice();
        r.clients.insert(b.instance.clone(), c);
        let guard = Registration {
            comm: self.clone(),
            id: b.instance.clone(),
            generation,
            scoped,
        };
        if scoped {
            self.refresh(&mut r);
        }
        Ok((guard, events))
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        let mut r = self.comm.lock();
        if r.clients
            .get(&self.id)
            .is_some_and(|c| c.generation == self.generation)
        {
            r.clients.remove(&self.id);
            if self.scoped {
                self.comm.refresh(&mut r);
            }
        }
    }
}
impl Registration {
    pub(super) fn scoped_observations(&self) -> bool {
        self.scoped
    }
    pub(super) fn receive(&self, p: wire::Port) -> WireResult<()> {
        let mut r = self.comm.lock();
        let c = r.clients.get_mut(&self.id).ok_or("stale_port")?;
        check(
            c.generation == self.generation
                && c.has(&p.channel)
                && p.channel != "native.v1"
                && p.json.len() <= 65536
                && (p.data.is_empty() || p.channel == MEDIA),
            "port_permission",
        )?;
        if c.rate.0.elapsed() >= Duration::from_secs(1) {
            c.rate = (Instant::now(), 0)
        }
        c.rate.1 += 1;
        check(c.rate.1 <= 192, "port_rate")?;
        let v: Value = serde_json::from_slice(&p.json).map_err(|_| "port_json")?;
        check(v.is_object(), "port_json")?;
        if p.id != 0 {
            if let Some((channel, tx)) = c.pending.remove(&p.id) {
                check(channel == p.channel, "port_reply")?;
                if channel == ENDPOINT && v["state"] == "connected" {
                    if let Some(l) = r
                        .links
                        .values_mut()
                        .find(|l| l.endpoint == self.id && l.connecting == Some(p.id))
                    {
                        l.connected = !l.closing;
                        l.connecting = None;
                    }
                }
                let _ = tx.send(v);
            }
            return Ok(());
        }
        match p.channel.as_str() {
            LOGIN | ENDPOINT if v["op"] == "profile" => {
                self.comm.profile(c, v)?;
                self.comm.refresh(&mut r);
                Ok(())
            }
            ENDPOINT => self.comm.inbound(&mut r, &self.id, &v),
            MEDIA => self.comm.media(&mut r, &self.id, &v, p),
            _ => Err("port_operation"),
        }
    }
}
