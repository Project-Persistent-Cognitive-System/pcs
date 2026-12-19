//! One child per binding, one owner of its pipes, one in-flight external effect.
//! Protocol errors are local to the instance. No plugin-supplied text in diagnostics.
use super::{
    bridge::{self, Call},
    services::Services,
};
use super::{
    check,
    package::{Action, Binding, Manifest, Runtime},
    Environment, Fault, Ready, Result,
};
use pcs_adapters::plugin_store::PluginStore;
use pcs_core::{
    action_ctx::ActionContext,
    error::PcsError,
    future::BoxFuture,
    ports::CapabilityPlugin,
    schema::{ActionDescriptor, ActionEnvelope, ActionExecutionReport, ArenaTrackView, ToolOutput},
    security::{ArenaKey, IntegrityLevel, SecurityLabel},
};
use pcs_plugin_ipc::{
    wire::{self, Body},
    Server,
};
use serde_json::json;
use std::{fs, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    process::Command,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(super) const TTL: Duration = Duration::from_secs(10);

pub(super) const MIN: IntegrityLevel = IntegrityLevel::PrincipalVerified;

pub(super) struct Remote {
    pub owner: String,
    pub action: Action,
    pub generation: Uuid,
    pub arena: ArenaKey,
    pub channel: Option<String>,
    pub effect: Option<String>,
    pub method: pcs_core::practice::Method,
    calls: mpsc::Sender<Call>,
    pub stop: CancellationToken,
}
fn failed(reason: Fault) -> PcsError {
    PcsError::Cancelled(format!("external action: {reason}"))
}

impl CapabilityPlugin for Remote {
    fn method(&self) -> Option<pcs_core::practice::Method> {
        (!self.action.continuous).then(|| self.method.clone())
    }
    fn accepts_arguments(&self, args: &serde_json::Value) -> bool {
        if args.is_null() {
            self.action.parameters.accepts(&json!({}))
        } else {
            self.action.parameters.accepts(args) && args.to_string().len() <= 65536
        }
    }
    fn assigned_resource(&self) -> Option<&str> {
        self.action.resource.as_deref()
    }
    fn plugin_id(&self) -> &str {
        &self.owner
    }
    fn continuous(&self) -> bool {
        self.action.continuous
    }
    fn available_actions(&self, arenas: &[ArenaTrackView]) -> Vec<ActionDescriptor> {
        if self.stop.is_cancelled() || !arenas.iter().any(|v| v.arena_key == self.arena) {
            return Vec::new();
        }
        vec![ActionDescriptor {
            action_id: format!("{}/{}", self.owner, self.generation)
                .as_str()
                .into(),
            track_id: Some(self.assigned_resource().unwrap_or(&self.owner).into()),
            // Keep untrusted manifest prose out of the instruction and schema planes.
            description: self.effect.as_ref().map_or_else(
                || format!("外部能力 {}，仅按已授权参数执行", self.owner),
                |effect| format!("外部能力 {effect}"),
            ),
            parameters_schema: json!(self.action.parameters),
            min_integrity: MIN,
        }]
    }
    fn execute(
        &self,
        mut envelope: ActionEnvelope,
        ctx: ActionContext,
    ) -> BoxFuture<'_, std::result::Result<ActionExecutionReport, PcsError>> {
        Box::pin(async move {
            if envelope.args.is_null() {
                envelope.args = json!({});
            }
            if self.stop.is_cancelled()
                || envelope.task_id != ctx.task_id
                || envelope.action_id.as_ref() != format!("{}/{}", self.owner, self.generation)
                || envelope.track_id.as_ref().map(AsRef::as_ref)
                    != Some(self.assigned_resource().unwrap_or(&self.owner))
                || !self.accepts_arguments(&envelope.args)
            {
                return Err(failed("invalid invocation"));
            }
            let revision = u64::from(self.continuous());
            let confidentiality = ctx.authorize_receiver(revision, &self.arena, MIN)?;
            let (reply, rx) = oneshot::channel();
            let request = wire::Execute {
                task: ctx.task_id.to_string(),
                action: self.action.name.clone(),
                args_json: serde_json::to_vec(&envelope.args)
                    .map_err(|_| failed("args"))?
                    .into(),
                continuous: self.continuous(),
                revision,
                ..Default::default()
            };
            self.calls
                .try_send(Call {
                    scope: None,
                    origin: pcs_core::bus::RequestOrigin::current(),
                    ctx,
                    request,
                    reply,
                })
                .map_err(|_| failed("busy"))?;
            let value = rx.await.map_err(|_| failed("closed"))?.map_err(failed)?;
            if self.stop.is_cancelled() {
                return Err(failed("revoked"));
            }
            Ok(ActionExecutionReport {
                delivery: None,
                summary: None,
                tool_output: Some(ToolOutput {
                    content: value,
                    label: SecurityLabel {
                        integrity: IntegrityLevel::UntrustedExternal,
                        confidentiality,
                    },
                }),
            })
        })
    }
}

fn command(
    b: &Binding,
    runtime: Runtime,
    path: &Path,
    files: &[std::path::PathBuf],
    root: &Path,
) -> Result<Command> {
    let mut cmd = Command::new(b.interpreter.as_deref().unwrap_or(path));
    cmd.env_clear();
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        cmd.env("SystemRoot", root);
    }
    match runtime {
        Runtime::Python => {
            cmd.args(["-I", "-B", "-u", "-X", "utf8"]).arg(path);
        }
        Runtime::Node => {
            let mut read = std::ffi::OsString::from("--allow-fs-read=");
            read.push(path);
            cmd.arg("--permission").arg("--allow-net").arg(read);
            for file in files {
                let mut read = std::ffi::OsString::from("--allow-fs-read=");
                read.push(file);
                cmd.arg(read);
            }
            if let Some(native) = &b.native_root {
                let private = super::communication::private_directory(root, b)?;
                cmd.env("PCS_NATIVE_ROOT", native)
                    .env("PCS_PRIVATE_ROOT", &private)
                    .arg("--allow-addons")
                    .arg("--allow-child-process");
                for (option, dir) in [
                    ("--allow-fs-read=", native),
                    ("--allow-fs-read=", &private),
                    ("--allow-fs-write=", &private),
                ] {
                    let mut arg = std::ffi::OsString::from(option);
                    arg.push(dir);
                    cmd.arg(arg);
                }
            }
            cmd.arg(path);
        }
        Runtime::Native => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                    .map_err(|_| "executable")?;
            }
        }
    }
    cmd.current_dir(path.parent().ok_or("path")?)
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW
    Ok(cmd)
}

pub(super) async fn serve(
    env: Environment,
    b: Binding,
    generation: Uuid,
    stop: CancellationToken,
    tx: oneshot::Sender<Ready>,
) -> Result<()> {
    let _revoke = stop.clone().drop_guard();
    let package = b.clone();
    let root = env.root.clone();
    let config = env.world.config.clone();
    let (dir, manifest, entry, activation, links) = tokio::task::spawn_blocking(move || {
        let (manifest, payload) = package.load(&root)?;
        let directory = super::settings::catalog(&config.load().config);
        let links = super::settings::links(&package, &manifest, &directory);
        if links.iter().any(super::settings::Link::missing) {
            return Err("unavailable_catalog_reference");
        }
        let activation = super::settings::activation(&root, &package, &manifest)?;
        let dir = tempfile::Builder::new()
            .prefix("pcs-extension-")
            .tempdir()
            .map_err(|_| "temporary_directory")?;
        let entry = dir.path().join(match manifest.runtime {
            Runtime::Python => "main.py",
            Runtime::Node => "main.mjs",
            Runtime::Native => {
                if cfg!(windows) {
                    "main.exe"
                } else {
                    "main"
                }
            }
        });
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&entry)
            .map_err(|_| "stage")?;
        std::io::Write::write_all(&mut file, &payload).map_err(|_| "stage")?;
        Ok::<_, Fault>((dir, manifest, entry, activation, links))
    })
    .await
    .map_err(|_| "stage")??;
    let arena = ArenaKey::from(b.arena.as_str());
    let ingress = if b.observe {
        Some(
            env.inputs
                .open([arena.clone()], stop.clone())
                .map_err(|_| "arena")?,
        )
    } else {
        None
    };
    let store = if b.storage {
        let namespace = format!("ext.{}.{}.{}", b.id, b.instance, b.arena);
        Some(
            PluginStore::open(
                &env.database,
                &namespace,
                manifest.state_schema.ok_or("schema")?,
                stop.clone(),
            )
            .await
            .map_err(|_| "storage")?,
        )
    } else {
        None
    };
    let mut inbox = super::communication::Inbox::new(&env.database, &b, stop.clone());
    let mut services = Services {
        arena,
        ingress,
        store,
        last_id: 0,
        instance: b.instance.clone(),
        budget: env.budget.clone(),
    };
    check(!stop.is_cancelled(), "revoked")?;
    let server = Server::bind(generation.to_string()).map_err(|_| "bind")?;
    let mut child = command(&b, manifest.runtime, &entry, &activation.files, &env.root)?
        .spawn()
        .map_err(|_| "spawn")?;
    let mut connection = None;
    let result = tokio::select! {biased;
        _=stop.cancelled()=>Ok(()),
        r=async {
            let mut stdin=child.stdin.take().ok_or("stdin")?;
            let accept=async {
                server.bootstrap().write(&mut stdin).await.map_err(|_|"handshake")?;
                drop(stdin);
                server.accept().await.map_err(|_|"handshake")
            };
            let client=tokio::select!{
                biased;
                _=child.wait()=>return Err("handshake"),
                accept=timeout(Duration::from_secs(5),accept)=>accept.map_err(|_|"handshake_timeout")??,
            };
            let conn=connection.insert(client);
            conn.control.try_send(Body::Activate(wire::Activate{
                id:b.id.clone(),instance:b.instance.clone(),version:manifest.version.clone(),
                arena:b.arena.clone(),offline:env.offline,observe:b.observe,actions:b.actions.clone(),
                features:b.features.clone(),storage:b.storage,settings_json:activation.settings.into()
            })).map_err(|_|"activate")?;
            timeout(TTL,async {
                for _ in 0..32 {
                    tokio::select! {
                        ack=conn.control.recv()=>return check(matches!(ack,Ok(Body::Activated(_))),"activation_protocol"),
                        request=conn.data.recv()=>{
                            let frame=request.map_err(|_|"activation_protocol")?;
                            check(matches!(frame,Body::Load(_)|Body::Save(_)),"activation_protocol")?;
                            conn.data.send(services.handle(frame,None).await?).await.map_err(|_|"activation_reply")?;
                        }
                    }
                }
                Err("activation_limit")
            }).await.map_err(|_|"activation_timeout")??;
            let (calls,rx)=mpsc::channel(1);
            let voice=manifest.actions.iter().find(|a|a.continuous && a.resource.as_deref()==Some("speech") && b.actions.contains(&a.name)).map(|a|a.name.clone());
            // A linked speech action has no standalone receiver. Only the host
            // may issue its per-call session, never a model-supplied argument.
            let mut capabilities=exports(&b,manifest,generation,&calls,&stop,&links);
            if b.features.iter().any(|f|f=="media.v1") && b.settings["realtime"]==true {
                capabilities.retain(|cap|Some(&cap.action.name)!=voice.as_ref());
            }
            let (activate,start)=oneshot::channel();
            tx.send(Ready{capabilities,activate,links}).map_err(|_|"host_closed")?;
            start.await.map_err(|_|"activation")?;
            conn.control.try_send(Body::Start(wire::Empty{})).map_err(|_|"start")?;
            let (requests,worker)=mpsc::channel(4);
            let replies=conn.data.sender();
            let (ports,events)=env.comms.attach(&b,generation,replies.clone(),calls,voice,stop.clone())?;
            tokio::select!{
                event=inbox.run(&ports,events)=>event,
                service=services.run(worker,replies)=>service,
                _=child.wait()=>Err("exit"),
                event=bridge::dispatch(conn,rx,requests,&env,&b,&activation.usage,&ports)=>event,
            }
        }=>r
    };
    stop.cancel();
    if let Some(conn) = connection.as_ref() {
        let _ = conn.control.try_send(Body::Stop(wire::Empty {}));
    }
    if !matches!(
        timeout(Duration::from_secs(1), child.wait()).await,
        Ok(Ok(_))
    ) {
        let _ = child.kill().await;
    }
    drop(connection);
    inbox.drain().await?;
    if let Some(store) = services.store {
        store.drain().await.map_err(|_| "drain")?;
    }
    drop(dir);
    result
}

fn exports(
    b: &Binding,
    m: Manifest,
    generation: Uuid,
    calls: &mpsc::Sender<Call>,
    stop: &CancellationToken,
    links: &[super::settings::Link],
) -> super::Capabilities {
    m.actions
        .into_iter()
        .filter(|a| b.actions.contains(&a.name))
        .map(|action| {
            let owner = format!("ext.{}.{}", b.instance, action.name);
            let effect = b.effects.get(&action.name).cloned();
            let channel = b.shares.get(&action.name).cloned();
            let equivalent = effect.as_ref().map(|approved| {
                super::routes::fingerprint(&json!([
                    approved,
                    action.resource,
                    action.flow,
                    action.parameters,
                    channel
                ]))
            });
            let identity = super::routes::fingerprint(&json!([
                owner,
                b.sha256,
                b.arena,
                b.settings,
                links,
                b.interpreter,
                b.storage,
                b.observe,
                b.projections,
                channel,
                effect
            ]));
            let identity = if b.features.is_empty() {
                identity
            } else {
                super::routes::fingerprint(&json!([identity, b.features, b.native_root]))
            };
            Arc::new(Remote {
                owner,
                effect,
                channel,
                method: pcs_core::practice::Method {
                    identity,
                    equivalent,
                },
                action,
                generation,
                arena: ArenaKey::from(b.arena.as_str()),
                calls: calls.clone(),
                stop: stop.clone(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests;
