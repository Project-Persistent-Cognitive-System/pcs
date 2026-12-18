//! Single owner of the current task. Control never waits for a data-channel write.
use super::{
    check,
    package::Binding,
    policy::EvidenceLog,
    process::{MIN, TTL},
    services::Request,
    Environment, Result,
};
use pcs_core::{action_ctx::ActionContext, schema::ActivityPhase, security::ArenaKey};
use pcs_modules::cortices::{compiler::disposition, projection::ViewLease};
use pcs_plugin_ipc::{
    expires_ms,
    wire::{self, Body, ContextView, Phase},
    Channel, Connection,
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{sleep_until, Instant},
};
use tokio_util::sync::CancellationToken;

pub(super) struct Call {
    /// Only a host-owned media link can supply a scoped receiver.
    pub scope: Option<ArenaKey>,
    pub origin: Option<pcs_core::bus::RequestOrigin>,
    pub ctx: ActionContext,
    pub request: wire::Execute,
    pub reply: oneshot::Sender<Result<Value>>,
}

fn minimum(scope: &Option<ArenaKey>) -> pcs_core::security::IntegrityLevel {
    if scope.is_some() {
        pcs_core::security::IntegrityLevel::UntrustedExternal
    } else {
        MIN
    }
}
struct Active {
    call: Call,
    deadline: Instant,
    cancel: CancellationToken,
    phase: Phase,
    revoking: bool,
    committed: u64,
    view: Option<Arc<ViewLease>>,
    projected: ContextView,
    evidence: EvidenceLog,
}

fn project(env: &Environment, b: &Binding, run: &Active) -> Result<ContextView> {
    let mut view = ContextView {
        version: run.projected.version,
        ..Default::default()
    };
    let Some(lease) = &run.view else {
        return Ok(view);
    };
    let execution = env.world.execution.load();
    let task = execution
        .running_tasks
        .get(&run.call.ctx.task_id)
        .ok_or("stale_task")?;
    let state = task.activity.as_ref().ok_or("discrete")?;
    check(
        state.revision == run.call.request.revision
            && task.arena_key.as_ref()
                == run
                    .call
                    .scope
                    .as_ref()
                    .map_or(b.arena.as_str(), AsRef::as_ref),
        "stale_view",
    )?;
    view.intent = state.instruction.clone();
    let mind = env.world.mind.load();
    let extra = lease.changes.borrow();
    for field in &b.projections {
        match field.as_str() {
            "style" => {
                view.style = env
                    .world
                    .config
                    .load()
                    .persona
                    .speaking_style
                    .chars()
                    .take(512)
                    .collect()
            }
            "mood" => view.mood = disposition(&mind, &task.label).join(" "),
            "goals" => {
                view.goals = mind
                    .temporal_goals
                    .iter()
                    .filter(|g| {
                        g.progress.arena.as_ref() == Some(&task.arena_key)
                            && g.visible_in(&task.arena_key, &task.label)
                            && g.progress
                                .estimates
                                .iter()
                                .any(|e| e.action == task.action_id)
                    })
                    .take(3)
                    .map(|g| g.description.chars().take(200).collect())
                    .collect()
            }
            "memories" => view.memories.clone_from(&extra.memories),
            "decisions" => view.decisions.clone_from(&extra.decisions),
            _ => return Err("projection"),
        }
    }
    Ok(view)
}

impl Active {
    fn open(env: &Environment, b: &Binding, call: Call, data: &Channel) -> Result<Self> {
        let task_id = call.ctx.task_id;
        let granted = |name: &str| b.projections.iter().any(|f| f == name);
        let view = if call.request.continuous {
            let snapshot = env.world.execution.load();
            let task = snapshot.running_tasks.get(&task_id).ok_or("stale_task")?;
            Some(Arc::new(
                env.views
                    .register(task, granted("memories"), granted("decisions"))
                    .ok_or("duplicate_task")?,
            ))
        } else {
            None
        };
        let mut run = Self {
            cancel: call.ctx.cancellation_token(),
            call,
            deadline: Instant::now() + TTL,
            phase: Phase::Running,
            revoking: false,
            committed: 0,
            view,
            projected: Default::default(),
            evidence: Default::default(),
        };
        let mut current = project(env, b, &run)?;
        current.version = 1;
        run.projected = current.clone();
        let request = &mut run.call.request;
        request.context = Some(current);
        request.expires_ms = expires_ms(TTL);
        run.call
            .ctx
            .authorize_receiver(
                request.revision,
                &run.call
                    .scope
                    .clone()
                    .unwrap_or_else(|| b.arena.as_str().into()),
                minimum(&run.call.scope),
            )
            .map_err(|_| "revoked")?;
        data.try_send(Body::Execute(request.clone()))
            .map_err(|_| "backpressure")?;
        Ok(run)
    }

    fn refresh(&mut self, env: &Environment, b: &Binding, data: &Channel) -> Result<()> {
        if self.revoking || self.phase != Phase::Running || self.view.is_none() {
            return Ok(());
        }
        let mut next = project(env, b, self)?;
        if self.projected != next {
            self.call
                .ctx
                .authorize_receiver(
                    self.call.request.revision,
                    &self
                        .call
                        .scope
                        .clone()
                        .unwrap_or_else(|| b.arena.as_str().into()),
                    minimum(&self.call.scope),
                )
                .map_err(|_| "revoked")?;
            next.version = next.version.checked_add(1).ok_or("view_version")?;
            data.try_send(Body::Project(wire::Project {
                task: self.call.request.task.clone(),
                revision: self.call.request.revision,
                context: Some(next.clone()),
            }))
            .map_err(|_| "backpressure")?;
            self.projected = next;
        }
        Ok(())
    }

    fn abort(&mut self, control: &Channel) -> Result<()> {
        check(!self.revoking, "cancellation_timeout")?;
        self.revoking = true;
        self.view = None;
        self.deadline = Instant::now() + Duration::from_millis(200);
        control
            .try_send(Body::Revoke(wire::Revoke {
                task: self.call.request.task.clone(),
            }))
            .map_err(|_| "revoke")
    }

    async fn control(&mut self, body: Body, control: &Channel, arena: &ArenaKey) -> Result<()> {
        if self.revoking {
            return Ok(());
        }
        let req = &mut self.call.request;
        check(
            req.continuous && self.phase != Phase::Yielding,
            "unexpected_grant",
        )?;
        let mut instruction = self.projected.intent.clone();
        let renewal = match body {
            Body::Renew(r) => {
                check(
                    r.task == req.task && r.revision == req.revision,
                    "stale_renewal",
                )?;
                if self.phase != Phase::Running {
                    return self.abort(control);
                }
                true
            }
            Body::Boundary(r) => {
                check(
                    r.task == req.task
                        && r.revision == req.revision
                        && r.committed >= self.committed,
                    "stale_boundary",
                )?;
                let result = tokio::select! {
                    biased;
                    _=self.cancel.cancelled()=>None,
                    _=sleep_until(self.deadline)=>None,
                    r=self.call.ctx.boundary(r.revision,r.committed,r.blocked)=>r.ok()
                };
                let Some(state) = result else {
                    return self.abort(control);
                };
                if state.revision != req.revision {
                    self.evidence.previous = Some((req.revision, state.committed));
                }
                req.revision = state.revision;
                self.committed = state.committed;
                self.phase = match state.phase {
                    ActivityPhase::Running => Phase::Running,
                    ActivityPhase::Blocked => Phase::Blocked,
                    ActivityPhase::Yielding => Phase::Yielding,
                };
                instruction = state.instruction;
                false
            }
            _ => return Err("unexpected_control"),
        };
        if self.phase == Phase::Running
            && self
                .call
                .ctx
                .authorize_receiver(req.revision, arena, minimum(&self.call.scope))
                .is_err()
        {
            return self.abort(control);
        }
        let duration = if self.phase == Phase::Yielding {
            Duration::from_secs(1)
        } else {
            TTL
        };
        self.deadline = Instant::now() + duration;
        control
            .try_send(Body::Grant(wire::Grant {
                task: req.task.clone(),
                revision: req.revision,
                instruction,
                phase: self.phase as i32,
                renewal,
                expires_ms: expires_ms(duration),
            }))
            .map_err(|_| "grant")
    }

    fn finish(self, m: wire::Outcome, arena: &ArenaKey) -> Result<()> {
        let req = &self.call.request;
        check(req.task == m.task, "stale_result")?;
        let live = !self.revoking
            && Instant::now() < self.deadline
            && req.revision == m.revision
            && self
                .call
                .ctx
                .check_receipt_scope(arena, minimum(&self.call.scope))
                .is_ok();
        // Yield permits a terminal receipt for the committed prefix, never a new action.
        let result = if live && m.ok && m.value_json.len() <= 65536 {
            if self.phase == Phase::Yielding {
                Ok(serde_json::json!({"yielded":true,"committed":self.committed}))
            } else if self.phase == Phase::Running
                && self
                    .call
                    .ctx
                    .authorize_receiver(req.revision, arena, minimum(&self.call.scope))
                    .is_ok()
            {
                serde_json::from_slice(&m.value_json).map_err(|_| "invalid_result")
            } else {
                Err("inactive")
            }
        } else {
            Err("failed_or_revoked")
        };
        tracing::debug!(task=%req.task,external_claimed=self.evidence.executed(),external_units=self.evidence.usage,"untrusted plugin accounting");
        let _ = self.call.reply.send(result);
        Ok(())
    }
}

struct Rate {
    start: Instant,
    frames: u32,
}
impl Rate {
    fn record(&mut self) -> Result<()> {
        if self.start.elapsed() >= Duration::from_secs(1) {
            self.start = Instant::now();
            self.frames = 0;
        }
        self.frames += 1;
        check(self.frames <= 64, "frame_rate")
    }
}

pub(super) async fn dispatch(
    conn: &mut Connection,
    mut calls: mpsc::Receiver<Call>,
    requests: mpsc::Sender<Request>,
    env: &Environment,
    b: &Binding,
    usage: &super::package::Usage,
    ports: &super::communication::Registration,
) -> Result<()> {
    let mut arena: ArenaKey = b.arena.as_str().into();
    let mut current: Option<Active> = None;
    let mut control_rate = Rate {
        start: Instant::now(),
        frames: 0,
    };
    let mut data_rate = Rate {
        start: Instant::now(),
        frames: 0,
    };
    let mut mind = env.world.mind.subscribe();
    let mut config = env.world.config.subscribe();
    let mut updates: Option<watch::Receiver<pcs_modules::cortices::projection::Contributions>> =
        None;
    let mut previous = String::new();
    loop {
        let expired = async {
            let Some(run) = &current else {
                return std::future::pending().await;
            };
            tokio::select! {
                _=run.cancel.cancelled(),if !run.revoking=>(),
                _=sleep_until(run.deadline)=>(),
            }
        };
        let changed = async {
            let Some(rx) = &mut updates else {
                return std::future::pending::<()>().await;
            };
            tokio::select! {_=rx.changed()=>(),_=mind.changed()=>(),_=config.changed()=>()}
        };
        tokio::select! {
            biased;
            _=expired=>{
                updates=None;
                current.as_mut().ok_or("unbound")?.abort(&conn.control)?;
            }
            control=conn.control.recv()=>{
                control_rate.record()?;
                let frame=control.map_err(|_|"control")?;
                if matches!(&frame,Body::Renew(r) if !previous.is_empty() && r.task==previous){continue;}
                let run=current.as_mut().ok_or("unbound_control")?;
                run.control(frame,&conn.control,&arena).await?;
                if run.revoking {updates=None;}
                run.refresh(env,b,&conn.data)?;
            }
            next=calls.recv()=>{
                let call=next.ok_or("closed")?;
                let target = call.scope.clone().unwrap_or_else(||b.arena.as_str().into());
                if current.is_some() || call.reply.is_closed() || call.ctx.authorize_receiver(call.request.revision,&target,minimum(&call.scope)).is_err(){
                    let _=call.reply.send(Err("busy_or_revoked"));
                    continue;
                }
                arena=target;
                let active=Active::open(env,b,call,&conn.data)?;
                if !b.projections.is_empty(){updates=active.view.as_ref().map(|v|v.changes.clone());}
                current=Some(active);
            }
            frame=conn.data.recv()=>{
                let body=frame.map_err(|_|"data")?;
                if let Body::Port(p)=body {
                    ports.receive(p)?;
                    continue;
                }
                data_rate.record()?;
                match body{
                    Body::Result(outcome)=>{
                        previous=outcome.task.clone();
                        updates=None;
                        current.take().ok_or("unbound_result")?.finish(outcome,&arena)?;
                    }
                    Body::Report(r)=>{
                        let run=current.as_mut().ok_or("unbound_report")?;
                        check(r.task==run.call.request.task && run.call.request.continuous,"stale_report")?;
                        let ceiling=(run.revoking||run.phase!=Phase::Running).then_some(run.committed);
                        run.evidence.accept(r,run.call.request.revision,ceiling)?;
                    }
                    Body::Usage(u)=>{
                        let run=current.as_mut().ok_or("unbound_usage")?;
                        check(u.task==run.call.request.task,"stale_usage")?;
                        run.evidence.usage=run.evidence.usage.saturating_add(u.units);
                        let origin=run.call.origin.as_ref().filter(|o| o.task==Some(run.call.ctx.task_id) && o.arena==arena);
                        env.telemetry.publish(pcs_core::bus::TelemetryEvent::PluginUsage {
                            task_id:run.call.ctx.task_id, wave_id:origin.and_then(|o|o.wave),
                            arena_key:arena.clone(), instance:b.instance.clone(),
                            provider_id:usage.provider.clone(),model_id:usage.model.clone(),
                            units:u.units,audio_ms:usage.audio_ms,offline:usage.simulated,
                        });
                    }
                    Body::Observe(o) if ports.scoped_observations() => {
                        let seq = current.as_ref().filter(|r|r.call.scope.is_some() && !r.revoking && r.phase==Phase::Running && r.call.request.task==o.task && o.attachments.is_empty() && b.observe)
                            .and_then(|r|{
                                let seq=ports.transcript(r.call.ctx.task_id,&o.content)?;
                                r.view.as_ref()?.link(seq);
                                Some(seq)
                            });
                        conn.data.try_send(Body::Reply(wire::Reply{id:o.id,ok:seq.is_some(),value_json:serde_json::to_vec(&seq).map_err(|_|"seq")?.into(),error:String::new()})).map_err(|_|"backpressure")?;
                    }
                    service=>{
                        let link=if let Body::Observe(o)=&service {
                            current.as_ref().filter(|run|o.task==run.call.request.task && !run.revoking && run.phase!=Phase::Yielding)
                                .and_then(|run|run.view.as_ref().map(Arc::downgrade))
                        }else{None};
                        requests.try_send((service,link)).map_err(|_|"service_backpressure")?;
                    }
                }
            }
            _=changed=>{
                if let Some(run)=current.as_mut(){run.refresh(env,b,&conn.data)?;}
            }
        }
    }
}
