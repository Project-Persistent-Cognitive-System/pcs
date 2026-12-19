use super::*;

pub(super) struct Link {
    pub endpoint: String,
    pub peer: String,
    pub voice: String,
    pub task: Uuid,
    pub connected: bool,
    pub(super) connecting: Option<u64>,
    pub(super) closing: bool,
    arena: ArenaKey,
    origin: String,
    ctx: ActionContext,
    ready: Option<oneshot::Sender<()>>,
    sent: [u64; 2],
    pending: VecDeque<u64>,
    pub(super) consumed: u64,
}
impl Link {
    pub(super) fn live(&self, r: &Registry) -> bool {
        let Some((id, peer, g, _)) = r.dynamic.get(&self.arena) else {
            return false;
        };
        let Some(c) = r.clients.get(id) else {
            return false;
        };
        let granted = if self.origin == "dial" {
            g.dial
        } else {
            g.answer
        };
        granted
            && id == &self.endpoint
            && peer == &self.peer
            && c.has(MEDIA)
            && c.has(ENDPOINT)
            && r.voice(c).is_some_and(|v| v.binding.instance == self.voice)
            && !self.ctx.cancellation_token().is_cancelled()
            && self.ctx.check_receipt_scope(&self.arena, MIN).is_ok()
    }
}
impl Registry {
    pub(super) fn close(&mut self, session: &str, hangup: bool) {
        let Some(l) = self.links.get_mut(session) else {
            return;
        };
        if l.closing {
            return;
        }
        l.closing = true;
        l.ready.take();
        l.connecting = None;
        l.connected = false;
        if let Some(v) = self.clients.get(&l.voice) {
            if send(&v.out, MEDIA, 0, &json!({"op":"closed","session":session})).is_err() {
                v.stop.cancel();
            }
        }
        if hangup {
            if let Some(c) = self.clients.get(&l.endpoint) {
                if send(
                    &c.out,
                    ENDPOINT,
                    0,
                    &json!({"op":"hangup","session":session,"peer":l.peer}),
                )
                .is_err()
                {
                    c.stop.cancel();
                }
            }
        }
    }
    fn offered(&self, key: &ArenaKey, op: &str) -> bool {
        let Some((id, peer, g, _)) = self.dynamic.get(key) else {
            return false;
        };
        let Some(c) = self.clients.get(id) else {
            return false;
        };
        let active = self.links.values().find(|l| l.endpoint == *id);
        if op == "hangup" {
            return active.is_some_and(|l| l.peer == *peer && !l.closing);
        }
        // The coordinator revalidates live leases against each new catalog.
        // Retain the owning action until its matching task has closed.
        if let Some(l) = active {
            return l.arena == *key && l.origin == op && l.live(self);
        }
        let ringing = c.ring.as_ref().is_some_and(|(p, _)| p == peer);
        if op == "decline" {
            return ringing && g.answer;
        }
        let Some(v) = self.voice(c) else { return false };
        c.has(MEDIA)
            && !self.links.values().any(|l| l.voice == v.binding.instance)
            && match op {
                "dial" => g.dial && c.ring.is_none() && c.pending_ring.is_none(),
                "answer" => g.answer && ringing,
                _ => false,
            }
    }
}
struct OperationPlugin {
    comm: Comms,
    op: &'static str,
    name: &'static str,
    description: &'static str,
}
fn inactive() -> PcsError {
    PcsError::Cancelled("communication session unavailable".into())
}
struct Lease(Comms, String);
impl Drop for Lease {
    fn drop(&mut self) {
        let mut r = self.0.lock();
        r.close(&self.1, true);
        r.links.remove(&self.1);
        self.0.refresh(&mut r);
    }
}
impl Comms {
    pub(crate) fn capabilities(&self) -> Vec<Arc<dyn CapabilityPlugin>> {
        [
            ("dial", "comm.dial", "Call this contact by voice"),
            ("answer", "comm.answer", "Answer the incoming voice call"),
            ("decline", "comm.decline", "Decline the incoming voice call"),
            ("hangup", "comm.hangup", "End this voice call"),
        ]
        .into_iter()
        .map(|(op, name, description)| {
            Arc::new(OperationPlugin {
                comm: self.clone(),
                op,
                name,
                description,
            }) as Arc<dyn CapabilityPlugin>
        })
        .collect()
    }
    pub(super) fn media(
        &self,
        r: &mut Registry,
        id: &str,
        v: &Value,
        p: wire::Port,
    ) -> WireResult<()> {
        let session = field(v, "session")?;
        let Some(l) = r.links.get(session) else {
            return Ok(());
        };
        check(id == l.endpoint || id == l.voice, "media_owner")?;
        if l.closing {
            return Ok(());
        }
        if !l.live(r) {
            r.close(session, true);
            return Ok(());
        }
        let op = field(v, "op")?;
        let from_voice = id == l.voice;
        let to = if from_voice { &l.endpoint } else { &l.voice };
        let out = &r.clients.get(to).ok_or("media_peer")?.out;
        let l = r.links.get_mut(session).ok_or("session")?;
        if op == "ready" && from_voice && p.data.is_empty() {
            if let Some(tx) = l.ready.take() {
                let _ = tx.send(());
            }
            return Ok(());
        }
        if op == "closed" {
            r.close(session, from_voice);
            return Ok(());
        }
        if !l.connected {
            return Ok(());
        }
        let seq = v["seq"].as_u64().unwrap_or_default();
        match op {
            "pcm" if p.data.len() == 640 && v.as_object().is_some_and(|o| o.len() == 3) => {
                let n = usize::from(from_voice);
                if l.sent[n].checked_add(1) != Some(seq) || from_voice && l.pending.len() >= 12 {
                    r.close(session, true);
                    return Ok(());
                }
                l.sent[n] = seq;
                if from_voice {
                    l.pending.push_back(seq);
                }
            }
            "consumed"
                if !from_voice
                    && p.data.is_empty()
                    && v.as_object().is_some_and(|o| o.len() == 3) =>
            {
                let Some(n) = l.pending.iter().position(|s| *s == seq) else {
                    return Ok(());
                };
                l.pending.remove(n);
                l.consumed += 1;
            }
            "flush"
                if from_voice
                    && p.data.is_empty()
                    && v.as_object().is_some_and(|o| o.len() == 2) =>
            {
                l.pending.clear()
            }
            _ => return Err("media_frame"),
        }
        if out.try_send(Body::Port(p)).is_err() {
            r.close(session, true);
        }
        Ok(())
    }
}
impl CapabilityPlugin for OperationPlugin {
    fn plugin_id(&self) -> &str {
        self.name
    }
    fn continuous(&self) -> bool {
        matches!(self.op, "answer" | "dial")
    }
    fn accepts_arguments(&self, args: &Value) -> bool {
        args.is_null()
            || args.as_object().is_some_and(|o| {
                o.is_empty()
                    || self.continuous()
                        && o.len() == 1
                        && o.get("instruction")
                            .and_then(Value::as_str)
                            .is_some_and(|s| s.len() <= 2048)
            })
    }
    fn available_actions(&self, arenas: &[ArenaTrackView]) -> Vec<ActionDescriptor> {
        let r = self.comm.lock();
        if !arenas.iter().any(|a| r.offered(&a.arena_key, self.op)) {
            return Vec::new();
        }
        let properties = if self.continuous() {
            json!({"instruction":{"type":"string"}})
        } else {
            json!({})
        };
        vec![ActionDescriptor {
            action_id: self.name.into(),
            track_id: self.continuous().then(|| "duplex".into()),
            description: self.description.into(),
            min_integrity: MIN,
            parameters_schema: json!({"type":"object","properties":properties,"additionalProperties":false}),
        }]
    }
    fn execute(
        &self,
        e: ActionEnvelope,
        ctx: ActionContext,
    ) -> BoxFuture<'_, Result<ActionExecutionReport, PcsError>> {
        Box::pin(async move {
            if e.task_id != ctx.task_id
                || e.action_id.as_ref() != self.name
                || !self.accepts_arguments(&e.args)
            {
                return Err(inactive());
            }
            let key = self
                .comm
                .0
                .world
                .execution
                .load()
                .running_tasks
                .get(&ctx.task_id)
                .ok_or_else(inactive)?
                .arena_key
                .clone();
            let confidentiality =
                ctx.authorize_receiver(u64::from(self.continuous()), &key, MIN)?;
            let tool_output = if self.continuous() {
                Some(pcs_core::schema::ToolOutput {
                    content: self.open(key, e.args, ctx).await?,
                    label: SecurityLabel {
                        integrity: MIN,
                        confidentiality,
                    },
                })
            } else {
                self.control(key, &ctx).await?;
                None
            };
            Ok(ActionExecutionReport {
                delivery: None,
                summary: None,
                tool_output,
            })
        })
    }
}
impl OperationPlugin {
    async fn control(&self, key: ArenaKey, ctx: &ActionContext) -> Result<(), PcsError> {
        let rx = {
            let mut r = self.comm.lock();
            if !r.offered(&key, self.op) {
                return Err(inactive());
            }
            ctx.authorize_receiver(0, &key, MIN)?;
            if self.op == "hangup" {
                let session = r
                    .links
                    .iter()
                    .find(|(_, l)| l.arena == key)
                    .map(|(id, _)| id.clone())
                    .ok_or_else(inactive)?;
                r.close(&session, true);
                self.comm.refresh(&mut r);
                return Ok(());
            }
            let (id, peer, _, _) = r.dynamic.get(&key).cloned().ok_or_else(inactive)?;
            let c = r.clients.get_mut(&id).ok_or_else(inactive)?;
            let (_, call) = c.ring.clone().ok_or_else(inactive)?;
            let rx = c
                .rpc(
                    ENDPOINT,
                    json!({"op":"decline","session":Uuid::now_v7(),"peer":peer,"call":call}),
                )
                .map_err(|_| inactive())?;
            c.ring = None;
            self.comm.refresh(&mut r);
            rx
        };
        if reply(rx).await.map_err(|_| inactive())?["state"] != "declined" {
            return Err(inactive());
        }
        Ok(())
    }
    async fn open(
        &self,
        key: ArenaKey,
        args: Value,
        ctx: ActionContext,
    ) -> Result<Value, PcsError> {
        let session = Uuid::now_v7().to_string();
        let (ready, wait) = oneshot::channel();
        let (tx, mut result) = oneshot::channel();
        let cancel = ctx.cancellation_token();
        let ring = {
            let mut r = self.comm.lock();
            if !r.offered(&key, self.op) || r.links.values().any(|l| l.arena == key) {
                return Err(inactive());
            }
            let (id, peer, _, _) = r.dynamic.get(&key).cloned().ok_or_else(inactive)?;
            let c = r.clients.get(&id).ok_or_else(inactive)?;
            let ring = c.ring.clone();
            let v = r.voice(c).ok_or_else(inactive)?;
            let mut body = json!({"media_session":session});
            if let Some(instruction) = args.get("instruction") {
                body["instruction"] = instruction.clone();
            }
            let voice = v.binding.instance.clone();
            let request = wire::Execute {
                task: ctx.task_id.to_string(),
                action: v.voice_action.clone().ok_or_else(inactive)?,
                revision: 1,
                continuous: true,
                args_json: serde_json::to_vec(&body).map_err(|_| inactive())?.into(),
                ..Default::default()
            };
            v.calls
                .try_send(Call {
                    scope: Some(key.clone()),
                    ctx: ctx.clone(),
                    origin: pcs_core::bus::RequestOrigin::current(),
                    request,
                    reply: tx,
                })
                .map_err(|_| inactive())?;
            r.links.insert(
                session.clone(),
                Link {
                    endpoint: id,
                    peer,
                    voice,
                    arena: key.clone(),
                    origin: self.op.into(),
                    task: ctx.task_id,
                    ctx: ctx.clone(),
                    connected: false,
                    connecting: None,
                    closing: false,
                    ready: Some(ready),
                    sent: [0; 2],
                    pending: VecDeque::new(),
                    consumed: 0,
                },
            );
            self.comm.refresh(&mut r);
            ring
        };
        let _lease = Lease(self.comm.clone(), session.clone());
        tokio::select! {
            _=cancel.cancelled()=>return Err(inactive()),
            ok=tokio::time::timeout(Duration::from_secs(10),wait)=>ok.map_err(|_|inactive())?.map_err(|_|inactive())?,
            _=&mut result=>return Err(inactive())
        }
        let rx = {
            let mut r = self.comm.lock();
            ctx.authorize_receiver(1, &key, MIN)?;
            let l = r
                .links
                .get(&session)
                .filter(|l| !l.closing && l.live(&r))
                .ok_or_else(inactive)?;
            let (id, peer) = (l.endpoint.clone(), l.peer.clone());
            let c = r
                .clients
                .get_mut(&id)
                .filter(|c| c.ring == ring)
                .ok_or_else(inactive)?;
            let rx=c.rpc(ENDPOINT,json!({"op":self.op,"session":session,"call":ring.map(|(_,call)|call),"peer":peer})).map_err(|_|inactive())?;
            c.ring = None;
            let rpc = c.next;
            r.links.get_mut(&session).ok_or_else(inactive)?.connecting = Some(rpc);
            rx
        };
        let response = tokio::select! {
            _=cancel.cancelled()=>return Err(inactive()),
            v=reply(rx)=>v.map_err(|_|inactive())?,
            _=&mut result=>return Err(inactive())
        };
        if response["state"] != "connected" {
            return Err(inactive());
        }
        {
            let r = self.comm.lock();
            if !r
                .links
                .get(&session)
                .is_some_and(|l| l.connected || l.closing)
            {
                return Err(inactive());
            }
        }
        tokio::select! {
            _=cancel.cancelled()=>return Err(inactive()),
            value=result=>{value.map_err(|_|inactive())?.map_err(|_|inactive())?;}
        }
        let r = self.comm.lock();
        let l = r.links.get(&session).ok_or_else(inactive)?;
        // Only return host-observed quantities. Never forward arbitrary plugin result JSON.
        let evidence = if l.consumed > 0 {
            "endpoint_acknowledged"
        } else {
            "none"
        };
        Ok(json!({"evidence":evidence,"rate":16000,
            "samples":{"input":l.sent[0]*320,"output":l.sent[1]*320,"consumed":l.consumed*320}}))
    }
}
