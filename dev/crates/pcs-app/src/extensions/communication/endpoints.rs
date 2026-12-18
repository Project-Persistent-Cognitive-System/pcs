use super::*;

impl Comms {
    /// An ACL change rotates the affected receiver even if the arena name is stable.
    pub(super) fn refresh(&self, r: &mut Registry) {
        let mut next = BTreeMap::new();
        let mut views = r.base.clone();
        for (id, c) in &r.clients {
            if !c.has(ENDPOINT) || c.account.is_none() {
                continue;
            }
            for p in c.peers.values() {
                let g = c.grants(p);
                if g == access::Grants::default() {
                    continue;
                }
                let key = c.arena(p);
                let value = (id.clone(), p.id.clone(), g, c.generation);
                let clearance = ConfidentialityScope::ArenaScoped(key.clone());
                if r.dynamic.get(&key) != Some(&value)
                    && self
                        .0
                        .host
                        .arena_registrar
                        .mint_or_rotate(key.clone(), clearance.clone())
                        .is_err()
                {
                    continue;
                }
                let mut tracks = Vec::new();
                if g.reply {
                    tracks.push(TrackId::from("speech"))
                }
                if g.answer || g.dial {
                    tracks.push(TrackId::from("duplex"))
                }
                views.push(ArenaTrackView {
                    arena_key: key.clone(),
                    clearance,
                    tracks: tracks.into(),
                });
                next.insert(key, value);
            }
        }
        for key in r.dynamic.keys() {
            if !next.contains_key(key) {
                self.0.host.arena_registrar.revoke(key);
            }
        }
        r.dynamic = next;
        let invalid: Vec<_> = r
            .links
            .iter()
            .filter(|(_, l)| !l.live(r))
            .map(|(id, _)| id.clone())
            .collect();
        for id in invalid {
            r.close(&id, true);
        }
        let Some(tx) = r.updates.clone() else { return };
        // One waiter, one latest snapshot. Revocation itself is synchronous above.
        if r.deferred.is_some() {
            r.deferred = Some(views);
            return;
        }
        if let Err(mpsc::error::TrySendError::Full(views)) = tx.try_send(views) {
            r.deferred = Some(views);
            let inner = Arc::downgrade(&self.0);
            tokio::spawn(async move {
                if let Ok(permit) = tx.reserve().await {
                    if let Some(inner) = inner.upgrade() {
                        let comm = Comms(inner);
                        let mut r = comm.lock();
                        if let Some(snapshot) = r.deferred.take() {
                            permit.send(snapshot);
                        }
                    }
                }
            });
        }
    }
    fn perceive(
        &self,
        c: &mut Client,
        peer: &str,
        sender: &str,
        event: &str,
        text: &str,
    ) -> Option<u64> {
        if text.trim().is_empty() || text.len() > 16384 || !c.binding.observe {
            return None;
        }
        let p = c.peers.get(peer)?;
        let key = c.arena(p);
        let cap = self.0.host.arena_registrar.get_active_cap(&key)?;
        let fingerprint = hash(&[key.as_ref(), event]);
        if c.recent.contains(&fingerprint) {
            return None;
        }
        c.messages.retain(|t| t.elapsed() < Duration::from_secs(5));
        if c.messages.len() >= 32 {
            return None;
        }
        c.messages.push_back(Instant::now());
        let anchor = hash(&[key.as_ref(), sender]);
        let frame = self
            .0
            .host
            .percept_router
            .route(
                &cap,
                Percept {
                    attachments: Vec::new(),
                    percept_id: Uuid::now_v7(),
                    sender_anchor: Some(format!("remote:{anchor}")),
                    origin_class: PerceptOriginClass::External,
                    label: SecurityLabel {
                        integrity: MIN,
                        confidentiality: cap.clearance().clone(),
                    },
                    content: text.into(),
                    mono_ts: self.0.clock.mono_now(),
                    unix_ts: self.0.clock.unix_now(),
                },
            )
            .ok()?;
        if c.recent.len() >= 512 {
            c.recent.pop_front();
        }
        c.recent.push_back(fingerprint);
        Some(frame.arena_seq)
    }
    pub(super) fn inbound(&self, r: &mut Registry, id: &str, v: &Value) -> WireResult<()> {
        let peer = field(v, "peer")?;
        let c = r.clients.get_mut(id).ok_or("endpoint")?;
        let Some(p) = c.peers.get(peer) else {
            return Ok(());
        };
        let g = c.grants(p);
        match field(v, "op")? {
            "message" if g.receive => {
                let sender = if p.kind == "direct" {
                    peer
                } else {
                    field(v, "sender")?
                };
                let event = field(v, "event")?;
                self.perceive(
                    c,
                    peer,
                    sender,
                    &format!("message:{event}"),
                    v["text"].as_str().ok_or("message")?,
                );
            }
            "incoming" if g.answer && c.has(MEDIA) => {
                let call = field(v, "call")?;
                if c.ring.is_some() || r.links.values().any(|l| l.endpoint == id) {
                    return Ok(());
                }
                c.ring = Some((peer.into(), call.into()));
                self.refresh(r);
                let c = r.clients.get_mut(id).ok_or("endpoint")?;
                self.perceive(
                    c,
                    peer,
                    peer,
                    &format!("incoming:{call}"),
                    "Incoming voice call.",
                );
            }
            "ended" => {
                if c.ring
                    .as_ref()
                    .is_some_and(|(who, call)| who == peer && v["call"] == *call)
                {
                    c.ring = None;
                }
                if let Some(session) = v["session"].as_str() {
                    if r.links
                        .get(session)
                        .is_some_and(|l| l.endpoint == id && l.peer == peer)
                    {
                        r.close(session, false);
                    }
                }
                self.refresh(r);
            }
            "message" | "incoming" => {}
            _ => return Err("endpoint_event"),
        }
        Ok(())
    }
    pub(crate) fn output(&self, fallback: Arc<dyn EffectorPort>) -> Arc<dyn EffectorPort> {
        Arc::new(Output {
            comm: self.clone(),
            fallback,
        })
    }
}
impl Registration {
    pub(in crate::extensions) fn transcript(&self, task: Uuid, text: &str) -> Option<u64> {
        let mut r = self.comm.lock();
        let l = r
            .links
            .values()
            .find(|l| l.voice == self.id && l.task == task && l.connected && l.live(&r))?;
        let (id, peer) = (l.endpoint.clone(), l.peer.clone());
        let c = r.clients.get_mut(&id)?;
        self.comm.perceive(
            c,
            &peer,
            &peer,
            &format!("voice:{task}:{}", Uuid::now_v7()),
            text,
        )
    }
}
struct Output {
    comm: Comms,
    fallback: Arc<dyn EffectorPort>,
}
impl EffectorPort for Output {
    fn deliver_segment<'a>(
        &'a self,
        cap: &'a ArenaCap,
        track: &'a TrackId,
        segment: PerformativeSegment,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SegmentAck, PcsError>> {
        if !cap.key().as_ref().starts_with("remote.") {
            return self.fallback.deliver_segment(cap, track, segment, cancel);
        }
        Box::pin(async move {
            let blocked = || PcsError::Cancelled("external delivery unavailable".into());
            let rx = {
                let mut r = self.comm.lock();
                self.comm.0.verifier.verify(cap)?;
                let (id, peer, g, _) = r.dynamic.get(cap.key()).cloned().ok_or_else(blocked)?;
                if !g.reply || track.as_ref() != "speech" || cancel.is_cancelled() {
                    return Err(blocked());
                }
                let c = r.clients.get_mut(&id).ok_or_else(blocked)?;
                c.rpc(
                    ENDPOINT,
                    json!({"op":"send","event":Uuid::now_v7(),"peer":peer,"text":segment.text}),
                )
                .map_err(|_| blocked())?
            };
            // Once submitted, wait for the real acknowledgement even on cancellation.
            let v = reply(rx).await.map_err(|_| blocked())?;
            Ok(SegmentAck {
                delivered: v["state"] == "delivered",
                delivered_mono_ts: self.comm.0.clock.mono_now(),
            })
        })
    }
}
