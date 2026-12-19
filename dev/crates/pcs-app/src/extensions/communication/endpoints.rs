use super::inbox::Source;
use super::*;
use pcs_core::schema::ObservationKind;

fn message_kind(message: &Value) -> ObservationKind {
    // A producer can mark testimony as derived, but never select its author.
    if ["quote", "forward"]
        .iter()
        .any(|field| !matches!(message[*field], Value::Null | Value::Bool(false)))
    {
        ObservationKind::Relay
    } else {
        ObservationKind::Direct
    }
}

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
    fn enqueue(
        &self,
        c: &mut Client,
        peer: &str,
        sender: &str,
        event: &str,
        text: &str,
        source: Source,
    ) -> WireResult<()> {
        if text.trim().is_empty()
            || text.len() > 16384
            || (!c.binding.observe && !matches!(source, Source::Incoming(..)))
        {
            return Ok(());
        }
        let Some(p) = c.peers.get(peer) else {
            return Ok(());
        };
        let key = c.arena(p);
        let Some(cap) = self.0.host.arena_registrar.get_active_cap(&key) else {
            return Ok(());
        };
        let percept_id = match &source {
            Source::Message(_) => inbox::event_id(&key, "message", event),
            Source::Incoming(..) => inbox::event_id(&key, "incoming", event),
            Source::Transcript(receipt) => {
                inbox::event_id(&key, &format!("voice:{}", receipt.task), event)
            }
        };
        if c.recent.contains(&percept_id) {
            return Ok(());
        }
        c.messages.retain(|t| t.elapsed() < Duration::from_secs(5));
        if c.messages.len() >= 32 {
            return Ok(());
        }
        let percept = Percept {
            attachments: Vec::new(),
            percept_id,
            // The router strips the transport anchor for Signal and Report.
            sender_anchor: Some(format!("remote:{}", hash(&[key.as_ref(), sender]))),
            origin_class: PerceptOriginClass::External,
            label: SecurityLabel {
                integrity: MIN,
                confidentiality: cap.clearance().clone(),
            },
            content: text.into(),
            mono_ts: self.0.clock.mono_now(),
            unix_ts: self.0.clock.unix_now(),
        };
        if let Source::Incoming(..) = &source {
            c.pending_ring = Some(percept_id);
        }
        c.incoming
            .try_send(inbox::Delivery {
                cap,
                percept,
                source,
            })
            .map_err(|_| "endpoint_backpressure")?;
        c.messages.push_back(Instant::now());
        if c.recent.len() >= 512 {
            c.recent.pop_front();
        }
        c.recent.push_back(percept_id);
        Ok(())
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
                self.enqueue(
                    c,
                    peer,
                    sender,
                    event,
                    v["text"].as_str().ok_or("message")?,
                    Source::Message(message_kind(v)),
                )?;
            }
            "incoming" if g.answer && c.has(MEDIA) => {
                let call = field(v, "call")?;
                if c.ring.is_some()
                    || c.pending_ring.is_some()
                    || r.links.values().any(|l| l.endpoint == id)
                {
                    return Ok(());
                }
                self.enqueue(
                    c,
                    peer,
                    peer,
                    call,
                    "Incoming voice call.",
                    Source::Incoming(peer.into(), call.into()),
                )?;
            }
            "ended" => {
                if c.pending_ring.is_some_and(|id| {
                    v["call"]
                        .as_str()
                        .is_some_and(|call| id == inbox::event_id(&c.arena(p), "incoming", call))
                }) {
                    c.pending_ring = None;
                }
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
    /// Recheck the exact original ticket after storage, including revocation
    /// followed by regrant to a peer with the same spelling.
    pub(super) fn publish(&self, item: inbox::Delivery, fresh: bool) -> bool {
        let inbox::Delivery {
            cap,
            percept,
            source,
        } = item;
        let mut r = self.comm.lock();
        let Some(c) = r.clients.get_mut(&self.id) else {
            return false;
        };
        if c.generation != self.generation {
            return false;
        }
        let authorized = c.has(ENDPOINT) && self.comm.0.verifier.verify(&cap).is_ok();
        if !authorized {
            c.recent.retain(|id| id != &percept.percept_id);
        }
        let router = &self.comm.0.host.percept_router;
        match source {
            Source::Message(origin) => {
                fresh && authorized && router.route_from(&cap, percept, origin).is_ok()
            }
            Source::Incoming(peer, call) => {
                if c.pending_ring != Some(percept.percept_id) {
                    // Ended while waiting. Suppress retries of the stale offer.
                    return true;
                }
                c.pending_ring = None;
                if !fresh || !authorized {
                    return false;
                }
                let observe = c.binding.observe;
                c.ring = Some((peer, call));
                self.comm.refresh(&mut r);
                if !observe
                    || router
                        .route_from(&cap, percept, ObservationKind::Signal)
                        .is_ok()
                {
                    return true;
                }
                if let Some(c) = r.clients.get_mut(&self.id) {
                    c.ring = None;
                }
                self.comm.refresh(&mut r);
                false
            }
            Source::Transcript(mut receipt) => {
                if !authorized
                    || !r
                        .links
                        .values()
                        .any(|l| l.task == receipt.task && l.connected && l.live(&r))
                {
                    return false;
                }
                let Some(view) = receipt.view.upgrade() else {
                    return false;
                };
                let origin = if receipt.uncertainty {
                    ObservationKind::Report
                } else {
                    ObservationKind::Transcript
                };
                let Ok(frame) = router.route_from(&cap, percept, origin) else {
                    return false;
                };
                view.link(frame.arena_seq);
                receipt.seq = Some(frame.arena_seq);
                true
            }
        }
    }

    pub(in crate::extensions) fn transcript(
        &self,
        task: Uuid,
        observation: &wire::Observe,
        view: std::sync::Weak<pcs_modules::cortices::projection::ViewLease>,
    ) -> WireResult<()> {
        let mut r = self.comm.lock();
        let voice = r.clients.get(&self.id).ok_or("stale_voice")?;
        check(
            voice.generation == self.generation && voice.voice(),
            "stale_voice",
        )?;
        let ack = inbox::Receipt {
            task,
            id: observation.id,
            uncertainty: observation.uncertainty,
            view,
            out: voice.out.clone(),
            stop: voice.stop.clone(),
            seq: None,
        };
        let Some(l) = r
            .links
            .values()
            .find(|l| l.voice == self.id && l.task == task && l.connected && l.live(&r))
        else {
            return Ok(());
        };
        let (endpoint, peer) = (l.endpoint.clone(), l.peer.clone());
        let c = r.clients.get_mut(&endpoint).ok_or("endpoint")?;
        self.comm.enqueue(
            c,
            &peer,
            &peer,
            &observation.id.to_string(),
            &observation.content,
            Source::Transcript(ack),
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
