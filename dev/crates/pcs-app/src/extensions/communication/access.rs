use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use std::io::Write;

#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub(super) struct Peer {
    pub id: String,
    pub kind: String,
    pub label: String,
}
#[derive(Serialize, Deserialize, Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct Grants {
    pub receive: bool,
    pub reply: bool,
    pub answer: bool,
    pub dial: bool,
}
#[derive(Serialize, Deserialize, Default)]
pub(super) struct Policy {
    pub grants: BTreeMap<String, (String, Grants)>,
    pub voice: Option<String>,
    pub voice_digest: Option<String>,
}
impl Client {
    pub(super) fn grants(&self, p: &Peer) -> Grants {
        self.policy
            .grants
            .get(&p.id)
            .filter(|(k, _)| k == &p.kind)
            .map(|(_, g)| *g)
            .unwrap_or_default()
    }
    fn path(&self, root: &Path) -> WireResult<PathBuf> {
        let dir = protected(root.join("extensions-private.d"))?;
        Ok(dir.join(format!(
            "{}.access",
            hash(&[
                "access",
                &self.binding.id,
                &self.binding.instance,
                &self.binding.sha256,
                self.account.as_deref().ok_or("offline")?
            ])
        )))
    }
    fn read_policy(&self, root: &Path) -> WireResult<Policy> {
        let path = self.path(root)?;
        match path.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Policy::default()),
            Ok(m) if plain(&m) && m.is_file() && m.len() <= 262144 => {
                serde_json::from_slice(&std::fs::read(path).map_err(|_| "read_access")?)
                    .map_err(|_| "invalid_access")
            }
            _ => Err("access_file"),
        }
    }
    fn save(&self, root: &Path, p: &Policy) -> Api<()> {
        let path = self.path(root).map_err(|_| 500u16)?;
        let mut file =
            tempfile::NamedTempFile::new_in(path.parent().ok_or(500u16)?).map_err(|_| 500u16)?;
        file.write_all(&serde_json::to_vec(p).map_err(|_| 500u16)?)
            .and_then(|_| file.as_file().sync_all())
            .map_err(|_| 500u16)?;
        file.persist(path).map_err(|_| 500u16)?;
        Ok(())
    }
    fn notify(&mut self) -> WireResult<()> {
        if self
            .ring
            .as_ref()
            .is_some_and(|(peer, _)| !self.peers.get(peer).is_some_and(|p| self.grants(p).answer))
        {
            self.ring = None;
        }
        if !self.has(ENDPOINT) {
            return Ok(());
        }
        let peers: Vec<_> = self
            .peers
            .values()
            .map(|p| {
                let mut v = json!(self.grants(p));
                v["id"] = json!(p.id);
                v
            })
            .collect();
        let result = send(
            &self.out,
            ENDPOINT,
            0,
            &json!({"op":"access","account":self.account,"peers":peers}),
        );
        if result.is_err() {
            self.stop.cancel();
        }
        result
    }
}
fn reason(v: &Value) -> Option<String> {
    v["reason"]
        .as_str()
        .filter(|s| {
            matches!(
                *s,
                "unavailable"
                    | "unsupported"
                    | "incompatible"
                    | "disconnected"
                    | "timeout"
                    | "expired"
                    | "denied"
                    | "native_unavailable"
                    | "login_failed"
                    | "account_changed"
            )
        })
        .map(str::to_owned)
}
fn status(r: &Registry, c: &Client) -> Value {
    let features: Vec<_> = [(LOGIN, "login"), (ENDPOINT, "access"), (MEDIA, "voice")]
        .into_iter()
        .filter(|(f, _)| c.has(f) && (*f != MEDIA || c.has(ENDPOINT)))
        .map(|(_, s)| s)
        .collect();
    let peers: Vec<_> = c
        .peers
        .values()
        .map(|p| {
            let mut v = json!(c.grants(p));
            v["id"] = json!(p.id);
            v["label"] = json!(p.label);
            v["kind"] = json!(p.kind);
            v
        })
        .collect();
    let voices: Vec<_> = r
        .clients
        .iter()
        .filter(|(_, v)| v.voice())
        .map(|(id, _)| id)
        .collect();
    let call = r
        .links
        .values()
        .find(|l| l.endpoint == c.binding.instance)
        .map(|l| {
            let phase = if l.closing {
                "closing"
            } else if l.connected {
                "connected"
            } else {
                "connecting"
            };
            json!({"phase":phase,"acknowledged_frames":l.consumed})
        });
    json!({"generation":c.generation,"call":call,"state":c.state,"features":features,"account":c.account,"reason":c.reason,"peers":peers,"voices":voices,"voice":r.voice(c).map(|v|&v.binding.instance),"revision":c.revision})
}
impl Registry {
    pub(super) fn voice(&self, c: &Client) -> Option<&Client> {
        self.clients
            .get(c.policy.voice.as_ref()?)
            .filter(|v| v.voice() && Some(&v.binding.sha256) == c.policy.voice_digest.as_ref())
    }
}
impl Comms {
    pub(super) fn profile(&self, c: &mut Client, v: Value) -> WireResult<()> {
        let state = field(&v, "state")?;
        check(
            matches!(
                state,
                "offline" | "online" | "error" | "waiting" | "scanned" | "expired" | "connecting"
            ),
            "profile_state",
        )?;
        let mut peers = BTreeMap::new();
        let account = if state == "online" {
            if c.has(ENDPOINT) {
                let list = v["peers"].as_array().ok_or("peers")?;
                check(list.len() <= 256, "peer_limit")?;
                for value in list {
                    let p: Peer = serde_json::from_value(value.clone()).map_err(|_| "peer")?;
                    check(
                        valid(&p.id)
                            && valid(&p.label)
                            && matches!(p.kind.as_str(), "direct" | "group")
                            && peers.insert(p.id.clone(), p).is_none(),
                        "peer",
                    )?;
                }
            }
            Some(field(&v, "account")?.to_owned())
        } else {
            None
        };
        if c.account != account {
            c.recent.clear();
            c.ring = None;
            c.account = account;
            c.policy = if c.account.is_some() && c.has(ENDPOINT) {
                c.read_policy(&self.0.root)?
            } else {
                Policy::default()
            };
        }
        c.peers = peers;
        c.revision += 1;
        c.state = state.into();
        c.reason = reason(&v);
        c.notify()
    }
    fn access(&self, r: &mut Registry, id: &str, b: &Value) -> Api<Value> {
        let c = r.clients.get(id).ok_or(404u16)?;
        if !c.has(ENDPOINT) || c.account.is_none() || b["revision"] != c.revision {
            return Err(409);
        }
        let mut policy = Policy::default();
        if b.get("voice") != Some(&Value::Null) {
            let voice = b["voice"].as_str().ok_or(422u16)?;
            let v = r
                .clients
                .get(voice)
                .filter(|v| v.voice() && c.has(MEDIA))
                .ok_or(422u16)?;
            policy.voice = Some(voice.into());
            policy.voice_digest = Some(v.binding.sha256.clone());
        }
        for value in b["peers"].as_array().ok_or(422u16)? {
            let p = c
                .peers
                .get(value["id"].as_str().ok_or(422u16)?)
                .ok_or(422u16)?;
            let g: Grants = serde_json::from_value(value.clone()).map_err(|_| 422u16)?;
            if (g.answer || g.dial) && (p.kind != "direct" || !c.has(MEDIA))
                || policy
                    .grants
                    .insert(p.id.clone(), (p.kind.clone(), g))
                    .is_some()
            {
                return Err(422);
            }
        }
        if policy.grants.len() != c.peers.len() {
            return Err(422);
        }
        c.save(&self.0.root, &policy)?;
        let c = r.clients.get_mut(id).ok_or(404u16)?;
        c.policy = policy;
        c.revision += 1;
        let result = c.notify();
        self.refresh(r);
        result.map_err(|_| 503u16)?;
        Ok(status(r, r.clients.get(id).ok_or(404u16)?))
    }
    pub(crate) async fn request(&self, op: Operation, id: &str, b: Value) -> Api<Value> {
        use Operation::*;
        let (session, generation, rx) = {
            let mut r = self.lock();
            let c = r
                .clients
                .get(id)
                .filter(|c| !c.stop.is_cancelled())
                .ok_or(404u16)?;
            if op == PortStatus {
                return Ok(status(&r, c));
            }
            if !matches!(op, PortPoll | PortEnd) && b["generation"] != c.generation.to_string() {
                return Err(409);
            }
            if op == PortAccess {
                return self.access(&mut r, id, &b);
            }
            let c = r
                .clients
                .get_mut(id)
                .filter(|c| c.has(LOGIN))
                .ok_or(404u16)?;
            if op == PortEnd {
                if let Some(session) = c.retired.filter(|s| b["session"] == s.to_string()) {
                    return Ok(
                        json!({"session":session,"generation":c.generation,"state":"cancelled"}),
                    );
                }
            }
            let (operation, session) = if op == PortLogin {
                let kind = b["kind"]
                    .as_str()
                    .filter(|s| matches!(*s, "login" | "logout"))
                    .ok_or(422u16)?;
                (kind, Uuid::now_v7())
            } else {
                let session = c
                    .session
                    .filter(|s| b["session"] == s.to_string())
                    .ok_or(404u16)?;
                let verb = match op {
                    PortPoll => "poll",
                    PortEnd => "cancel",
                    PortRespond => b["action"]
                        .as_str()
                        .filter(|s| matches!(*s, "refresh" | "cancel"))
                        .ok_or(422u16)?,
                    _ => return Err(404),
                };
                (verb, session)
            };
            let rx = c.rpc(LOGIN, json!({"op":operation,"session":session}))?;
            c.session = Some(session);
            (session, c.generation, rx)
        };
        let v = reply(rx).await?;
        let mut r = self.lock();
        let c = r
            .clients
            .get_mut(id)
            .filter(|c| c.generation == generation && c.session == Some(session))
            .ok_or(409u16)?;
        let state = v["state"]
            .as_str()
            .filter(|s| {
                matches!(
                    *s,
                    "waiting"
                        | "scanned"
                        | "online"
                        | "offline"
                        | "expired"
                        | "error"
                        | "cancelled"
                )
            })
            .ok_or(503u16)?;
        if op == PortEnd || state == "cancelled" {
            c.retired = Some(session);
            c.session = None;
        }
        let mut out = json!({"session":session,"generation":generation,"state":state});
        if let Some(code) = reason(&v) {
            out["reason"] = json!(code)
        }
        if matches!(state, "waiting" | "scanned") && v.get("expires_ms").is_some() {
            let until = v["expires_ms"].as_i64().ok_or(503u16)?;
            let now = self.0.clock.unix_now().0;
            if until <= now {
                out["state"] = json!("expired");
                return Ok(out);
            }
            if until > now.saturating_add(900_000) {
                return Err(503);
            }
            out["expires_ms"] = json!(until);
            if let Some(png) = v["qr_png"].as_str() {
                let data = STANDARD.decode(png).map_err(|_| 503u16)?;
                if !data.starts_with(b"\x89PNG\r\n\x1a\n") || data.len() > 45000 {
                    return Err(503);
                }
                out["qr_png"] = json!(png)
            }
        }
        Ok(out)
    }
}
