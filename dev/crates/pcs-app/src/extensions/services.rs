//! Slow storage and observation services have a separate bounded worker.
//! Neither this worker nor the data writer owns the control channel.
use super::{check, policy::Budget, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use pcs_adapters::plugin_store::PluginStore;
use pcs_core::{
    plugin::{PluginIngress, PluginStorage},
    schema::MediaUpload,
    security::ArenaKey,
};
use pcs_modules::cortices::projection::ViewLease;
use pcs_plugin_ipc::{
    wire::{self, Body},
    Sender,
};
use serde_json::{json, Value};
use std::sync::{Arc, Weak};
use tokio::sync::mpsc;

pub(super) struct Services {
    pub arena: ArenaKey,
    pub instance: String,
    pub ingress: Option<Arc<dyn PluginIngress>>,
    pub store: Option<PluginStore>,
    pub budget: Budget,
    pub last_id: u64,
}

pub(super) type Request = (Body, Option<Weak<ViewLease>>);

impl Services {
    pub async fn run(&mut self, mut rx: mpsc::Receiver<Request>, tx: Sender) -> Result<()> {
        while let Some((body, link)) = rx.recv().await {
            tx.send(self.handle(body, link).await?)
                .await
                .map_err(|_| "reply")?;
        }
        Err("closed")
    }
    pub async fn handle(&mut self, body: Body, link: Option<Weak<ViewLease>>) -> Result<Body> {
        let id = match &body {
            Body::Observe(m) => m.id,
            Body::Load(m) => m.id,
            Body::Save(m) => m.id,
            _ => return Err("unexpected_service"),
        };
        check(id > self.last_id, "request_id")?;
        self.last_id = id;
        let result: Result<Value> = async {
            let snapshot = match body {
                Body::Observe(o) => {
                    let input = self.ingress.as_ref().ok_or("denied")?;
                    check(
                        o.content.len() <= 16384 && o.attachments.len() <= 4,
                        "observation_size",
                    )?;
                    let session = link.as_ref().and_then(Weak::upgrade);
                    check(o.task.is_empty() || session.is_some(), "stale_observation")?;
                    let mut key = Vec::from(o.content.trim().as_bytes());
                    for item in &o.attachments {
                        key.extend_from_slice(item.mime.as_bytes());
                        key.extend_from_slice(&item.data);
                    }
                    if let Some(seq) = self.budget.admit(&self.instance, &self.arena, &key)? {
                        return Ok(json!(seq));
                    }
                    let attachments = o
                        .attachments
                        .into_iter()
                        .map(|a| MediaUpload {
                            media_type: a.mime,
                            data_base64: STANDARD.encode(a.data),
                        })
                        .collect();
                    let seq = input
                        .submit(self.arena.clone(), o.content, attachments)
                        .await
                        .map_err(|_| "ingress")?;
                    self.budget.accepted(&self.instance, &self.arena, &key, seq);
                    if let Some(view) = session {
                        view.link(seq);
                    }
                    return Ok(json!(seq));
                }
                Body::Load(_) => self
                    .store
                    .as_ref()
                    .ok_or("denied")?
                    .load()
                    .await
                    .map_err(|_| "storage")?,
                Body::Save(s) => {
                    let value: Value =
                        serde_json::from_slice(&s.value_json).map_err(|_| "invalid_snapshot")?;
                    self.store
                        .as_ref()
                        .ok_or("denied")?
                        .compare_exchange(s.expected, (!value.is_null()).then_some(value))
                        .await
                        .map_err(|_| "conflict_or_storage")?
                }
                _ => return Err("unexpected_service"),
            };
            Ok(json!({"revision":snapshot.revision,"value":snapshot.value}))
        }
        .await;
        Ok(Body::Reply(wire::Reply {
            id,
            ok: result.is_ok(),
            value_json: serde_json::to_vec(&result.as_ref().ok())
                .map_err(|_| "encode")?
                .into(),
            error: result.err().unwrap_or_default().into(),
        }))
    }
}
