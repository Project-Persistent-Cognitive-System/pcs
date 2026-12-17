//! Resolve *authorized data* paths, never calls named by another extension.
//! A path is one ordinary capability, with one lease and one terminal outcome.
//! Only the supervisor may publish a new immutable generation.

use super::{
    process::{Remote, MIN},
    Capabilities,
};
use pcs_core::{
    action_ctx::ActionContext,
    error::PcsError,
    future::BoxFuture,
    ports::CapabilityPlugin,
    practice::Method,
    schema::{ActionDescriptor, ActionEnvelope, ActionExecutionReport, ArenaTrackView},
};
use ring::digest::{digest, SHA256};
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

const MAX_STEPS: usize = 4;
const MAX_ROUTES: usize = 128;
const MAX_PREFIXES: usize = 4096;

type Catalog = Vec<Arc<dyn CapabilityPlugin>>;
type Key = Vec<(String, Uuid)>;
#[derive(Default)]
pub(super) struct Routes(BTreeMap<Key, Arc<Route>>);

pub(super) fn fingerprint(v: &Value) -> Arc<str> {
    let bytes = digest(&SHA256, v.to_string().as_bytes());
    let mut s = String::with_capacity(64);
    for byte in bytes.as_ref() {
        use std::fmt::Write;
        let _ = write!(s, "{byte:02x}");
    }
    s.into()
}

impl Routes {
    pub(super) fn compose(&self, all: Capabilities) -> Result<(Self, Catalog), PcsError> {
        let mut next = Self::default();
        let mut available = Catalog::new();
        let mut frontier = Vec::new();
        for a in &all {
            match &a.action.flow {
                None => available.push(a.clone()),
                Some(f) if f.accepts.is_none() && a.channel.is_some() => {
                    frontier.push(vec![a.clone()])
                }
                _ => {} // Internal ports never become independent executable actions.
            }
        }
        let mut prefixes = frontier.len();
        while let Some(path) = frontier.pop() {
            let Some(last) = path.last() else { continue };
            let Some(output) = last.action.flow.as_ref().and_then(|f| f.provides.as_ref()) else {
                if next.0.len() >= MAX_ROUTES {
                    return Err(PcsError::Config("too many granted compositions".into()));
                }
                let key = path
                    .iter()
                    .map(|s| (s.owner.clone(), s.generation))
                    .collect::<Key>();
                let route = match self.0.get(&key) {
                    Some(active) => active.clone(),
                    None => Arc::new(Route::new(&path)?),
                };
                next.0.insert(key, route);
                continue;
            };
            if path.len() >= MAX_STEPS {
                continue;
            }
            for step in &all {
                if last.arena != step.arena
                    || step.channel != last.channel
                    || path.iter().any(|s| s.generation == step.generation)
                    || step.action.flow.as_ref().and_then(|f| f.accepts.as_ref()) != Some(output)
                {
                    continue;
                }
                prefixes += 1;
                if prefixes > MAX_PREFIXES {
                    return Err(PcsError::Config("too many granted path prefixes".into()));
                }
                let mut extended = path.clone();
                extended.push(step.clone());
                frontier.push(extended);
            }
        }
        for route in next.0.values() {
            available.push(route.clone());
        }
        Ok((next, available))
    }
}

struct Route {
    owner: String,
    id: String,
    description: String,
    source: Arc<Remote>,
    receivers: Capabilities,
    method: Method,
}

impl Route {
    fn new(path: &[Arc<Remote>]) -> Result<Self, PcsError> {
        let Some((source, tail)) = path.split_first().filter(|(_, tail)| !tail.is_empty()) else {
            return Err(PcsError::Config("incomplete plugin route".into()));
        };
        let names = path.iter().map(|s| s.owner.as_str()).collect::<Vec<_>>();
        // Extra dot separates this namespace from every ext.INSTANCE.ACTION.
        let owner = format!("ext.route.data.{}", &fingerprint(&json!(names))[..32]);
        let id = format!("{owner}/{}", Uuid::now_v7());
        let description = path
            .iter()
            .map(|s| s.effect.as_ref().unwrap_or(&s.owner).as_str())
            .collect::<Vec<_>>()
            .join(" → ");
        let identity = fingerprint(&json!(path
            .iter()
            .map(|s| s.method.identity.as_ref())
            .collect::<Vec<_>>()));
        let equivalent = path
            .iter()
            .map(|s| s.method.equivalent.as_deref())
            .collect::<Option<Vec<_>>>()
            .map(|v| fingerprint(&json!(v)));
        Ok(Self {
            owner,
            id,
            description,
            source: source.clone(),
            receivers: tail.to_vec(),
            method: Method {
                identity,
                equivalent,
            },
        })
    }

    fn live(&self) -> bool {
        !self.source.stop.is_cancelled()
            && self.receivers.iter().all(|step| !step.stop.is_cancelled())
    }
}

fn interrupted() -> PcsError {
    PcsError::Cancelled("composition is no longer available".into())
}

impl CapabilityPlugin for Route {
    fn plugin_id(&self) -> &str {
        &self.owner
    }
    fn method(&self) -> Option<Method> {
        Some(self.method.clone())
    }
    fn accepts_arguments(&self, args: &Value) -> bool {
        self.source.accepts_arguments(args)
    }
    fn available_actions(&self, arenas: &[ArenaTrackView]) -> Vec<ActionDescriptor> {
        if !self.live() || !arenas.iter().any(|v| v.arena_key == self.source.arena) {
            return vec![];
        }
        vec![ActionDescriptor {
            action_id: self.id.as_str().into(),
            track_id: Some(self.owner.as_str().into()),
            description: self.description.clone(),
            parameters_schema: json!(self.source.action.parameters),
            min_integrity: MIN,
        }]
    }

    fn execute(
        &self,
        envelope: ActionEnvelope,
        ctx: ActionContext,
    ) -> BoxFuture<'_, Result<ActionExecutionReport, PcsError>> {
        Box::pin(async move {
            if envelope.task_id != ctx.task_id
                || envelope.action_id.as_ref() != self.id
                || envelope.track_id.as_ref().map(AsRef::as_ref) != Some(self.owner.as_str())
                || !self.accepts_arguments(&envelope.args)
            {
                return Err(interrupted());
            }
            let mut args = envelope.args;
            for step in std::iter::once(&self.source).chain(self.receivers.iter()) {
                if !self.live() {
                    return Err(interrupted());
                }
                // No receiver, instruction, cancellation or dynamic destination comes from data.
                let command = ActionEnvelope {
                    task_id: ctx.task_id,
                    action_id: format!("{}/{}", step.owner, step.generation)
                        .as_str()
                        .into(),
                    track_id: Some(step.owner.as_str().into()),
                    args,
                    cancel_tasks: Vec::new(),
                };
                let report = step.execute(command, ctx.clone()).await?;
                if !self.live() {
                    return Err(interrupted());
                }
                ctx.authorize_receiver(0, &step.arena, MIN)?;
                let Some(flow) = &step.action.flow else {
                    return Err(interrupted());
                };
                let Some(port) = &flow.provides else {
                    return Ok(report);
                };
                let output = report.tool_output.ok_or_else(interrupted)?;
                if !port.accepts(&output.content) {
                    return Err(PcsError::Config(
                        "plugin output violates data contract".into(),
                    ));
                }
                args = json!({"input":output.content});
            }
            Err(interrupted())
        })
    }
}
