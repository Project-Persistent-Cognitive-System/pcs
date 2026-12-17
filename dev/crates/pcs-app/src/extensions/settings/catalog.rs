//! Reverse references are resolved only against the two snapshots held by the configuration writer.
use super::{display, lock, package, Binding, Manifest};
use pcs_core::schema::RuntimeConfig;
use pcs_infra::{
    config_watcher::{ConfigControlError as Failure, Review},
    presets::resolve_provider,
};
use ring::digest::{digest, SHA256};
use serde_json::{json, Value};
use std::path::PathBuf;

/// Explicit projection of the published catalog. No keys, URLs, request headers,
/// draft values, runtime credentials or inference handles cross this boundary.
pub(crate) fn catalog(config: &RuntimeConfig) -> Value {
    let routing = config.effective_model_routing();
    let providers = routing
        .providers
        .iter()
        .map(|p| json!({"id":p.id,"label":p.display_name.as_ref().unwrap_or(&p.id)}))
        .collect::<Vec<_>>();
    let models = routing
        .models
        .iter()
        .filter_map(|m| {
            let spec = routing.providers.iter().find(|p| p.id == m.provider)?;
            let kind = m.effective_kind(resolve_provider(spec).ok()?.protocol);
            Some(json!({
                "id":m.id, "label":m.display_name.as_ref().unwrap_or(&m.remote_name),
                "provider":m.provider, "kind":kind, "remote_name":m.remote_name
            }))
        })
        .collect::<Vec<_>>();
    json!({"providers":providers,"models":models})
}

#[derive(serde::Serialize)]
pub(in crate::extensions) struct Link {
    field: String,
    kind: &'static str,
    id: String,
    provider: Option<String>,
    row: Option<Value>,
}

impl Link {
    fn lookup<'a>(&self, directory: &'a Value) -> Option<&'a Value> {
        let key = if self.kind == "provider" {
            "providers"
        } else {
            "models"
        };
        directory[key].as_array()?.iter().find(|row| {
            row["id"] == self.id
                && self
                    .provider
                    .as_ref()
                    .map_or(true, |p| row["provider"] == *p)
        })
    }
    pub(in crate::extensions) fn changed(&self, directory: &Value) -> bool {
        self.row.as_ref() != self.lookup(directory)
    }
    pub(in crate::extensions) fn missing(&self) -> bool {
        self.row.is_none()
    }
}

pub(in crate::extensions) fn links(
    binding: &Binding,
    manifest: &Manifest,
    directory: &Value,
) -> Vec<Link> {
    let (Some(s), Some(ui)) = (&manifest.settings_schema, &manifest.ui_schema) else {
        return Vec::new();
    };
    let values = display(binding, s, ui);
    let mut result = Vec::new();
    for f in ui.fields().filter(|f| f.reference() && !f.private()) {
        let Some(value) = values.get(&f.key) else {
            continue;
        };
        let provider = f
            .provider_field
            .as_ref()
            .and_then(|k| values[k].as_str())
            .map(str::to_owned);
        let ids = value
            .as_array()
            .map_or_else(|| std::slice::from_ref(value), Vec::as_slice);
        for id in ids.iter().filter_map(Value::as_str) {
            let mut link = Link {
                field: f.key.clone(),
                kind: if f.widget == "provider-picker" {
                    "provider"
                } else {
                    "model"
                },
                id: id.to_owned(),
                provider: provider.clone(),
                row: None,
            };
            link.row = link.lookup(directory).cloned();
            result.push(link);
        }
    }
    result
}

fn inspect(
    bindings: &package::Bindings,
    root: &std::path::Path,
    before: &Value,
    after: &Value,
    version: u64,
) -> Result<Value, Failure> {
    let mut impacts = Vec::new();
    let mut decisions = Vec::new();
    let mut blocked = false;
    for b in bindings.values() {
        let (manifest, _) = b.load(root).map_err(|_| Failure::Conflict)?;
        for link in links(b, &manifest, before) {
            if !link.changed(after) {
                continue;
            }
            let next = link.lookup(after);
            blocked |= next.is_none();
            impacts.push(
                json!({"instance":b.instance,"field":link.field,"kind":link.kind,"id":link.id,
                "change":if next.is_some() {"changed"} else {"removed"}}),
            );
            decisions.push(json!([b.sha256, b.revision, link.row, next]));
        }
    }
    // No credential, endpoint, header or filesystem path is an input to this digest.
    let proof = (!blocked && !impacts.is_empty()).then(|| {
        let data = json!([version, impacts, decisions]).to_string();
        digest(&SHA256, data.as_bytes())
            .as_ref()
            .iter()
            .map(|n| format!("{n:02x}"))
            .collect::<String>()
    });
    let mut preview = json!({"plugin_impacts":impacts,"plugin_confirmation":proof});
    if blocked {
        preview["valid"] = json!(false);
        preview["errors"] =
            json!(["rebind affected plugin settings before removing catalog references"]);
    }
    Ok(preview)
}

pub(crate) fn review(root: PathBuf, apply: bool, confirmation: Option<String>) -> Review {
    Box::new(move |old, new, version| {
        let (before, after) = (catalog(old), catalog(new));
        if before == after {
            if confirmation.is_some() {
                return Err(Failure::Conflict);
            }
            return Ok((
                json!({"plugin_impacts":[],"plugin_confirmation":null}),
                None,
            ));
        }
        let guard = lock(&root).map_err(|_| Failure::Conflict)?;
        let bindings = package::read(&root)
            .map_err(|_| Failure::Conflict)?
            .unwrap_or_default();
        let preview = inspect(&bindings, &root, &before, &after, version)?;
        if apply
            && (preview["valid"] == false
                || preview["plugin_confirmation"].as_str() != confirmation.as_deref())
        {
            return Err(Failure::Conflict);
        }
        Ok((preview, Some(guard)))
    })
}
