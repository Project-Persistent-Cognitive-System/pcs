//! Schema-authorized settings edits never grant executable code or access to host credentials.
mod assets;
mod catalog;
pub(crate) use catalog::{catalog, review};
pub(super) use catalog::{links, Link};
mod schema;

use super::{
    package::{self, Binding, Manifest, Plan, Usage},
    Result,
};
use ring::digest::{digest, SHA256};
pub(super) use schema::{validate_manifest, Layout, Schema};
use serde_json::{json, Map, Value};
use std::{
    fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

const LIMIT: u64 = 128 * 1024;
type Api<T> = std::result::Result<T, u16>;

pub(super) struct Activation {
    pub settings: Vec<u8>,
    pub files: Vec<PathBuf>,
    pub usage: Usage,
}

fn private_catalog(layout: &Layout, mut catalog: Value) -> Value {
    if let Some(private) = &layout.catalog {
        catalog["private"] = json!(private);
    }
    catalog
}

// On the process side, translate *only* package-declared managed fields to private paths.
// The SDK, actions, projections and settings API do not acquire any new authority.
pub(super) fn activation(root: &Path, b: &Binding, m: &Manifest) -> Result<Activation> {
    let mut settings = b.settings.clone();
    let mut files = Vec::new();
    let mut usage = Usage {
        audio_ms: m.usage_unit.as_deref() == Some("audio_ms"),
        ..Default::default()
    };
    if let (Some(s), Some(ui)) = (&m.settings_schema, &m.ui_schema) {
        let catalog = private_catalog(ui, json!({}));
        let normalized = normalize(root, b, s, ui, &catalog, &display(b, s, ui), true);
        if !normalized.errors.is_empty() {
            return Err("invalid_settings");
        }
        settings = normalized.value;
        if let Some((provider, model, simulated)) = ui.attribution(&settings) {
            usage.provider = Some(provider);
            usage.model = Some(model);
            usage.simulated = simulated;
        }
        for field in ui.fields().filter(|f| f.managed()) {
            if let Some(value) = settings
                .get_mut(&field.key)
                .filter(|v| assets::reference(v))
            {
                let path = assets::resolve(root, b, field, value).ok_or("unavailable_reference")?;
                *value = json!(path.to_str().ok_or("path")?);
                files.push(path);
            }
        }
    }
    let settings = serde_json::to_vec(&settings).map_err(|_| "settings")?;
    if settings.len() > 12 * 1024 {
        return Err("settings_size");
    }
    Ok(Activation {
        settings,
        files,
        usage,
    })
}

fn display(b: &Binding, s: &Schema, ui: &Layout) -> Value {
    let mut out = Map::new();
    for f in ui.fields() {
        if f.visible(&out) {
            if let Some(v) = b
                .settings
                .get(&f.key)
                .or(s.properties[&f.key].default.as_ref())
            {
                out.insert(
                    f.key.clone(),
                    if f.managed() {
                        assets::display(v)
                    } else {
                        v.clone()
                    },
                );
            }
        }
    }
    Value::Object(out)
}

struct Draft {
    value: Value,
    changes: Vec<String>,
    errors: Vec<String>,
}

fn normalize(
    root: &Path,
    b: &Binding,
    s: &Schema,
    ui: &Layout,
    catalog: &Value,
    draft: &Value,
    launch: bool,
) -> Draft {
    let mut result = Draft {
        value: b.settings.clone(),
        changes: vec![],
        errors: vec![],
    };
    let Some(input) = draft.as_object() else {
        result.errors.push("expected settings object".into());
        return result;
    };
    if input.keys().any(|k| !s.properties.contains_key(k)) {
        result.errors.push("undeclared setting".into());
    }
    let old = display(b, s, ui);
    let mut next = Map::new();
    for f in ui.fields() {
        let k = &f.key;
        let prior = old.get(k);
        let proposed = input.get(k).or(s.properties[k].default.as_ref());
        let visible = f.visible(&next);
        // Operators can keep additional, CLI-only settings. No HTTP field can name them.
        let effective = if visible { proposed } else { None };
        if prior != effective {
            result.changes.push(k.clone());
        }
        if !visible {
            if input.get(k).is_some() && input.get(k) != prior {
                result.errors.push(format!("{k}: hidden"));
            }
        } else if !s.valid(f, effective) {
            result.errors.push(format!("{k}: invalid or required"));
        }
        let Some(v) = effective else {
            if let Some(values) = result.value.as_object_mut() {
                values.remove(k);
            }
            continue;
        };
        next.insert(k.clone(), v.clone());
        if (f.private() || !launch) && !f.in_catalog(v, catalog, &next) {
            result
                .errors
                .push(format!("{k}: invalid catalog reference"));
        }
        let mut value = v;
        if f.managed() {
            if f.widget == "credential"
                && prior == Some(v)
                && f.visible_if
                    .as_ref()
                    .is_some_and(|c| old.get(&c.field) != next.get(&c.field))
            {
                result
                    .errors
                    .push(format!("{k}: replace credential after switching provider"));
            }
            if let Some(original) = assets::local_value(b, f, v) {
                value = original;
            } else if assets::resolve(root, b, f, v).is_none() {
                result.errors.push(format!("{k}: unknown reference"));
            }
        }
        result.value[k] = value.clone();
    }
    if result.value.to_string().len() > 8192 {
        result.errors.push("settings exceed 8192 bytes".into());
    }
    result
}

fn keys(v: &Value, keys: &[&str]) -> Api<()> {
    if v.as_object()
        .is_some_and(|m| m.len() == keys.len() && keys.iter().all(|k| m.contains_key(*k)))
    {
        Ok(())
    } else {
        Err(422)
    }
}

fn status(root: &Path) -> Value {
    package::bounded(&root.join("extensions.status.json"), LIMIT)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
        .filter(|v| v["version"] == 2 && v["pid"] == std::process::id() && v["error"].is_null())
        .unwrap_or_default()
}

fn state(status: &Value, b: &Binding) -> (&'static str, Option<Uuid>) {
    let row = status["instances"].as_array().and_then(|rows| {
        rows.iter().find(|item| {
            item["instance"] == b.instance
                && item["sha256"] == b.sha256
                && item["revision"] == b.revision
        })
    });
    if let Some(item) = row {
        match item["state"].as_str() {
            Some("failed") => return ("failed", None),
            Some("starting") => return ("starting", None),
            Some("active") => {
                if let Some(g) = item["generation"]
                    .as_str()
                    .and_then(|v| Uuid::parse_str(v).ok())
                {
                    return ("active", Some(g));
                }
            }
            _ => {}
        }
    }
    ("pending", None)
}

fn revision(b: &Binding, ui: &Layout, catalog: &Value) -> Api<String> {
    let bytes = serde_json::to_vec(&(b, ui.published().then_some(catalog))).map_err(|_| 500u16)?;
    Ok(digest(&SHA256, &bytes)
        .as_ref()
        .iter()
        .map(|n| format!("{n:02x}"))
        .collect())
}

fn details(b: &Binding, s: &Schema, ui: &Layout, catalog: &Value, status: &Value) -> Api<Value> {
    let (state, generation) = state(status, b);
    let mut layout = json!(ui);
    layout.as_object_mut().ok_or(500u16)?.remove("catalog");
    Ok(
        json!({"instance":b.instance,"revision":revision(b,ui,catalog)?,
        "settings":display(b,s,ui),"settings_schema":s,"ui_schema":layout,
        "catalog":catalog,"state":state,"generation":generation}),
    )
}

fn lock(root: &Path) -> Api<fs::File> {
    // Must interoperate with pcs_plugin.py's msvcrt/fcntl lock.
    let path = root.join(".pcs-plugin.lock");
    match path.symlink_metadata() {
        Ok(meta) if !meta.is_file() || !package::plain(&meta) => return Err(409),
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(409),
        _ => {}
    }
    let lock = fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)
        .map_err(|_| 409u16)?;
    fs2::FileExt::try_lock_exclusive(&lock).map_err(|_| 409u16)?;
    Ok(lock)
}

fn publish(root: &Path, path: &Path, raw: &[u8], bindings: package::Bindings) -> Api<()> {
    let updated = serde_json::to_vec(&Plan {
        version: 2,
        enabled: bindings.into_values().collect(),
    })
    .map_err(|_| 500u16)?;
    if updated.len() as u64 > LIMIT || package::parse(&updated).is_err() {
        return Err(422);
    }
    let mut tmp = tempfile::NamedTempFile::new_in(root).map_err(|_| 500u16)?;
    tmp.write_all(&updated).map_err(|_| 500u16)?;
    tmp.as_file().sync_all().map_err(|_| 500u16)?;
    if package::bounded(path, LIMIT)
        .map_err(|_| 409u16)?
        .as_deref()
        != Some(raw)
    {
        return Err(409);
    }
    tmp.persist(path).map_err(|_| 500u16)?;
    Ok(())
}

fn handle(
    root: &Path,
    get_catalog: impl FnOnce() -> Value,
    op: &str,
    id: &str,
    body: &Value,
) -> Api<Value> {
    let _lock = matches!(op, "save" | "credentials" | "resources")
        .then(|| lock(root))
        .transpose()?;
    let path = root.join("extensions.json");
    let raw = package::bounded(&path, LIMIT).map_err(|_| 409u16)?;
    let mut bindings = raw
        .as_deref()
        .map(package::parse)
        .transpose()
        .map_err(|_| 409u16)?
        .unwrap_or_default();
    let status = status(root);
    if op == "list" {
        let instances: Vec<_> = bindings
            .values()
            .map(|b| {
                let m = b.load(root).ok().map(|(m, _)| m);
                let (state, generation) = state(&status, b);
                json!({"instance":b.instance,"id":b.id,"arena":b.arena,
                "version":m.as_ref().map(|m|m.version.as_str()).unwrap_or(""),
                "configurable":m.as_ref().is_some_and(|m|m.ui_schema.is_some()),
                "state":state,"generation":generation})
            })
            .collect();
        return Ok(json!({"instances":instances}));
    }
    let b = bindings.get_mut(id).ok_or(404u16)?;
    let (m, _) = b.load(root).map_err(|_| 409u16)?;
    let s = m.settings_schema.as_ref().ok_or(404u16)?;
    let ui = m.ui_schema.as_ref().ok_or(404u16)?;
    let catalog = private_catalog(ui, get_catalog());
    if op == "get" {
        return details(b, s, ui, &catalog, &status);
    }
    if body["revision"].as_str().ok_or(422u16)? != revision(b, ui, &catalog)? {
        return Err(409);
    }
    match op {
        "credentials" | "resources" => {
            let f = ui.fields().find(|f| body["field"] == f.key).ok_or(422u16)?;
            return assets::upload(root, b, f, body, op == "credentials");
        }
        "validate" => keys(body, &["revision", "settings"])?,
        "save" => keys(body, &["revision", "settings", "confirm"])?,
        _ => return Err(404),
    }
    let draft = normalize(root, b, s, ui, &catalog, &body["settings"], false);
    let changed = !draft.changes.is_empty();
    if op == "validate" {
        return Ok(
            json!({"valid":draft.errors.is_empty(),"errors":draft.errors,
            "changes":draft.changes,"requires_confirmation":changed}),
        );
    }
    if !draft.errors.is_empty() || (!body["confirm"].as_bool().ok_or(422u16)? && changed) {
        return Err(422);
    }
    if !changed {
        return details(b, s, ui, &catalog, &status);
    }
    b.revision = b.revision.checked_add(1).ok_or(409u16)?;
    b.settings = draft.value;
    activation(root, b, &m).map_err(|_| 422u16)?;
    let response = details(b, s, ui, &catalog, &Value::Null)?;
    publish(root, &path, &raw.ok_or(409u16)?, bindings)?;
    Ok(response)
}

pub(crate) async fn request(
    root: PathBuf,
    config: pcs_core::state::StateReader<pcs_core::schema::RuntimeSnapshot>,
    op: &str,
    id: &str,
    body: Value,
) -> Api<Value> {
    let (op, id) = (op.to_owned(), id.to_owned());
    tokio::task::spawn_blocking(move || {
        handle(&root, || catalog(&config.load().config), &op, &id, &body)
    })
    .await
    .map_err(|_| 500u16)?
}

#[cfg(test)]
mod tests;
