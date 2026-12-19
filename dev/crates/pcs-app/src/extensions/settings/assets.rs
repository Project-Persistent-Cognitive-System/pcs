//! Opaque uploads are staged for one package digest, instance, arena, field and kind.
//! Local manager file paths remain private. The control plane accepts no caller paths.
use super::super::package::{identifier, plain};
use super::{schema::Field, Api, Binding};
use base64::{engine::general_purpose::STANDARD, Engine};
use pcs_adapters::control_plane::secure_directory;
use serde_json::{json, Value};
use std::{
    fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

const DIRECTORY: &str = "extensions-private.d";
const AUDIO: usize = 10 * 1024 * 1024;
const MAX_BYTES: u64 = 256 * 1024 * 1024;
const PREFIX: &str = "pcs-ref:";
const LOCAL: &str = "operator-managed";
pub(super) fn reference(v: &Value) -> bool {
    v.as_str().is_some_and(|s| s.starts_with(PREFIX))
}

fn filename(b: &Binding, f: &Field, token: &str) -> Option<String> {
    let id = token.strip_prefix(PREFIX)?;
    let parsed = Uuid::parse_str(id).ok()?;
    if parsed.to_string() != id {
        return None;
    }
    Some(format!(
        "{}.{}.{}.{}.{}.{}",
        b.sha256, b.instance, b.arena, f.key, f.widget, id
    ))
}

fn directory(root: &Path, create: bool) -> Api<PathBuf> {
    let dir = root.join(DIRECTORY);
    if create {
        let builder = fs::DirBuilder::new();
        #[cfg(unix)]
        let builder = {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = builder;
            builder.mode(0o700);
            builder
        };
        match builder.create(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            Err(_) => return Err(500),
        }
    }
    let meta = dir.symlink_metadata().map_err(|_| 500u16)?;
    if !plain(&meta) || !meta.is_dir() {
        return Err(500);
    }
    if create {
        secure_directory(&dir, &meta).map_err(|_| 500u16)?;
    }
    Ok(dir)
}

pub(super) fn resolve(root: &Path, b: &Binding, f: &Field, v: &Value) -> Option<PathBuf> {
    let file = filename(b, f, v.as_str()?)?;
    let path = directory(root, false).ok()?.join(file);
    let meta = path.symlink_metadata().ok()?;
    if !plain(&meta) || !meta.is_file() || meta.len() == 0 || meta.len() > limit(f) as u64 {
        return None;
    }
    Some(path)
}

fn limit(f: &Field) -> usize {
    if f.widget == "credential" {
        4096
    } else {
        AUDIO
    }
}

pub(super) fn display(v: &Value) -> Value {
    if reference(v)
        && v.as_str()
            .and_then(|s| Uuid::parse_str(&s[PREFIX.len()..]).ok())
            .is_some()
    {
        v.clone()
    } else {
        json!(LOCAL)
    }
}

pub(super) fn local_value<'a>(b: &'a Binding, f: &Field, v: &Value) -> Option<&'a Value> {
    b.settings.get(&f.key).filter(|old| {
        v == LOCAL && !reference(old) && old.as_str().is_some_and(|s| Path::new(s).is_absolute())
    })
}

pub(super) fn upload(
    root: &Path,
    b: &Binding,
    f: &Field,
    body: &Value,
    credential: bool,
) -> Api<Value> {
    if !f.managed() || credential != (f.widget == "credential") {
        return Err(422);
    }
    let data = if credential {
        super::keys(body, &["revision", "field", "value"])?;
        let text = body["value"].as_str().ok_or(422u16)?;
        if text.is_empty() || text.len() > limit(f) || !text.bytes().all(|ch| ch.is_ascii_graphic())
        {
            return Err(422);
        }
        text.as_bytes().to_owned()
    } else {
        super::keys(body, &["revision", "field", "media_type", "data_base64"])?;
        let encoded = body["data_base64"].as_str().ok_or(422u16)?;
        if body["media_type"] != "audio/pcm" || encoded.len() > 4 * AUDIO.div_ceil(3) {
            return Err(422);
        }
        let pcm = STANDARD.decode(encoded).map_err(|_| 422u16)?;
        if pcm.is_empty()
            || pcm.len() > limit(f)
            || pcm.len() % 2 != 0
            || pcm.starts_with(b"RIFF")
            || pcm.starts_with(b"ID3")
            || pcm.starts_with(b"OggS")
            || pcm.starts_with(b"fLaC")
        {
            return Err(422);
        }
        pcm
    };
    let dir = directory(root, true)?;
    let token = format!("{PREFIX}{}", Uuid::new_v4());
    let path = dir.join(filename(b, f, &token).ok_or(500u16)?);
    collect(root, &dir, data.len() as u64)?;
    let mut tmp = tempfile::NamedTempFile::new_in(&dir).map_err(|_| 500u16)?;
    tmp.write_all(&data).map_err(|_| 500u16)?;
    tmp.as_file().sync_all().map_err(|_| 500u16)?;
    tmp.persist_noclobber(path).map_err(|_| 500u16)?;
    Ok(json!({"reference":token,"configured":true}))
}

fn digest_name(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

// Only files created by filename() belong to the upload quota and expiry policy.
// This directory also holds communication policies and native runtime state.
fn upload_id(name: &str) -> Option<&str> {
    let parts: Vec<_> = name.split('.').collect();
    let [sha, instance, arena, field, "credential" | "media-resource", id] = parts.as_slice()
    else {
        return None;
    };
    (digest_name(sha)
        && identifier(instance)
        && pcs_adapters::cli_adapter::ARENAS.contains(arena)
        && identifier(field)
        && Uuid::parse_str(id).ok()?.to_string() == *id)
        .then_some(*id)
}

// Under the same lock as CLI writes. Keep live refs, including any used by other instances.
// Age uncommitted or retired uploads to allow in-flight processes and drafts to finish.
fn collect(root: &Path, dir: &Path, mut bytes: u64) -> Api<()> {
    let current = super::super::package::read(root)
        .map_err(|_| 409u16)?
        .ok_or(409u16)?;
    let mut count = 0;
    for item in fs::read_dir(dir).map_err(|_| 500u16)? {
        let path = item.map_err(|_| 500u16)?.path();
        let meta = path.symlink_metadata().map_err(|_| 500u16)?;
        if !plain(&meta) {
            return Err(500);
        }
        let name = path.file_name().and_then(|x| x.to_str()).ok_or(500u16)?;
        if meta.is_dir() && digest_name(name) {
            continue;
        }
        if !meta.is_file() {
            return Err(500);
        }
        let Some(id) = upload_id(name) else {
            continue;
        };
        let key = format!("{PREFIX}{id}");
        if meta
            .modified()
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > Duration::from_secs(86400))
            && !current.values().any(|b| {
                b.settings
                    .as_object()
                    .is_some_and(|m| m.values().any(|v| v == &key))
            })
        {
            fs::remove_file(path).map_err(|_| 500u16)?;
            continue;
        }
        count += 1;
        bytes = bytes.saturating_add(meta.len());
        if count >= 512 || bytes > MAX_BYTES {
            return Err(413);
        }
    }
    Ok(())
}
