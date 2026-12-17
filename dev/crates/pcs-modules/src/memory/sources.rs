//! Volatile, exact-source reads shared by truncated receipts and rebased turns.
use super::{
    storage_error, ArenaKey, CompactionPlan, PcsError, SecurityLabel, Serialize, TurnRole, UnixMs,
    Uuid, Value, VerifiedOutcome, TOOL_WINDOW_BYTES,
};
use pcs_core::ports::SourcePage;
use std::{
    collections::VecDeque,
    io::{self, Write},
};

const PAGE: usize = 2048;
const MAX_BYTES: usize = 256 * 1024;
const CAPACITY: usize = 32;

pub(super) struct Source {
    id: Uuid,
    arena: ArenaKey,
    label: SecurityLabel,
    through: u64,
    since: UnixMs,
    text: String,
}

impl Source {
    pub(super) fn reference(&self) -> String {
        format!("pcs-source:{}:0", self.id)
    }
}

#[derive(Default)]
pub(super) struct Archive(VecDeque<Source>);

impl Archive {
    pub(super) fn insert(&mut self, source: Source) {
        if self.0.len() == CAPACITY {
            self.0.pop_front();
        }
        self.0.push_back(source);
    }

    pub(super) fn read(
        &mut self,
        arena: &ArenaKey,
        label: &SecurityLabel,
        through: u64,
        reference: &str,
    ) -> Option<(SourcePage, UnixMs)> {
        let (key, offset) = reference.strip_prefix("pcs-source:")?.split_once(':')?;
        let id = Uuid::parse_str(key).ok()?;
        let start = offset.parse::<usize>().ok()?;
        let pos = self.0.iter().position(|s| {
            s.id == id && &s.arena == arena && &s.label == label && s.through <= through
        })?;
        let s = &self.0[pos];
        if start >= s.text.len() || !s.text.is_char_boundary(start) {
            return None;
        }
        let mut end = (start + PAGE).min(s.text.len());
        while !s.text.is_char_boundary(end) {
            end -= 1;
        }
        let page = SourcePage {
            text: s.text[start..end].to_owned(),
            next: (end < s.text.len()).then(|| format!("pcs-source:{id}:{end}")),
        };
        let source = self.0.remove(pos)?;
        let since = source.since;
        self.0.push_back(source);
        Some((page, since))
    }
}

struct PreviewBuffer {
    bytes: Vec<u8>,
    capacity: usize,
    truncated: bool,
}

impl Write for PreviewBuffer {
    fn write(&mut self, incoming: &[u8]) -> io::Result<usize> {
        let available = self.capacity - self.bytes.len();
        let count = available.min(incoming.len());
        self.bytes.extend_from_slice(&incoming[..count]);
        if count != incoming.len() {
            self.truncated = true;
            return Err(io::Error::from(io::ErrorKind::WriteZero));
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode(value: &impl Serialize) -> Result<(String, bool), PcsError> {
    let mut buffer = PreviewBuffer {
        bytes: Vec::new(),
        capacity: MAX_BYTES,
        truncated: false,
    };
    if let Err(error) = serde_json::to_writer(&mut buffer, value) {
        if !buffer.truncated {
            return Err(storage_error(error));
        }
    }
    if let Err(error) = std::str::from_utf8(&buffer.bytes) {
        buffer.bytes.truncate(error.valid_up_to());
    }
    Ok((
        String::from_utf8(buffer.bytes).map_err(storage_error)?,
        buffer.truncated,
    ))
}

pub(super) fn tool(
    value: &Value,
    outcome: &VerifiedOutcome,
    label: &SecurityLabel,
) -> Result<(String, Option<Source>), PcsError> {
    let (text, overflow) = encode(value)?;
    if text.len() <= TOOL_WINDOW_BYTES {
        return Ok((text, None));
    }
    let marker = if overflow {
        " … [工具输出截断，超出原文缓存上限]".to_owned()
    } else {
        format!(
            " … [工具输出截断，introspect.query=pcs-source:{}:0]",
            outcome.task_id
        )
    };
    let mut cut = TOOL_WINDOW_BYTES - marker.len();
    while !text.is_char_boundary(cut) {
        cut -= 1;
    }
    let preview = format!("{}{marker}", &text[..cut]);
    let source = (!overflow).then(|| Source {
        id: outcome.task_id,
        arena: outcome.arena_key.clone(),
        label: label.clone(),
        through: outcome.trigger_seq,
        since: outcome.unix_ts,
        text,
    });
    Ok((preview, source))
}

pub(super) fn prefix(
    plan: &CompactionPlan,
    label: &SecurityLabel,
) -> Result<Option<Source>, PcsError> {
    #[derive(Serialize)]
    struct Excerpt<'a> {
        role: TurnRole,
        seq: u64,
        interrupted: bool,
        text: &'a str,
    }
    let turns: Vec<_> = plan
        .turns
        .iter()
        .filter(|t| !t.internal && t.role != TurnRole::Summary)
        .collect();
    if turns.iter().any(|t| &t.label != label) {
        return Ok(None);
    }
    let Some(since) = turns.iter().map(|t| t.unix_ts).min_by_key(|t| t.0) else {
        return Ok(None);
    };
    let rows: Vec<_> = turns
        .iter()
        .map(|t| Excerpt {
            role: t.role,
            seq: t.arena_seq,
            interrupted: t.interrupted,
            text: &t.content,
        })
        .collect();
    let (text, overflow) = encode(&rows)?;
    Ok((!overflow).then(|| Source {
        id: Uuid::now_v7(),
        arena: plan.arena.clone(),
        label: label.clone(),
        through: plan.compacted_up_to_seq,
        since,
        text,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::security::{ConfidentialityScope, IntegrityLevel};

    #[test]
    fn archive_has_byte_and_lru_limits() -> Result<(), Box<dyn std::error::Error>> {
        let arena = ArenaKey::from("lab");
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::Public,
            integrity: IntegrityLevel::TrustedPeer,
        };
        let source = |n| Source {
            id: Uuid::from_u128(n),
            arena: arena.clone(),
            label: label.clone(),
            since: UnixMs(1),
            through: 1,
            text: "原文".into(),
        };
        let mut archive = Archive::default();
        for n in 0..CAPACITY {
            archive.insert(source(n as u128));
        }
        let first = source(0).reference();
        assert!(archive.read(&arena, &label, 1, &first).is_some());
        archive.insert(source(999));
        assert!(archive
            .read(&arena, &label, 1, &source(1).reference())
            .is_none());
        assert!(archive.read(&arena, &label, 1, &first).is_some());
        for key in [
            "pcs-source:unknown",
            &format!("pcs-source:{}:1", Uuid::nil()),
            &format!("pcs-source:{}:9999999", Uuid::nil()),
        ] {
            assert!(archive.read(&arena, &label, 1, key).is_none());
        }
        let (text, overflow) = encode(&"多".repeat(MAX_BYTES))?;
        assert!(overflow && text.len() <= MAX_BYTES);
        Ok(())
    }
}
