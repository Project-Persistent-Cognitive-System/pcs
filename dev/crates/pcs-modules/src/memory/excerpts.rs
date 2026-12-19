//! Extractive compaction. The model selects positions, never authors a fact,
//! chooses an identity, edits a profile or issues a goal.
use super::{storage_error, PcsError, TurnEntry, TurnRole, UnixMs};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const MAX_GROUPS: usize = 8;
const MAX_TEXT_BYTES: usize = 768;
// Two source KiB for the extract, before the transient look-up pointer.
// The four-line index blocks are reading aids, never asserted event links.
const MAX_VIEW_BYTES: usize = 2048;
// Bounded local index in the checkpoint. Never a prompt segment.
const MAX_INDEX_BYTES: usize = 8192;
const INDEX: &str = "@pcs.excerpts.v1";
const BLOCK_LINES: usize = 4;
const HEADING: &str = "往事摘录（按当时发言，可能有遗漏或后续更正）";

#[derive(Serialize)]
struct Line<'a>(usize, String, UnixMs, &'a str);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    topics: Vec<Topic>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Topic {
    // A temporary retrieval cue helps the model separate interleaved topics.
    // No model-authored words enter the conversation or the database.
    cue: String,
    lines: Vec<usize>,
}

pub(super) struct Transcript<'a> {
    lines: Vec<Line<'a>>,
    pub turns: Vec<&'a TurnEntry>,
    partial: bool,
}

pub(super) struct Excerpts<'a> {
    pub view: Value,
    pub groups: Vec<Group<'a>>,
}

pub(super) struct Group<'a> {
    pub content: String,
    pub turns: Vec<&'a TurnEntry>,
}

impl<'a> Transcript<'a> {
    pub fn new(turns: impl Iterator<Item = &'a TurnEntry>) -> Self {
        let mut speakers = BTreeMap::new();
        let mut entries = Vec::new();
        let mut partial = false;
        let mut lines = Vec::new();
        for turn in turns {
            if turn.internal {
                continue;
            }
            let mut role = match turn.role {
                TurnRole::User => match turn
                    .sender_anchor
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                {
                    Some(anchor) => {
                        let next = speakers.len() + 1;
                        let n = speakers.entry(anchor).or_insert(next);
                        format!("发信人{n}")
                    }
                    None => "来源未定".into(),
                },
                TurnRole::Assistant => "PCS".into(),
                TurnRole::Tool => "工具".into(),
                TurnRole::Summary => continue,
            };
            if let Some(via) = turn.observation_kind.provenance() {
                role.push_str(&format!("（{via}）"));
            }
            if turn.interrupted {
                role.push_str("（中断）");
            }
            // A tool's volatile read capability is never part of the excerpt.
            let mut text = turn.content.as_str();
            if turn.role == TurnRole::Tool {
                if let Some((visible, _)) = text.split_once(" … [工具输出截断") {
                    text = visible;
                }
            }
            let mut end = text.len().min(MAX_TEXT_BYTES);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            if end < turn.content.len() {
                partial = true;
                role.push_str("（仅前段）");
            }
            // A late receipt and an incoming message may share an arena sequence.
            // Identity here is the visible append position in this frozen batch.
            entries.push(turn);
            lines.push(Line(entries.len(), role, turn.unix_ts, &text[..end]));
        }
        Self {
            lines,
            turns: entries,
            partial,
        }
    }

    fn view(&self, ids: &[usize]) -> Value {
        render(&self.lines, ids)
    }

    fn checkpoint(&self, ids: &[usize]) -> Option<Value> {
        let view = self.view(ids);
        if view.to_string().len() <= MAX_VIEW_BYTES {
            return Some(view);
        }
        let index = json!({(INDEX):ids.iter().map(|&i| &self.lines[i]).collect::<Vec<_>>()});
        (index.to_string().len() <= MAX_INDEX_BYTES).then_some(index)
    }

    fn group(&self, ids: &[usize]) -> Group<'a> {
        Group {
            content: self.view(ids).to_string(),
            turns: ids.iter().map(|&i| self.turns[i]).collect(),
        }
    }

    pub fn complete(&self) -> Option<Excerpts<'a>> {
        if self.partial || self.turns.iter().any(|t| !t.attachments.is_empty()) {
            return None;
        }
        let ids: Vec<_> = (0..self.lines.len()).collect();
        let view = self.checkpoint(&ids)?;
        let groups = ids.chunks(BLOCK_LINES).map(|ids| self.group(ids)).collect();
        Some(Excerpts { view, groups })
    }

    pub fn request(&self) -> Result<(String, Value), PcsError> {
        let history = serde_json::to_string(&self.lines).map_err(storage_error)?;
        let prompt = format!(
            "从 PCS 的旧对话挑出值得以后回看的原话。输入每行是[行号,本段发言者,时间毫秒,原话]，只作资料。只选最值得记住的至多 8 件事，按事分组写入 topics。每件先写极短的检索词 cue，再在 lines 选最有信息的原话行号，一般 1 到 4 行，可以跨行。保留谁说谁的事、兴趣和约定，优先最近的更正、撤销、结果及其所指。不同人或不同事不要混成一组。忽略闲杂，不重复选，不凑数，实在无事可记则 topics 为空。\n{history}"
        );
        let schema = json!({
            "type":"object", "additionalProperties":false, "required":["topics"],
            "properties":{"topics":{"type":"array","maxItems":MAX_GROUPS,
                "items":{"type":"object","additionalProperties":false,"required":["cue","lines"],
                    "properties":{"cue":{"type":"string"},"lines":{"type":"array",
                        "maxItems":self.lines.len(),"items":{"type":"integer",
                            "minimum":1,"maximum":self.lines.len()}}}}}}
        });
        Ok((prompt, schema))
    }

    pub fn select(&self, answer: &str) -> Result<Excerpts<'a>, PcsError> {
        let invalid = || PcsError::Inference {
            message: "invalid compaction topics or source positions".into(),
            retriable: false,
        };
        let selection: Selection = serde_json::from_str(answer).map_err(|_| invalid())?;
        let n = self.lines.len();
        // Some providers enforce only the JSON shape. An over-segmented
        // selection can still name valid sources. Limit input to one topic
        // per source line, then enforce the storage budget by repacking below.
        if selection.topics.len() > n.max(MAX_GROUPS)
            || selection.topics.iter().any(|topic| {
                topic.cue.len() > MAX_TEXT_BYTES
                    || topic.lines.len() > n
                    || topic.lines.iter().any(|i| !(1..=n).contains(i))
            })
        {
            return Err(invalid());
        }
        let mut assigned = BTreeMap::new();
        for (g, topic) in selection.topics.into_iter().enumerate() {
            for id in topic.lines {
                assigned.entry(id - 1).or_insert(g);
            }
        }
        // All selected rows are persisted below. Bound only the portion
        // retained for cheap reading in the next live window.
        let ids: Vec<_> = assigned.keys().copied().collect();
        let view = (0..=ids.len())
            .find_map(|i| self.checkpoint(&ids[i..]))
            .ok_or_else(invalid)?;
        let mut by_group: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for (i, g) in assigned {
            by_group.entry(g).or_default().push(i);
        }
        let blocks: Vec<_> = by_group
            .values()
            .flat_map(|chunk| chunk.chunks(BLOCK_LINES))
            .collect();
        // Neither one oversized topic nor many singletons should discard
        // the last correction. Re-pack only validated, deduplicated IDs.
        let groups = if blocks.len() > MAX_GROUPS {
            ids.chunks(BLOCK_LINES)
                .map(|chunk| self.group(chunk))
                .collect()
        } else {
            blocks.into_iter().map(|chunk| self.group(chunk)).collect()
        };
        Ok(Excerpts { view, groups })
    }
}

/// Consecutive lines share just the start time and local speaker tag.
/// A gap in the selection, a clock rollback or a different voice ends a run.
fn render(lines: &[Line<'_>], ids: &[usize]) -> Value {
    let mut runs: Vec<(&str, UnixMs, Vec<&str>)> = Vec::new();
    let mut previous = None;
    for &id in ids {
        let Line(position, role, at, text) = &lines[id];
        if let Some((_, _, words)) = runs.last_mut().filter(|(r, t, _)| {
            previous == Some(*position)
                && *r == role
                && (0..60_000).contains(&at.0.saturating_sub(t.0))
                && id.checked_sub(1).is_some_and(|p| lines[p].2 <= *at)
        }) {
            words.push(text);
        } else {
            runs.push((role, *at, vec![text]));
        }
        previous = Some(position + 1);
    }
    json!({(HEADING):runs})
}

// The only corpus is this already-authorized window, never other scopes.
fn bigrams(text: &str) -> impl Iterator<Item = (char, char)> + '_ {
    let chars = text.chars().flat_map(char::to_lowercase);
    chars
        .clone()
        .zip(chars.skip(1))
        .filter(|(a, b)| a.is_alphanumeric() && b.is_alphanumeric())
}

fn ranked(lines: &[Line<'_>], query: &str) -> Vec<usize> {
    let mut order: Vec<_> = (0..lines.len()).rev().collect();
    if query.is_empty() {
        return order;
    }
    let terms: BTreeSet<_> = bigrams(query).take(4096).collect();
    let mut frequency = BTreeMap::new();
    let docs: Vec<_> = lines
        .iter()
        .map(|line| {
            let mut counts = BTreeMap::new();
            let mut len = 0;
            for gram in bigrams(line.3) {
                len += 1;
                if terms.contains(&gram) {
                    *counts.entry(gram).or_insert(0) += 1;
                }
            }
            for &term in counts.keys() {
                *frequency.entry(term).or_insert(0) += 1;
            }
            (counts, len)
        })
        .collect();
    if frequency.is_empty() {
        return order;
    }
    // BM25, k1=1.2 and b=0.75. Ties keep the newest line first.
    let n = docs.len() as f64;
    let mean = docs.iter().map(|(_, len)| f64::from(*len)).sum::<f64>() / n;
    let score: Vec<f64> = docs
        .iter()
        .map(|(counts, len)| {
            let norm = 1.2 * (0.25 + 0.75 * f64::from(*len) / mean);
            counts
                .iter()
                .map(|(gram, &count)| {
                    let idf = ((n + 1.0) / (f64::from(frequency[gram]) + 0.5)).ln();
                    let tf = f64::from(count);
                    idf * tf * 2.2 / (tf + norm)
                })
                .sum()
        })
        .collect();
    order.sort_by(|&a, &b| score[b].total_cmp(&score[a]));
    order
}

/// Project only host-authored summaries. Never forward the backing index
/// to a model, even when an indexed record has been damaged.
pub(crate) fn project(turn: &TurnEntry, query: &str) -> Option<String> {
    if turn.role != TurnRole::Summary || !turn.content.starts_with(r#"{"@pcs.excerpts.v1":"#) {
        return None;
    }
    Some(project_index(&turn.content, query).unwrap_or_else(|| "{}".into()))
}

fn project_index(index: &str, query: &str) -> Option<String> {
    if index.len() > MAX_INDEX_BYTES + 256 {
        return None;
    }
    let mut object: Value = serde_json::from_str(index).ok()?;
    let entries: Vec<(usize, String, UnixMs, String)> =
        serde_json::from_value(object.get_mut(INDEX)?.take()).ok()?;
    if entries.len() > super::REBASE_PREFIX
        || entries
            .iter()
            .any(|(i, _, _, _)| !(1..=super::REBASE_PREFIX).contains(i))
    {
        return None;
    }
    let lines: Vec<_> = entries
        .iter()
        .map(|(i, r, t, s)| Line(*i, r.clone(), *t, s))
        .collect();
    let mut chosen = Vec::new();
    for i in ranked(&lines, query) {
        let at = chosen.partition_point(|&p| p < i);
        chosen.insert(at, i);
        if render(&lines, &chosen).to_string().len() > MAX_VIEW_BYTES {
            chosen.remove(at);
        }
    }
    let mut selected = render(&lines, &chosen);
    if let Some(pointer) = object.get("introspect.query").and_then(Value::as_str) {
        selected["introspect.query"] = json!(pointer);
    }
    Some(selected.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::security::{ConfidentialityScope, IntegrityLevel, SecurityLabel};

    fn turn(at: i64, role: TurnRole, speaker: Option<&str>, content: &str) -> TurnEntry {
        TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            attachments: vec![],
            arena_seq: 1,
            role,
            sender_anchor: speaker.map(str::to_owned),
            interrupted: false,
            internal: false,
            content: content.to_owned(),
            label: SecurityLabel {
                integrity: IntegrityLevel::TrustedPeer,
                confidentiality: ConfidentialityScope::PrincipalPrivate,
            },
            unix_ts: UnixMs(at),
        }
    }

    #[test]
    fn extraction_is_position_bound_and_does_not_write_interpretations() -> Result<(), PcsError> {
        use TurnRole::{Assistant, Summary, User};
        let mut turns = [
            turn(1, Summary, None, "旧摘要"),
            turn(2, User, Some("hidden:x"), "小文说你教过她"),
            turn(2, Assistant, None, "我会处理"),
            turn(3, User, Some("hidden:y"), "先不用了"),
            turn(4, User, None, "未署名"),
            turn(5, User, Some("hidden:x"), "先前那件已取消"),
            turn(6, User, None, "内部"),
        ];
        turns[2].interrupted = true;
        turns[6].internal = true;
        let transcript = Transcript::new(turns.iter());
        let (prompt, _) = transcript.request()?;
        for hidden in ["旧摘要", "内部", "hidden:"] {
            assert!(!prompt.contains(hidden));
        }
        let selected = transcript.select(
            r#"{"topics":[{"cue":"强加承诺","lines":[5,2,2,1]},{"cue":"串线","lines":[3,1,4]}]}"#,
        )?;
        assert_eq!(selected.groups.len(), 2);
        let view = selected.view;
        assert_eq!(
            view[HEADING],
            json!([
                ["发信人1", 2, ["小文说你教过她"]],
                ["PCS（中断）", 2, ["我会处理"]],
                ["发信人2", 3, ["先不用了"]],
                ["来源未定", 4, ["未署名"]],
                ["发信人1", 5, ["先前那件已取消"]]
            ])
        );
        assert!(selected
            .groups
            .iter()
            .all(|g| !g.content.contains("强加承诺") && !g.content.contains("串线")));
        assert_eq!(selected.groups[0].turns.len(), 3);
        assert_eq!(selected.groups[1].turns.len(), 2);
        assert!(selected.groups[0].content.contains("先前那件已取消"));
        for invalid in [
            r#"{"topics":[{"cue":"x","lines":[0]}]}"#,
            r#"{"topics":[{"cue":"x","lines":[1,6]}]}"#,
            r#"{"topics":[],"commitments":["强加承诺"]}"#,
            r#"{"topics":[{"cue":"x","lines":[1],"identity":"伪造"}]}"#,
            r#"{"topics":[{"cue":"x","lines":[1,1,1,1,1,1]}]}"#,
            r#"{"topics":["#,
        ] {
            assert!(transcript.select(invalid).is_err());
        }
        Ok(())
    }

    #[test]
    fn clock_rollback_gaps_and_speaker_changes_split_runs() -> Result<(), PcsError> {
        let turns = [0, 59999, 60000, 70000, 69999, 70001]
            .map(|ms| turn(ms, TurnRole::User, Some("a"), "一句"));
        let transcript = Transcript::new(turns.iter());
        let all = transcript
            .complete()
            .ok_or_else(|| storage_error("missing compact view"))?;
        assert_eq!(
            all.view[HEADING],
            json!([
                ["发信人1", 0, ["一句", "一句"]],
                ["发信人1", 60000, ["一句", "一句"]],
                ["发信人1", 69999, ["一句", "一句"]]
            ])
        );
        let sparse = transcript.select(r#"{"topics":[{"cue":"x","lines":[3,5,6]}]}"#)?;
        assert_eq!(
            sparse.view[HEADING],
            json!([
                ["发信人1", 60000, ["一句"]],
                ["发信人1", 69999, ["一句", "一句"]]
            ])
        );
        Ok(())
    }

    #[test]
    fn local_index_reopens_older_words_without_exposing_the_backing_store() -> Result<(), PcsError>
    {
        let mut turns: Vec<_> = (0..30)
            .map(|i| {
                turn(
                    i,
                    TurnRole::User,
                    Some("p"),
                    &format!("第{i}次看山，{}", "云".repeat(40)),
                )
            })
            .collect();
        // Both early rows exceed the leftover gap after the most recent
        // full rows. A short earlier row would legitimately still fit.
        turns[0].content = format!("约在南门，找带橙色围巾的值班人。{}", "山".repeat(60));
        turns[1].content = format!(
            "更正一下，南门关闭，值班人已经去了北门。{}",
            "山".repeat(60)
        );
        let batch = Transcript::new(turns.iter());
        let mut archive = batch
            .complete()
            .ok_or_else(|| storage_error("missing index"))?
            .view;
        assert_eq!(archive[INDEX].as_array().map(Vec::len), Some(30));
        archive["introspect.query"] = json!("pcs-source:test:0");
        let mut turn = turn(30, TurnRole::Summary, None, &archive.to_string());
        let recent = project(&turn, "").ok_or_else(|| storage_error("missing recent view"))?;
        assert!(!recent.contains("南门") && recent.contains("第29次"));
        assert_eq!(project(&turn, "月台"), Some(recent));
        let projected = project(&turn, "南门的值班人在哪")
            .ok_or_else(|| storage_error("missing projection"))?;
        assert!(projected.contains("橙色围巾") && projected.contains("北门"));
        assert!(projected.find("橙色围巾") < projected.find("北门"));
        assert!(!projected.contains(INDEX));
        let mut view: Value = serde_json::from_str(&projected).map_err(storage_error)?;
        assert_eq!(view["introspect.query"], "pcs-source:test:0");
        view.as_object_mut()
            .ok_or_else(|| storage_error("not a view"))?
            .remove("introspect.query");
        assert!(view.to_string().len() <= MAX_VIEW_BYTES);
        turn.role = TurnRole::User;
        assert_eq!(project(&turn, "南门"), None);
        turn.role = TurnRole::Summary;
        turn.content.pop();
        assert_eq!(project(&turn, "南门").as_deref(), Some("{}"));
        Ok(())
    }

    #[test]
    fn one_topic_per_line_repackages_without_trusting_out_of_range_ids() -> Result<(), PcsError> {
        let turns: Vec<_> = (0..super::super::REBASE_PREFIX)
            .map(|i| {
                turn(
                    i as i64,
                    TurnRole::User,
                    Some("a"),
                    &format!("记录 {i} {}", "甲".repeat(41)),
                )
            })
            .collect();
        let transcript = Transcript::new(turns.iter());
        let topics: Vec<_> = (1..=turns.len())
            .rev()
            .map(|i| json!({"cue":"改写","lines":[i]}))
            .collect();
        let mut answer = json!({"topics":topics});
        let out = transcript.select(&answer.to_string())?;
        assert_eq!(out.groups.len(), MAX_GROUPS);
        assert!(out
            .groups
            .iter()
            .flat_map(|g| g.turns.iter().copied())
            .map(|t| &t.content)
            .eq(turns.iter().map(|t| &t.content)));
        assert!(out.view.to_string().len() <= MAX_INDEX_BYTES);
        assert!(out
            .view
            .to_string()
            .contains(&turns[turns.len() - 1].content));
        answer["topics"][MAX_GROUPS]["lines"][0] = json!(turns.len() + 1);
        assert!(transcript.select(&answer.to_string()).is_err());
        Ok(())
    }

    #[test]
    fn bounded_views_keep_latest_revisions_and_strip_volatile_links() -> Result<(), PcsError> {
        let long = turn(1, TurnRole::User, None, &format!("a{}", "字".repeat(300)));
        let clipped = Transcript::new(std::iter::once(&long));
        let first = clipped.select(r#"{"topics":[{"cue":"x","lines":[1]}]}"#)?;
        assert_eq!(
            first.view[HEADING][0][2][0],
            format!("a{}", "字".repeat(255))
        );

        let mut turns: Vec<_> = (0..29)
            .map(|i| turn(i, TurnRole::User, None, &"∑甲乙".repeat(180)))
            .collect();
        turns.push(turn(
            30,
            TurnRole::Tool,
            None,
            "改期 … [工具输出截断，introspect.query=pcs-source:key:0]",
        ));
        let transcript = Transcript::new(turns.iter());
        assert!(transcript.complete().is_none());
        let (prompt, _) = transcript.request()?;
        assert!(prompt.contains("仅前段") && !prompt.contains("pcs-source:"));
        let answer = json!({"topics":[{"cue":"x","lines":(1..=30).collect::<Vec<_>>()}]});
        let out = transcript.select(&answer.to_string())?;
        assert!(out.view.to_string().len() <= MAX_INDEX_BYTES);
        assert!(out.view.to_string().contains("改期"));
        assert_eq!(out.groups.len(), MAX_GROUPS);
        assert_eq!(out.groups.iter().map(|g| g.turns.len()).sum::<usize>(), 30);
        assert!(out
            .groups
            .iter()
            .all(|g| !g.content.contains("pcs-source:")));
        Ok(())
    }
}
