//! Bounded, redacted control history. The receiver and SQLite owner live off
//! the cognitive runtime. Telemetry delivery is lossy, never a control barrier.
use crate::control_plane::Operation;
use pcs_core::{
    bus::{StampedTelemetry, TelemetryBroadcast, TelemetryEvent},
    clock::TimeSource,
    error::PcsError,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const EVENT_CAP: i64 = 150_000;
const ATTEMPT_CAP: i64 = 50_000;
type Reply = Result<Value, u16>;
type Request = (Operation, Value, oneshot::Sender<Reply>);
pub trait Pricing: Default + Send + 'static {
    fn defaults() -> Value;
    fn support() -> Value;
    fn validate(rates: &Value) -> Result<(), u16>;
    fn rate(attempt: &Value, rates: &Value) -> Value;
    fn push(&mut self, attempt: &Value);
    fn finish(self) -> Value;
}
#[derive(Clone)]
pub struct History(mpsc::Sender<Request>);
pub struct Recorder {
    requests: mpsc::Receiver<Request>,
    events: broadcast::Receiver<Arc<StampedTelemetry>>,
    clock: Arc<dyn TimeSource>,
    path: PathBuf,
}
impl History {
    pub fn channel(
        database: &std::path::Path,
        telemetry: &TelemetryBroadcast,
        clock: Arc<dyn TimeSource>,
    ) -> (Self, Recorder) {
        let mut path = database.as_os_str().to_os_string();
        path.push(".history.sqlite3");
        let (send, requests) = mpsc::channel(16);
        (
            Self(send),
            Recorder {
                requests,
                events: telemetry.stamped(),
                clock,
                path: path.into(),
            },
        )
    }
    pub async fn request(&self, op: Operation, body: Value) -> Reply {
        let (tx, rx) = oneshot::channel();
        self.0.try_send((op, body, tx)).map_err(|_| 503u16)?;
        rx.await.map_err(|_| 503u16)?
    }
}
fn storage<T>(_: T) -> PcsError {
    PcsError::Storage("history unavailable".into())
}
fn unavailable<T>(_: T) -> u16 {
    503
}

impl Recorder {
    pub async fn run<P: Pricing>(self, stop: CancellationToken) -> Result<(), PcsError> {
        let (tx, rx) = oneshot::channel();
        let handle = tokio::runtime::Handle::current();
        let shutdown = stop.clone();
        let worker = std::thread::Builder::new()
            .name("pcs-history".into())
            .spawn(move || {
                let result = handle.block_on(self.drain::<P>(shutdown));
                let _ = tx.send(result);
            });
        if worker.is_err() || !matches!(rx.await, Ok(Ok(()))) {
            // Dropping the command receiver makes reads and writes return 503.
            // A failed auxiliary store must not tear down the agent or raw SSE.
            tracing::warn!("control history unavailable; restart after repairing its storage");
            stop.cancelled().await;
        }
        Ok(())
    }
    async fn drain<P: Pricing>(mut self, stop: CancellationToken) -> Result<(), PcsError> {
        let now = || self.clock.unix_now().0;
        crate::plugin_store::check_path(&self.path)?;
        let mut store = Store::open::<P>(Connection::open(&self.path).map_err(storage)?, now())
            .map_err(storage)?;
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut requests_open = true;
        loop {
            let mut batch = Vec::new();
            let mut skipped = 0;
            let mut request = None;
            let mut finish = false;
            tokio::select! {
              ()=stop.cancelled()=>finish=true,
              _=tick.tick()=>store.prune(now()).map_err(storage)?,
              item=self.requests.recv(),if requests_open=>{
                  requests_open=item.is_some(); request=item;
              }
              event=self.events.recv()=>match event{
                 Ok(row)=>batch.push(row),
                 Err(broadcast::error::RecvError::Lagged(n))=>skipped=n,
                 Err(broadcast::error::RecvError::Closed)=>finish=true,
              }
            }
            for _ in 0..pcs_core::bus::TELEMETRY_CAPACITY {
                match self.events.try_recv() {
                    Ok(row) => batch.push(row),
                    Err(broadcast::error::TryRecvError::Lagged(n)) => skipped += n,
                    Err(_) => break,
                }
            }
            if store.hours() > 0 && (!batch.is_empty() || skipped > 0) {
                store.insert::<P>(&batch, skipped, now()).map_err(storage)?;
            }
            if let Some((op, body, reply)) = request {
                if !reply.is_closed() {
                    let _ = reply.send(store.handle::<P>(op, body, now()));
                }
            }
            if finish {
                store
                    .db
                    .execute("DELETE FROM preferences WHERE k='unclean'", [])
                    .map_err(storage)?;
                return Ok(());
            }
        }
    }
}

struct Store {
    db: Connection,
    settings: Value,
    rates: Value,
}
fn pref(db: &Connection, key: &str, fallback: Value) -> rusqlite::Result<Value> {
    let raw: Option<String> = db
        .query_row("SELECT v FROM preferences WHERE k=?1", [key], |r| r.get(0))
        .optional()?;
    match raw {
        None => Ok(fallback),
        Some(raw) => serde_json::from_str(&raw).map_err(|_| rusqlite::Error::InvalidQuery),
    }
}
fn gap(db: &Connection, reason: &str, at: i64) -> rusqlite::Result<()> {
    db.execute(
        "INSERT OR REPLACE INTO gaps(reason,at_ms) VALUES(?1,?2)",
        params![reason, at],
    )?;
    Ok(())
}
impl Store {
    fn open<P: Pricing>(db: Connection, now: i64) -> rusqlite::Result<Self> {
        db.busy_timeout(Duration::from_secs(2))?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA secure_delete=ON;
        CREATE TABLE IF NOT EXISTS preferences(k TEXT PRIMARY KEY,v TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS gaps(reason TEXT PRIMARY KEY,at_ms INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS event_log(seq INTEGER PRIMARY KEY AUTOINCREMENT,at_ms INTEGER NOT NULL,
          kind TEXT NOT NULL, arena TEXT, event TEXT NOT NULL,attempt TEXT);
        CREATE INDEX IF NOT EXISTS timeline ON event_log(at_ms);
        CREATE INDEX IF NOT EXISTS event_kind ON event_log(kind,seq);
        CREATE INDEX IF NOT EXISTS event_arena ON event_log(arena,seq);
        CREATE INDEX IF NOT EXISTS charges ON event_log(seq) WHERE attempt IS NOT NULL;")?;
        let settings = pref(&db, "history", json!({"revision":0,"retention_hours":24}))?;
        let rates = pref(&db, "rates", P::defaults())?;
        if !settings["retention_hours"]
            .as_u64()
            .is_some_and(|h| h <= 720)
            || !settings["revision"].is_u64()
            || !rates["revision"].is_u64()
            || P::validate(&rates).is_err()
        {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let mut store = Self {
            db,
            settings,
            rates,
        };
        if store.hours() > 0 && pref(&store.db, "unclean", json!(false))? == true {
            gap(&store.db, "unclean_shutdown", now)?;
        }
        store.db.execute(
            "INSERT OR REPLACE INTO preferences VALUES('unclean','true')",
            [],
        )?;
        store.prune(now)?;
        Ok(store)
    }
    fn hours(&self) -> i64 {
        self.settings["retention_hours"].as_i64().unwrap_or(0)
    }
    fn cutoff(&self, now: i64) -> i64 {
        now.saturating_sub(self.hours() * 3_600_000)
    }
    fn prune(&mut self, now: i64) -> rusqlite::Result<()> {
        let cut = self.cutoff(now);
        let disabled = self.hours() == 0;
        let tx = self.db.transaction()?;
        if disabled {
            tx.execute_batch("DELETE FROM event_log;DELETE FROM gaps;")?;
        } else {
            tx.execute("DELETE FROM gaps WHERE at_ms < ?1", [cut])?;
            if tx.execute("DELETE FROM event_log WHERE at_ms < ?1", [cut])? > 0 {
                gap(&tx, "retention", now)?;
            }
        }
        tx.commit()
    }
    fn insert<P: Pricing>(
        &mut self,
        batch: &[Arc<StampedTelemetry>],
        skipped: u64,
        now: i64,
    ) -> rusqlite::Result<()> {
        let cut = self.cutoff(now);
        let tx = self.db.transaction()?;
        if skipped > 0 {
            gap(&tx, "subscriber_lag", now)?;
        }
        for row in batch {
            if row.at_ms < cut {
                gap(&tx, "retention", now)?;
                continue;
            }
            let (event, attempt) = project::<P>(row, &self.rates);
            let encoded = event.to_string();
            let rated = attempt.map(|a| a.to_string());
            if encoded.len() > 32768 || rated.as_ref().is_some_and(|v| v.len() > 32768) {
                gap(&tx, "oversize", now)?;
                continue;
            }
            tx.prepare_cached(
                "INSERT INTO event_log(at_ms,kind,arena,event,attempt) VALUES(?1,?2,?3,?4,?5)",
            )?
            .execute(params![
                row.at_ms,
                event["kind"].as_str(),
                event["arena_key"].as_str(),
                encoded,
                rated
            ])?;
        }
        // Amortize the cap scan, independently protecting attempts from idle ticks.
        let last = tx.last_insert_rowid();
        if last % 1024 < batch.len() as i64 {
            for (cap, reason, condition) in [
                (EVENT_CAP, "event_capacity", "attempt IS NULL"),
                (ATTEMPT_CAP, "attempt_capacity", "attempt IS NOT NULL"),
            ] {
                if last < cap {
                    continue;
                }
                let sql=format!("DELETE FROM event_log WHERE {condition} AND seq <=
                     (SELECT seq FROM event_log WHERE {condition} ORDER BY seq DESC LIMIT 1 OFFSET ?1)");
                if tx.execute(&sql, [cap])? > 0 {
                    gap(&tx, reason, now)?;
                }
            }
        }
        tx.commit()
    }
    fn handle<P: Pricing>(&mut self, op: Operation, body: Value, now: i64) -> Reply {
        use Operation::*;
        match op {
            Retention => Ok(self.settings.clone()),
            Rates => Ok(self.public_rates::<P>()),
            SetRetention | SetRates => {
                let history = op == SetRetention;
                let old = if history { &self.settings } else { &self.rates };
                let version = body["revision"].as_u64().ok_or(422u16)?;
                if old["revision"] != version {
                    return Err(409);
                }
                let mut next = body;
                if history {
                    if next.as_object().map_or(0, |o| o.len()) != 2
                        || !next["retention_hours"].as_u64().is_some_and(|h| h <= 720)
                    {
                        return Err(422);
                    }
                } else {
                    P::validate(&next)?;
                }
                next["revision"] = json!(version.checked_add(1).ok_or(409u16)?);
                let tx = self.db.transaction().map_err(unavailable)?;
                tx.execute(
                    "INSERT OR REPLACE INTO preferences(k,v) VALUES(?1,?2)",
                    params![if history { "history" } else { "rates" }, next.to_string()],
                )
                .map_err(unavailable)?;
                if history {
                    let hours = next["retention_hours"].as_i64().ok_or(422u16)?;
                    if hours == 0 {
                        tx.execute_batch("DELETE FROM event_log;DELETE FROM gaps;")
                            .map_err(unavailable)?;
                    } else if self.settings["retention_hours"] == 0 {
                        gap(&tx, "previously_disabled", now).map_err(unavailable)?;
                    } else if tx
                        .execute(
                            "DELETE FROM event_log WHERE at_ms<?1",
                            [now.saturating_sub(hours * 3_600_000)],
                        )
                        .map_err(unavailable)?
                        > 0
                    {
                        gap(&tx, "retention", now).map_err(unavailable)?;
                    }
                }
                tx.commit().map_err(unavailable)?;
                if history {
                    self.settings = next;
                    if self.hours() == 0 {
                        let _ = self.db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
                    }
                    Ok(self.settings.clone())
                } else {
                    self.rates = next;
                    Ok(self.public_rates::<P>())
                }
            }
            History | Billing => self.query::<P>(op == Billing, body, now),
            _ => Err(404),
        }
    }
    fn public_rates<P: Pricing>(&self) -> Value {
        let mut out = self.rates.clone();
        out["support"] = P::support();
        out
    }
    fn query<P: Pricing>(&self, billing: bool, body: Value, now: i64) -> Reply {
        let q: Query = serde_json::from_value(body).map_err(|_| 422u16)?;
        let limit = q.limit.unwrap_or(100);
        if !(1..=500).contains(&limit)
            || q.from_ms.zip(q.to_ms).is_some_and(|(a, b)| a > b)
            || (!billing && (q.provider_id.is_some() || q.model_id.is_some()))
        {
            return Err(422);
        }
        let (top, before) = if let Some(cursor) = q.cursor {
            let (top, before) = cursor.split_once('.').ok_or(422u16)?;
            let top = top.parse::<i64>().map_err(|_| 422u16)?;
            let before = before.parse::<i64>().map_err(|_| 422u16)?;
            if before <= 0 || before > top {
                return Err(422);
            }
            (top, before)
        } else {
            let max = self
                .db
                .query_row("SELECT COALESCE(max(seq),0) FROM event_log", [], |r| {
                    r.get::<_, i64>(0)
                })
                .map_err(unavailable)?;
            (max, max.saturating_add(1))
        };
        let observed = self
            .db
            .prepare("SELECT reason,at_ms FROM gaps ORDER BY reason")
            .map_err(unavailable)?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
            .map_err(unavailable)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(unavailable)?;
        let mut gaps: Vec<_> = observed.iter().map(|(reason, _)| reason.clone()).collect();
        let gap_details: Vec<_> = observed
            .into_iter()
            .map(|(reason, at)| json!({"reason":reason,"last_observed_ms":at}))
            .collect();
        if self.hours() == 0 {
            gaps.push("disabled".to_owned());
        } else if q.from_ms.is_some_and(|start| start < self.cutoff(now))
            && !gaps.iter().any(|g| g == "retention")
        {
            gaps.push("retention".to_string());
        }
        let mut sql = String::from("SELECT seq,");
        sql.push_str(if billing {
            "attempt FROM event_log WHERE attempt IS NOT NULL"
        } else {
            "event FROM event_log WHERE seq<?3"
        });
        sql.push_str(" AND seq<=?1 AND at_ms>=?2");
        let mut args = vec![
            rusqlite::types::Value::Integer(top),
            q.from_ms.unwrap_or(i64::MIN).max(self.cutoff(now)).into(),
        ];
        if !billing {
            args.push(before.into());
        }
        if let Some(t) = q.to_ms {
            sql.push_str(" AND at_ms<=?");
            args.push(t.into());
        }
        if let Some(seq) = q.trigger_seq {
            sql.push_str(" AND json_extract(event,'$.trigger_seq')=?");
            args.push(i64::try_from(seq).map_err(|_| 422u16)?.into());
        }
        for (key, val) in [
            ("arena", q.arena_key),
            ("kind", q.kind),
            (
                "json_extract(event,'$.details.concern_id')",
                q.concern_id.map(|v| v.to_string()),
            ),
            (
                "json_extract(event,'$.details.goal_id')",
                q.goal_id.map(|v| v.to_string()),
            ),
            (
                "json_extract(event,'$.run_id')",
                q.run_id.map(|v| v.to_string()),
            ),
            (
                "json_extract(event,'$.wave_id')",
                q.wave_id.map(|v| v.to_string()),
            ),
            (
                "json_extract(event,'$.task_id')",
                q.task_id.map(|v| v.to_string()),
            ),
            (
                "json_extract(event,'$.logical_id')",
                q.logical_id.map(|v| v.to_string()),
            ),
            (
                "json_extract(event,'$.attempt_id')",
                q.attempt_id.map(|v| v.to_string()),
            ),
            ("json_extract(attempt,'$.provider_id')", q.provider_id),
            ("json_extract(attempt,'$.model_id')", q.model_id),
        ] {
            if let Some(value) = val {
                if value.is_empty() || value.len() > 256 {
                    return Err(422);
                }
                sql.push_str(" AND ");
                sql.push_str(key);
                sql.push_str("=?");
                args.push(value.into());
            }
        }
        sql.push_str(" ORDER BY seq DESC");
        let mut statement = self.db.prepare(&sql).map_err(unavailable)?;
        let mut rows = statement
            .query(rusqlite::params_from_iter(args))
            .map_err(unavailable)?;
        let mut items = Vec::new();
        let mut last = before;
        let mut next = None;
        let mut summary = P::default();
        while let Some(row) = rows.next().map_err(unavailable)? {
            let seq: i64 = row.get(0).map_err(unavailable)?;
            let raw: String = row.get(1).map_err(unavailable)?;
            let item: Value = serde_json::from_str(&raw).map_err(unavailable)?;
            if billing {
                summary.push(&item);
            }
            if seq >= before {
                continue;
            }
            if items.len() == limit {
                next = Some(format!("{top}.{last}"));
                if !billing {
                    break;
                }
            } else {
                items.push(item);
                last = seq;
            }
        }
        if billing {
            Ok(
                json!({"attempts":items,"summary":summary.finish(),"next_cursor":next,"gaps":gaps,"gap_details":gap_details}),
            )
        } else {
            Ok(
                json!({"events":items,"next_cursor":next,"gaps":gaps,"gap_details":gap_details,"retention_hours":self.hours()}),
            )
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    from_ms: Option<i64>,
    to_ms: Option<i64>,
    limit: Option<usize>,
    cursor: Option<String>,
    arena_key: Option<String>,
    kind: Option<String>,
    trigger_seq: Option<u64>,
    concern_id: Option<Uuid>,
    goal_id: Option<Uuid>,
    run_id: Option<Uuid>,
    wave_id: Option<Uuid>,
    logical_id: Option<Uuid>,
    attempt_id: Option<Uuid>,
    task_id: Option<Uuid>,
    provider_id: Option<String>,
    model_id: Option<String>,
}

fn project<P: Pricing>(stamp: &StampedTelemetry, rates: &Value) -> (Value, Option<Value>) {
    use TelemetryEvent::*;
    let (kind, details) = match stamp.event.as_ref() {
        SpeechSegmentDelivered {
            arena_key,
            task_id,
            arena_seq,
            segment_index,
            text,
            ..
        } => (
            "SpeechSegmentDelivered",
            json!({"arena_key":arena_key,"task_id":task_id,"arena_seq":arena_seq,"segment_index":segment_index,"chars":text.chars().count()}),
        ),
        OutcomeVerified {
            wave_id,
            task_id,
            arena_key,
            succeeded,
            interrupted,
            delivered_chars,
            ..
        } => (
            "OutcomeVerified",
            json!({"wave_id":wave_id,"task_id":task_id,"arena_key":arena_key,"succeeded":succeeded,"interrupted":interrupted,"delivered_chars":delivered_chars}),
        ),
        MindTick {
            dmn_triggered,
            updated_mono_ms,
            ..
        } => (
            "MindTick",
            json!({"dmn_triggered":dmn_triggered,"updated_mono_ms":updated_mono_ms}),
        ),
        // This explicit allowlist requires a privacy decision for each new event variant.
        SubscriberOverloaded { .. }
        | SubscriberHighWater { .. }
        | SystemReloaded { .. }
        | PerceptStamped { .. }
        | AttentionAssessed { .. }
        | ConsciousWaveBroadcast { .. }
        | TaskStateChanged { .. }
        | PlanningMemory { .. }
        | AgencyDecision(_)
        | GoalEvidenceApplied { .. }
        | ModelCallTrace { .. }
        | PluginUsage { .. } => {
            let raw = json!(&*stamp.event);
            let (key, value) = raw
                .as_object()
                .and_then(|o| o.iter().next())
                .map_or(("", Value::Null), |(k, v)| (k.as_str(), v.clone()));
            return assemble::<P>(stamp, key, value, rates);
        }
    };
    assemble::<P>(stamp, kind, details, rates)
}
fn assemble<P: Pricing>(
    stamp: &StampedTelemetry,
    kind: &str,
    details: Value,
    rates: &Value,
) -> (Value, Option<Value>) {
    let mut attempt = None;
    let mut id = details["attempt_id"].clone();
    let duration = details["duration_ms"]
        .as_u64()
        .or_else(|| details["latency_ms"].as_u64());
    let started = details["started_at_ms"].as_i64().or_else(|| {
        if details["phase"] == "started" {
            Some(stamp.at_ms)
        } else {
            None
        }
    });
    if matches!(kind, "ModelCallTrace" | "PluginUsage") {
        let mut row = details.clone();
        if kind == "PluginUsage" {
            id = json!(stamp.event_id);
            row["attempt_id"] = id.clone();
            row["protocol"] = json!("plugin");
            row["task_role"] = json!("plugin");
            row["logical_id"] = Value::Null;
            row["started_at_ms"] = Value::Null;
            row["usage_details"] =
                json!({"plugin":true,"offline":details["offline"],"units":details["units"]});
            if details["audio_ms"] == true {
                row["usage_details"]["audio_seconds"] =
                    json!(details["units"].as_u64().unwrap_or_default() as f64 / 1000.);
            }
        }
        row["at_ms"] = json!(stamp.at_ms);
        row["run_id"] = json!(stamp.run_id);
        row["event_id"] = json!(stamp.event_id);
        row["rate_revision"] = rates["revision"].clone();
        attempt = Some(P::rate(&row, rates));
    }
    (
        json!({"event_id":stamp.event_id,"run_id":stamp.run_id,"kind":kind,"at_ms":stamp.at_ms,
        "started_ms":started,"duration_ms":duration,"arena_key":details["arena_key"],
        "trigger_seq":details.get("trigger_seq").unwrap_or(&details["arena_seq"]),
        "wave_id":details["wave_id"],"task_id":details["task_id"],"logical_id":details["logical_id"],
        "attempt_id":id,"details":details}),
        attempt,
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::{clock::TokioWallClock, security::ConfidentialityScope};
    type Test = Result<(), Box<dyn std::error::Error>>;
    #[derive(Default)]
    struct Count(usize);
    impl Pricing for Count {
        fn defaults() -> Value {
            json!({"rates":[],"revision":0})
        }
        fn support() -> Value {
            json!([])
        }
        fn validate(body: &Value) -> Result<(), u16> {
            body["rates"].as_array().map(|_| ()).ok_or(422)
        }
        fn rate(a: &Value, s: &Value) -> Value {
            let mut v = a.clone();
            v["price_revision"] = s["revision"].clone();
            v
        }
        fn push(&mut self, _: &Value) {
            self.0 += 1
        }
        fn finish(self) -> Value {
            json!({"attempts":self.0})
        }
    }
    fn stamp(event: TelemetryEvent, at_ms: i64) -> Arc<StampedTelemetry> {
        Arc::new(StampedTelemetry {
            event: Arc::new(event),
            at_ms,
            run_id: Uuid::new_v4(),
            event_id: Uuid::new_v4(),
        })
    }
    fn usage() -> TelemetryEvent {
        TelemetryEvent::PluginUsage {
            task_id: Uuid::new_v4(),
            arena_key: "private".into(),
            wave_id: None,
            instance: "example".into(),
            provider_id: Some("example".into()),
            model_id: Some("small".into()),
            units: 1250,
            audio_ms: true,
            offline: false,
        }
    }
    fn get(
        store: &mut Store,
        op: Operation,
        params: Value,
        now: i64,
    ) -> Result<Value, std::io::Error> {
        store
            .handle::<Count>(op, params, now)
            .map_err(|s| std::io::Error::other(format!("request failed {s}")))
    }
    #[test]
    fn agency_history_joins_by_exact_scope_revision_and_trigger() -> Test {
        use pcs_core::agency::{Cue, Decision};
        let mut store = Store::open::<Count>(Connection::open_in_memory()?, 0)?;
        let id = Uuid::new_v4();
        let goal = Uuid::new_v4();
        let offer = Decision::new(&"studio".into(), 42, Some(Cue::Concern(id, 3)), &[]);
        let mut result = offer.clone();
        result.broadcast(Uuid::new_v4(), 0, None);
        result.goal_id = Some(goal);
        let first = stamp(TelemetryEvent::AgencyDecision(offer), 100);
        let second = stamp(TelemetryEvent::AgencyDecision(result), 100);
        store.insert::<Count>(&[first.clone(), second.clone()], 0, 100)?;
        let mut filter =
            json!({"kind":"AgencyDecision","trigger_seq":42,"concern_id":id,"arena_key":"studio"});
        let page = get(&mut store, Operation::History, filter.clone(), 100)?;
        let events = page["events"].as_array().ok_or("missing events")?;
        assert_eq!(events.len(), 2);
        assert_eq!(events[1]["details"]["concern_revision"], 3);
        assert!(events[1]["wave_id"].is_null());
        filter["goal_id"] = json!(goal);
        let page = get(&mut store, Operation::History, filter.clone(), 100)?;
        assert_eq!(page["events"][0]["event_id"], json!(second.event_id));
        assert_eq!(page["events"].as_array().map(Vec::len), Some(1));
        for (field, bad) in [
            ("run_id", json!(first.run_id)),
            ("trigger_seq", json!(43)),
            ("concern_id", json!(goal)),
            ("arena_key", json!("elsewhere")),
        ] {
            let mut q = filter.clone();
            q[field] = bad;
            assert_eq!(
                get(&mut store, Operation::History, q, 100)?["events"],
                json!([])
            );
        }
        Ok(())
    }

    #[test]
    fn history_omits_text_pins_charges_and_guards_revisions() -> Test {
        use Operation::*;
        let mut store = Store::open::<Count>(Connection::open_in_memory()?, 0)?;
        let task_id = Uuid::new_v4();
        let wave_id = Uuid::new_v4();
        let speech = stamp(
            TelemetryEvent::SpeechSegmentDelivered {
                arena_key: "private".into(),
                task_id,
                arena_seq: 4,
                segment_index: 0,
                text: "do-not-retain".into(),
                confidentiality: ConfidentialityScope::PrincipalPrivate,
            },
            100,
        );
        let outcome = stamp(
            TelemetryEvent::OutcomeVerified {
                wave_id,
                task_id,
                arena_key: "private".into(),
                succeeded: true,
                interrupted: false,
                delivered_chars: 13,
                summary_preview: Some("do-not-retain".into()),
                confidentiality: ConfidentialityScope::PrincipalPrivate,
            },
            111,
        );
        store.insert::<Count>(&[speech.clone(), outcome, stamp(usage(), 120)], 7, 120)?;
        let query = json!({"task_id":task_id,"arena_key":"private","limit":1});
        let one = get(&mut store, History, query.clone(), 121)?;
        assert!(!one.to_string().contains("do-not-retain"));
        assert_eq!(one["events"][0]["wave_id"], json!(wave_id));
        assert_eq!(one["gaps"], json!(["subscriber_lag"]));
        assert_eq!(one["gap_details"][0]["last_observed_ms"], 120);
        let mut q = query;
        q["cursor"] = one["next_cursor"].clone();
        let two = get(&mut store, History, q, 121)?;
        assert_eq!(two["events"][0]["event_id"], json!(speech.event_id));
        assert_eq!(two["events"][0]["details"]["chars"], 13);
        assert!(!two.to_string().contains("do-not-retain"));
        assert!(two["next_cursor"].is_null());
        assert_eq!(
            store.handle::<Count>(History, json!({"limit":0}), 121),
            Err(422)
        );
        assert_eq!(
            store.handle::<Count>(History, json!({"cursor":"oops"}), 121),
            Err(422)
        );
        let sheet = json!({"revision":0,"rates":[]});
        assert_eq!(
            get(&mut store, SetRates, sheet.clone(), 125)?["revision"],
            1
        );
        assert_eq!(store.handle::<Count>(SetRates, sheet, 125), Err(409));
        store.insert::<Count>(&[stamp(usage(), 150)], 0, 150)?;
        let first = get(
            &mut store,
            Billing,
            json!({"limit":1,"provider_id":"example"}),
            155,
        )?;
        assert_eq!(first["summary"]["attempts"], 2);
        assert_eq!(first["attempts"][0]["price_revision"], 1);
        assert_eq!(first["attempts"][0]["usage_details"]["audio_seconds"], 1.25);
        store.insert::<Count>(&[stamp(usage(), 170)], 0, 170)?;
        let page = get(
            &mut store,
            Billing,
            json!({"cursor":first["next_cursor"],"limit":1,"provider_id":"example"}),
            180,
        )?;
        assert_eq!(page["summary"]["attempts"], 2);
        assert_eq!(page["attempts"][0]["price_revision"], 0);
        assert_eq!(
            get(&mut store, Billing, json!({"from_ms":130,"to_ms":162}), 180)?["summary"]
                ["attempts"],
            1
        );
        assert_eq!(
            store.handle::<Count>(
                SetRetention,
                json!({"retention_hours":721,"revision":0}),
                180
            ),
            Err(422)
        );
        get(
            &mut store,
            SetRetention,
            json!({"retention_hours":1,"revision":0}),
            180,
        )?;
        store.prune(3_600_155)?;
        assert_eq!(
            get(&mut store, Billing, json!({}), 3_600_155)?["summary"]["attempts"],
            1
        );
        get(
            &mut store,
            SetRetention,
            json!({"retention_hours":0,"revision":1}),
            3_600_155,
        )?;
        assert_eq!(
            get(&mut store, History, json!({}), 3_600_155)?["gaps"],
            json!(["disabled"])
        );
        assert_eq!(
            get(&mut store, Billing, json!({}), 3_600_155)?["summary"]["attempts"],
            0
        );
        Ok(())
    }
    #[tokio::test]
    async fn inaccessible_store_leaves_sse_operational_and_fails_queries_closed() -> Test {
        let dir = tempfile::tempdir()?;
        let clock = Arc::new(TokioWallClock::new());
        let telemetry = TelemetryBroadcast::on_clock(clock.clone());
        let mut live = telemetry.stamped();
        let (history, recorder) = History::channel(&dir.path().join("case"), &telemetry, clock);
        std::fs::create_dir(&recorder.path)?;
        let stop = CancellationToken::new();
        let worker = tokio::spawn(recorder.run::<Count>(stop.clone()));
        assert_eq!(
            history.request(Operation::History, json!({})).await,
            Err(503)
        );
        assert_eq!(
            history
                .request(
                    Operation::SetRetention,
                    json!({"revision":0,"retention_hours":0})
                )
                .await,
            Err(503)
        );
        assert!(!worker.is_finished());
        telemetry.publish(usage());
        assert!(matches!(
            live.recv().await?.event.as_ref(),
            TelemetryEvent::PluginUsage { .. }
        ));
        stop.cancel();
        worker.await??;
        Ok(())
    }

    #[tokio::test]
    async fn stamps_and_disable_survive_restart_and_drain() -> Test {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("case.offline-16");
        let mut id = None;
        for step in 0..3 {
            let clock = Arc::new(TokioWallClock::new());
            let telemetry = TelemetryBroadcast::on_clock(clock.clone());
            let mut live = telemetry.stamped();
            let (history, recorder) = History::channel(&db, &telemetry, clock);
            let stop = CancellationToken::new();
            let worker = tokio::spawn(recorder.run::<Count>(stop.clone()));
            let query = |op, body| history.request(op, body);
            if step == 0 {
                telemetry.publish(usage());
                id = Some(live.recv().await?.event_id);
            } else if step == 1 {
                let res = query(Operation::History, json!({}))
                    .await
                    .map_err(|_| "query")?;
                assert_eq!(res["events"][0]["event_id"], json!(id));
                query(
                    Operation::SetRetention,
                    json!({"revision":0,"retention_hours":0}),
                )
                .await
                .map_err(|_| "disable")?;
            } else {
                telemetry.publish(usage());
                let res = query(Operation::History, json!({}))
                    .await
                    .map_err(|_| "query")?;
                assert_eq!(res["events"], json!([]));
                assert_eq!(res["retention_hours"], 0);
            }
            stop.cancel();
            worker.await??;
        }
        Ok(())
    }
}
