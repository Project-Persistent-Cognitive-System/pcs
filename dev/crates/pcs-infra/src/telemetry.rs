//! Asynchronous JSONL drain for the lossy telemetry plane.

use std::{
    future::poll_fn,
    io,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
};

use pcs_core::{
    bus::{TelemetryBroadcast, TelemetryEvent},
    error::PcsError,
};
use serde::Serialize;
use tokio::{
    fs::{File, OpenOptions},
    io::AsyncWrite,
    sync::broadcast::{error::RecvError, Receiver},
};
use tokio_util::sync::CancellationToken;

pub const MAX_TELEMETRY_FILE_BYTES: u64 = 16 * 1024 * 1024;

pub struct JsonlTelemetrySink {
    destination: PathBuf,
    events: Receiver<Arc<TelemetryEvent>>,
    max_bytes: u64,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Record<'a> {
    Event { event: &'a TelemetryEvent },
    Lagged { skipped: u64 },
}

impl JsonlTelemetrySink {
    pub fn new(source: &TelemetryBroadcast, destination: impl Into<PathBuf>) -> Self {
        Self::with_max_bytes(source, destination, MAX_TELEMETRY_FILE_BYTES)
    }

    pub fn with_max_bytes(
        source: &TelemetryBroadcast,
        destination: impl Into<PathBuf>,
        max_bytes: u64,
    ) -> Self {
        Self {
            destination: destination.into(),
            events: source.subscribe(),
            max_bytes,
        }
    }

    pub async fn run(mut self, shutdown: CancellationToken) -> Result<(), PcsError> {
        if let Some(parent) = self
            .destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
        {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|error| self.storage_error(error))?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.destination)
            .await
            .map_err(|error| self.storage_error(error))?;
        let mut current_bytes = file
            .metadata()
            .await
            .map_err(|error| self.storage_error(error))?
            .len();
        loop {
            let event = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                event = self.events.recv() => event,
            };
            let record = match &event {
                Ok(event) => Record::Event { event },
                Err(RecvError::Lagged(skipped)) => Record::Lagged { skipped: *skipped },
                Err(RecvError::Closed) => break,
            };
            let mut line =
                serde_json::to_vec(&record).map_err(|error| self.storage_error(error))?;
            line.push(b'\n');
            let line_bytes = line.len() as u64;
            if current_bytes > 0 && current_bytes.saturating_add(line_bytes) > self.max_bytes {
                file = rotate(file, &self.destination)
                    .await
                    .map_err(|error| self.storage_error(error))?;
                current_bytes = 0;
            }
            write_line(&mut file, &line)
                .await
                .map_err(|error| self.storage_error(error))?;
            current_bytes = current_bytes.saturating_add(line_bytes);
        }
        poll_fn(|cx| Pin::new(&mut file).poll_flush(cx))
            .await
            .map_err(|error| self.storage_error(error))
    }

    fn storage_error(&self, error: impl std::fmt::Display) -> PcsError {
        PcsError::Storage(format!("telemetry {}: {error}", self.destination.display()))
    }
}

async fn rotate(mut file: File, destination: &Path) -> io::Result<File> {
    poll_fn(|cx| Pin::new(&mut file).poll_flush(cx)).await?;
    // Windows requires the active handle to be closed before rename.
    drop(file);
    let mut backup = destination.as_os_str().to_os_string();
    backup.push(".1");
    let backup = PathBuf::from(backup);
    match tokio::fs::remove_file(&backup).await {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    tokio::fs::rename(destination, backup).await?;
    OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(destination)
        .await
}

async fn write_line(file: &mut File, mut bytes: &[u8]) -> io::Result<()> {
    while !bytes.is_empty() {
        let written = poll_fn(|cx| Pin::new(&mut *file).poll_write(cx, bytes)).await?;
        if written == 0 {
            return Err(io::Error::from(io::ErrorKind::WriteZero));
        }
        bytes = &bytes[written..];
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn telemetry_sink_rotates_file_cleanly_on_windows_when_exceeding_max_bytes(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let destination = directory.path().join("telemetry.jsonl");
        let backup = directory.path().join("telemetry.jsonl.1");
        let prior = "{\"type\":\"lagged\",\"skipped\":1}\n".repeat(31);
        assert!(prior.len() < 1024);
        tokio::fs::write(&destination, &prior).await?;
        tokio::fs::write(&backup, "previous backup\n").await?;

        let source = TelemetryBroadcast::new();
        let sink = JsonlTelemetrySink::with_max_bytes(&source, &destination, 1024);
        for queued in 0..4 {
            source.publish(TelemetryEvent::SubscriberHighWater {
                subscriber: "rotate",
                queued,
            });
        }
        drop(source);
        sink.run(CancellationToken::new()).await?;

        let previous = tokio::fs::read_to_string(backup).await?;
        let active = tokio::fs::read_to_string(destination).await?;
        assert!(previous.starts_with(&prior));
        assert!(previous.len() <= 1024 && active.len() <= 1024);
        let written = previous[prior.len()..]
            .lines()
            .chain(active.lines())
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<Result<Vec<_>, _>>()?;
        let queued: Vec<_> = written
            .iter()
            .map(|record| record["event"]["SubscriberHighWater"]["queued"].as_u64())
            .collect();
        assert_eq!(queued, [Some(0), Some(1), Some(2), Some(3)]);
        Ok(())
    }

    #[tokio::test]
    async fn lagged_frames_produce_one_record_then_drain_retained_events(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let destination = directory.path().join("telemetry.jsonl");
        let source = TelemetryBroadcast::new();
        let sink = JsonlTelemetrySink::new(&source, &destination);
        let capacity = pcs_core::bus::TELEMETRY_CAPACITY;
        for queued in 0..(capacity + 44) {
            source.publish(TelemetryEvent::SubscriberHighWater {
                subscriber: "slow",
                queued,
            });
        }
        drop(source);
        sink.run(CancellationToken::new()).await?;
        let data = tokio::fs::read_to_string(destination).await?;
        let records = data
            .lines()
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(records.len(), capacity + 1);
        assert_eq!(
            records[0],
            serde_json::json!({"type":"lagged","skipped":44})
        );
        assert!(records[1..].iter().all(|record| record["type"] == "event"));
        Ok(())
    }
}
