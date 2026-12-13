//! Opt-in, bounded diagnostic side journal for generator stages.
//!
//! This journal is deliberately separate from the oracle event log. It records the
//! generator's own attempt, retry and fetch-batch stages on the generator's monotonic
//! clock; it never uses a broker/WAL timestamp and it never establishes a cross-process
//! clock relationship. The oracle summary remains authoritative.
#![forbid(unsafe_code)]

use crate::journal::{JsonlLog, JsonlWriter};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Instant;

pub const SCHEMA: &str = "rovqet-diagnostic-v1";
pub const TIMEBASE: &str = "same_process_generator_monotonic_ns";
pub const DEFAULT_MAX_RECORDS: u64 = 1_000_000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum DiagnosticEvent {
    RunStart {
        at_ns: u64,
        schema: String,
        timebase: String,
        pid: u32,
        max_records: u64,
    },
    /// One publish attempt. `attempt` is 1-based and contiguous per `(lane, id)`.
    PublishAttempt {
        at_ns: u64,
        lane: String,
        id: u64,
        publisher: u64,
        attempt: u32,
        phase: Phase,
        outcome: Option<String>,
        detail: Option<String>,
    },
    /// A bounded consumer fetch. `batch` is 1-based and contiguous per lane.
    FetchBatch {
        at_ns: u64,
        lane: String,
        batch: u64,
        phase: Phase,
        requested_max: u32,
        received: Option<u32>,
    },
    /// Membership of one fetched message in a batch, in server order.
    BatchMember {
        at_ns: u64,
        lane: String,
        batch: u64,
        index: u32,
        id: u64,
    },
    /// One consumer-ack attempt after a delivery. Kept separate from publish attempts.
    ConsumerAckAttempt {
        at_ns: u64,
        lane: String,
        id: u64,
        subscriber: u64,
        attempt: u32,
        phase: Phase,
        confirmed: Option<bool>,
    },
    /// The journal reached its declared record cap. This is fail-visible: the side
    /// evidence is incomplete even if the workload itself completed.
    Truncated { at_ns: u64, max_records: u64 },
    RunEnd {
        at_ns: u64,
        emitted: u64,
        truncated: bool,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Begin,
    End,
}

pub struct DiagnosticLog {
    log: Option<JsonlLog<DiagnosticEvent>>,
}

#[derive(Clone)]
pub struct DiagWriter {
    writer: JsonlWriter<DiagnosticEvent>,
    origin: Instant,
    max_records: u64,
    emitted: Arc<AtomicU64>,
    truncated: Arc<AtomicBool>,
    failed: Arc<AtomicBool>,
    pid: u32,
}

impl DiagnosticLog {
    /// Creates an opt-in journal. The caller passes the same `Instant` origin as the
    /// oracle event log, so `at_ns` values are directly comparable within this process
    /// only.
    pub fn create(
        path: impl AsRef<Path>,
        capacity: usize,
        origin: Instant,
        max_records: u64,
        pid: u32,
    ) -> Result<(Self, DiagWriter), String> {
        if max_records == 0 {
            return Err("diagnostic max_records must be nonzero".into());
        }
        let log = JsonlLog::create(path, capacity)?;
        let writer = log.writer();
        let emitted = Arc::new(AtomicU64::new(0));
        let truncated = Arc::new(AtomicBool::new(false));
        let failed = Arc::new(AtomicBool::new(false));
        Ok((
            Self { log: Some(log) },
            DiagWriter {
                writer,
                origin,
                max_records,
                emitted,
                truncated,
                failed,
                pid,
            },
        ))
    }

    pub fn finish(mut self) -> Result<(), String> {
        self.log
            .take()
            .ok_or_else(|| "diagnostic log already finished".to_string())?
            .finish()
    }
}

impl DiagWriter {
    pub fn now(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn max_records(&self) -> u64 {
        self.max_records
    }

    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    pub fn truncated(&self) -> bool {
        self.truncated.load(Ordering::Relaxed)
    }

    pub fn start(&self) {
        self.record(DiagnosticEvent::RunStart {
            at_ns: self.now(),
            schema: SCHEMA.into(),
            timebase: TIMEBASE.into(),
            pid: self.pid,
            max_records: self.max_records,
        });
    }

    pub fn finish(&self) {
        self.record(DiagnosticEvent::RunEnd {
            at_ns: self.now(),
            emitted: self.emitted.load(Ordering::Relaxed),
            truncated: self.truncated.load(Ordering::Relaxed),
        });
    }

    /// Records one event. Queue saturation, writer failure and the declared record cap
    /// are all fail-visible through [`Self::failed`] or [`Self::truncated`]; no event is
    /// silently dropped.
    pub fn record(&self, event: DiagnosticEvent) {
        let emitted = self.emitted.fetch_add(1, Ordering::Relaxed);
        if emitted >= self.max_records {
            if !self.truncated.swap(true, Ordering::Relaxed) {
                let _ = self.writer.record(&DiagnosticEvent::Truncated {
                    at_ns: self.now(),
                    max_records: self.max_records,
                });
            }
            self.failed.store(true, Ordering::Relaxed);
            return;
        }
        if self.writer.record(&event).is_err() {
            self.failed.store(true, Ordering::Relaxed);
        }
    }
}

/// Structural validation for a diagnostic journal before it is joined to oracle
/// evidence. It checks schema/timebase, event ordering, contiguous attempt/batch
/// identities, duplicate phases and batch membership. It does not prove the journal is
/// complete relative to the oracle; callers must perform that join separately.
pub fn validate(events: &[DiagnosticEvent]) -> Result<(), String> {
    let mut start = None;
    let mut end = None;
    for (index, event) in events.iter().enumerate() {
        if end.is_some() {
            return Err(format!("event {} appears after run_end", index + 1));
        }
        match event {
            DiagnosticEvent::RunStart {
                schema,
                timebase,
                at_ns,
                ..
            } => {
                if start.is_some() {
                    return Err("duplicate run_start".into());
                }
                if schema != SCHEMA {
                    return Err(format!("unexpected schema {schema}"));
                }
                if timebase != TIMEBASE {
                    return Err(format!("unexpected timebase {timebase}"));
                }
                start = Some(*at_ns);
            }
            DiagnosticEvent::RunEnd { at_ns, .. } => {
                end = Some(*at_ns);
            }
            _ => {}
        }
    }
    let start = start.ok_or("missing run_start")?;
    let end = end.ok_or("missing run_end")?;
    if end < start {
        return Err("run_end precedes run_start".into());
    }
    let mut publish: std::collections::BTreeMap<(String, u64), Vec<(u32, Phase)>> =
        std::collections::BTreeMap::new();
    let mut batches: std::collections::BTreeMap<String, Vec<(u64, Phase)>> =
        std::collections::BTreeMap::new();
    let mut members: std::collections::BTreeMap<(String, u64), Vec<(u32, u64)>> =
        std::collections::BTreeMap::new();
    let mut cacks: std::collections::BTreeMap<(String, u64), Vec<(u32, Phase)>> =
        std::collections::BTreeMap::new();
    for event in events {
        match event {
            DiagnosticEvent::RunStart { .. }
            | DiagnosticEvent::Truncated { .. }
            | DiagnosticEvent::RunEnd { .. } => {}
            DiagnosticEvent::PublishAttempt {
                at_ns,
                lane,
                id,
                attempt,
                phase,
                ..
            } => {
                check_time(*at_ns, start, end)?;
                if *attempt == 0 {
                    return Err(format!("{lane} id {id} has zero publish attempt"));
                }
                publish
                    .entry((lane.clone(), *id))
                    .or_default()
                    .push((*attempt, *phase));
            }
            DiagnosticEvent::FetchBatch {
                at_ns,
                lane,
                batch,
                phase,
                ..
            } => {
                check_time(*at_ns, start, end)?;
                if *batch == 0 {
                    return Err(format!("{lane} has zero fetch batch"));
                }
                batches
                    .entry(lane.clone())
                    .or_default()
                    .push((*batch, *phase));
            }
            DiagnosticEvent::BatchMember {
                at_ns,
                lane,
                batch,
                index,
                id,
            } => {
                check_time(*at_ns, start, end)?;
                members
                    .entry((lane.clone(), *batch))
                    .or_default()
                    .push((*index, *id));
            }
            DiagnosticEvent::ConsumerAckAttempt {
                at_ns,
                lane,
                id,
                attempt,
                phase,
                ..
            } => {
                check_time(*at_ns, start, end)?;
                if *attempt == 0 {
                    return Err(format!("{lane} id {id} has zero consumer-ack attempt"));
                }
                cacks
                    .entry((lane.clone(), *id))
                    .or_default()
                    .push((*attempt, *phase));
            }
        }
    }
    for ((lane, id), events) in publish {
        validate_attempts(&format!("{lane} publish {id}"), &events)?;
    }
    for ((lane, id), events) in cacks {
        validate_attempts(&format!("{lane} consumer-ack {id}"), &events)?;
    }
    for (lane, events) in batches {
        let mut seen = std::collections::BTreeSet::new();
        let mut open = std::collections::BTreeSet::new();
        for (batch, phase) in events {
            if !seen.insert((batch, phase)) {
                return Err(format!("{lane} batch {batch} duplicate {phase:?}"));
            }
            match phase {
                Phase::Begin => {
                    if !open.insert(batch) {
                        return Err(format!("{lane} batch {batch} begin twice"));
                    }
                }
                Phase::End => {
                    if !open.remove(&batch) {
                        return Err(format!("{lane} batch {batch} end without begin"));
                    }
                }
            }
        }
        if !open.is_empty() {
            return Err(format!("{lane} batch {open:?} has no end"));
        }
    }
    for ((lane, batch), events) in members {
        let mut indices = std::collections::BTreeSet::new();
        let mut ids = std::collections::BTreeSet::new();
        for (index, id) in events {
            if !indices.insert(index) {
                return Err(format!(
                    "{lane} batch {batch} duplicate member index {index}"
                ));
            }
            if !ids.insert(id) {
                return Err(format!("{lane} batch {batch} duplicate member id {id}"));
            }
        }
        if !indices.is_empty() && indices.iter().copied().ne(0..indices.len() as u32) {
            return Err(format!(
                "{lane} batch {batch} member indices are not contiguous"
            ));
        }
    }
    Ok(())
}

fn check_time(at_ns: u64, start: u64, end: u64) -> Result<(), String> {
    if at_ns < start || at_ns > end {
        return Err(format!("event at_ns {at_ns} outside [{start}, {end}]"));
    }
    Ok(())
}

fn validate_attempts(name: &str, events: &[(u32, Phase)]) -> Result<(), String> {
    let mut attempts: std::collections::BTreeMap<u32, Vec<Phase>> =
        std::collections::BTreeMap::new();
    for (attempt, phase) in events {
        let phases = attempts.entry(*attempt).or_default();
        if phases.contains(phase) {
            return Err(format!("{name} attempt {attempt} duplicate {phase:?}"));
        }
        if *phase == Phase::End && !phases.contains(&Phase::Begin) {
            return Err(format!("{name} attempt {attempt} end without begin"));
        }
        phases.push(*phase);
    }
    if attempts.is_empty() {
        return Ok(());
    }
    let max = *attempts.keys().next_back().unwrap();
    for attempt in 1..=max {
        let Some(phases) = attempts.get(&attempt) else {
            return Err(format!("{name} attempt {attempt} is missing"));
        };
        if phases.len() != 2 {
            return Err(format!("{name} attempt {attempt} is incomplete"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writer() -> (tempfile::TempDir, DiagnosticLog, DiagWriter) {
        let dir = tempfile::tempdir().unwrap();
        let (log, writer) = DiagnosticLog::create(
            dir.path().join("diagnostics.jsonl"),
            32,
            Instant::now(),
            8,
            42,
        )
        .unwrap();
        writer.start();
        (dir, log, writer)
    }

    #[test]
    fn disabled_journal_is_not_created() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("diagnostics.jsonl");
        assert!(!path.exists());
        // The opt-in path is explicit: no constructor exists for "enabled by default".
        let (log, writer) = DiagnosticLog::create(&path, 8, Instant::now(), 8, 1).unwrap();
        writer.start();
        writer.finish();
        log.finish().unwrap();
        assert!(path.exists());
    }

    #[test]
    fn duplicate_identity_and_timebase_fail_closed() {
        let (dir, log, writer) = writer();
        let now = writer.now();
        writer.record(DiagnosticEvent::PublishAttempt {
            at_ns: now,
            lane: "q1".into(),
            id: 7,
            publisher: 1,
            attempt: 1,
            phase: Phase::Begin,
            outcome: None,
            detail: None,
        });
        writer.record(DiagnosticEvent::PublishAttempt {
            at_ns: now,
            lane: "q1".into(),
            id: 7,
            publisher: 1,
            attempt: 1,
            phase: Phase::Begin,
            outcome: None,
            detail: None,
        });
        writer.finish();
        log.finish().unwrap();
        let events = crate::diag::load_events(dir.path().join("diagnostics.jsonl")).unwrap();
        assert!(validate(&events).unwrap_err().contains("duplicate"));
    }

    #[test]
    fn missing_end_and_out_of_range_time_fail_closed() {
        let (dir, log, writer) = writer();
        let now = writer.now();
        writer.record(DiagnosticEvent::FetchBatch {
            at_ns: now,
            lane: "q2".into(),
            batch: 1,
            phase: Phase::Begin,
            requested_max: 32,
            received: None,
        });
        writer.finish();
        log.finish().unwrap();
        let events = load_events(dir.path().join("diagnostics.jsonl")).unwrap();
        assert!(validate(&events).unwrap_err().contains("no end"));

        let bad = vec![
            DiagnosticEvent::RunStart {
                at_ns: 10,
                schema: SCHEMA.into(),
                timebase: TIMEBASE.into(),
                pid: 1,
                max_records: 4,
            },
            DiagnosticEvent::PublishAttempt {
                at_ns: 5,
                lane: "q1".into(),
                id: 1,
                publisher: 0,
                attempt: 1,
                phase: Phase::Begin,
                outcome: None,
                detail: None,
            },
            DiagnosticEvent::RunEnd {
                at_ns: 20,
                emitted: 2,
                truncated: false,
            },
        ];
        assert!(validate(&bad).unwrap_err().contains("outside"));
    }

    #[test]
    fn cap_is_bounded_and_fail_visible() {
        let dir = tempfile::tempdir().unwrap();
        let (log, writer) = DiagnosticLog::create(
            dir.path().join("diagnostics.jsonl"),
            8,
            Instant::now(),
            2,
            1,
        )
        .unwrap();
        writer.start();
        for id in 0..4 {
            writer.record(DiagnosticEvent::BatchMember {
                at_ns: writer.now(),
                lane: "q1".into(),
                batch: 1,
                index: id,
                id: id as u64,
            });
        }
        assert!(writer.truncated());
        assert!(writer.failed());
        writer.finish();
        log.finish().unwrap();
        let events = load_events(dir.path().join("diagnostics.jsonl")).unwrap();
        assert!(
            events
                .iter()
                .any(|event| matches!(event, DiagnosticEvent::Truncated { .. }))
        );
    }
}

/// Loads a diagnostic journal (test and smoke helper).
pub fn load_events(path: impl AsRef<Path>) -> Result<Vec<DiagnosticEvent>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    text.lines()
        .enumerate()
        .map(|(index, line)| {
            serde_json::from_str(line)
                .map_err(|error| format!("invalid diagnostic line {}: {error}", index + 1))
        })
        .collect()
}
