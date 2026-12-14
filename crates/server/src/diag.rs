//! Opt-in, bounded same-process stage journal for diagnostic smoke runs.
//!
//! This module never changes a frame, an ACK, a fence, an ownership token or storage.
//! It records stages with `Instant` spans in the process that owns the stage; those
//! spans are not comparable with another process's clock (for example the generator).
//! The WAL `server_timestamp` is a logical dedup time and is never used here.
#![forbid(unsafe_code)]

use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub const SCHEMA: &str = "rovqet-stage-diagnostic-v1";
pub const TIMEBASE: &str = "same_process_server_monotonic_ns";
const DEFAULT_MAX_RECORDS: u64 = 250_000;

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StageEvent {
    RunStart {
        at_ns: u64,
        schema: String,
        timebase: String,
        pid: u32,
        role: String,
        max_records: u64,
    },
    Q1RouteReceive {
        at_ns: u64,
        request_id: u64,
        tenant_id: u64,
        topic_id: u64,
        partition_id: u32,
        incarnation: String,
        ownership_epoch: u64,
        producer_id: String,
        producer_epoch: u64,
        sequence: u64,
        message_id: String,
    },
    Q1PartitionSubmit {
        at_ns: u64,
        request_id: u64,
        message_id: String,
        producer_id: String,
        sequence: u64,
    },
    Q1PartitionOutcome {
        at_ns: u64,
        request_id: u64,
        message_id: String,
        producer_id: String,
        sequence: u64,
        outcome: String,
        offset: Option<u64>,
        incarnation: Option<String>,
    },
    Q1DurableStage {
        at_ns: u64,
        stage: String,
        producer_id: String,
        producer_epoch: u64,
        sequence: u64,
        message_id: String,
    },
    Q2RouteReceive {
        at_ns: u64,
        request_id: u64,
        tenant_id: u64,
        topic_id: u64,
        partition_id: u32,
        incarnation: String,
        ownership_epoch: u64,
        producer_id: String,
        producer_epoch: u64,
        sequence: u64,
        message_id: String,
    },
    Q2ProposeBegin {
        at_ns: u64,
        request_id: u64,
        message_id: String,
    },
    Q2ProposeEnd {
        at_ns: u64,
        request_id: u64,
        message_id: String,
        outcome: String,
        offset: Option<u64>,
    },
    Q2StorageStage {
        at_ns: u64,
        stage: String,
        index: u64,
        /// Exact userspace value of the stage: encoded bytes, preimage bytes or an
        /// apply-batch entry/class count. Absent when the stage carries no value.
        #[serde(skip_serializing_if = "Option::is_none")]
        value: Option<u64>,
    },
    Q2SerializeBegin {
        at_ns: u64,
        request_id: u64,
        message_id: String,
    },
    Q2SerializeEnd {
        at_ns: u64,
        request_id: u64,
        message_id: String,
    },
    Q2ViewCloneBegin {
        at_ns: u64,
        request_id: u64,
        group_id: u64,
        generation: u64,
    },
    Q2ViewCloneEnd {
        at_ns: u64,
        request_id: u64,
        group_id: u64,
        generation: u64,
    },
    Q2FetchBegin {
        at_ns: u64,
        request_id: u64,
        group_id: u64,
        generation: u64,
    },
    Q2FetchEnd {
        at_ns: u64,
        request_id: u64,
        group_id: u64,
        generation: u64,
        frames: u64,
        bytes: u64,
    },
    Q2AckBegin {
        at_ns: u64,
        request_id: u64,
        group_id: u64,
        generation: u64,
        offset: u64,
        message_id: String,
    },
    Q2AckEnd {
        at_ns: u64,
        request_id: u64,
        group_id: u64,
        generation: u64,
        offset: u64,
        message_id: String,
    },
    Truncated {
        at_ns: u64,
        max_records: u64,
    },
    RunEnd {
        at_ns: u64,
        emitted: u64,
        truncated: bool,
        failed: bool,
    },
}

struct Sink {
    tx: mpsc::SyncSender<StageEvent>,
    thread: Mutex<Option<JoinHandle<Result<(), String>>>>,
    failure: Arc<Mutex<Option<String>>>,
}

pub struct Diag {
    sink: Option<Sink>,
    origin: Instant,
    role: String,
    path: Option<PathBuf>,
    max_records: u64,
    emitted: AtomicU64,
    truncated: AtomicBool,
    failed: AtomicBool,
}

impl Diag {
    /// Disabled by default. A caller must pass a prefix to create a journal.
    pub fn open(prefix: Option<&Path>, role: &str) -> std::io::Result<Option<Arc<Self>>> {
        let Some(prefix) = prefix else {
            return Ok(None);
        };
        if role.is_empty() || role.contains('/') {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "diagnostic role must be a nonempty filename component",
            ));
        }
        if let Some(parent) = prefix.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(format!(
            "{}.{}.{}.{}.jsonl",
            prefix.display(),
            role,
            std::process::id(),
            sequence
        ));
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        eprintln!(
            "DIAG_JOURNAL role={role} path={} timebase={TIMEBASE}",
            path.display()
        );
        let (tx, rx) = mpsc::sync_channel::<StageEvent>(4096);
        let failure = Arc::new(Mutex::new(None));
        let thread_failure = failure.clone();
        let thread = thread::spawn(move || write_loop(file, rx, thread_failure));
        let diag = Arc::new(Self {
            sink: Some(Sink {
                tx,
                thread: Mutex::new(Some(thread)),
                failure,
            }),
            origin: Instant::now(),
            role: role.into(),
            path: Some(path.clone()),
            max_records: DEFAULT_MAX_RECORDS,
            emitted: AtomicU64::new(0),
            truncated: AtomicBool::new(false),
            failed: AtomicBool::new(false),
        });
        diag.record(StageEvent::RunStart {
            at_ns: diag.now(),
            schema: SCHEMA.into(),
            timebase: TIMEBASE.into(),
            pid: std::process::id(),
            role: role.into(),
            max_records: DEFAULT_MAX_RECORDS,
        });
        Ok(Some(diag))
    }

    pub fn now(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    pub fn role(&self) -> &str {
        &self.role
    }

    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    pub fn truncated(&self) -> bool {
        self.truncated.load(Ordering::Relaxed)
    }

    pub fn record(&self, event: StageEvent) {
        let emitted = self.emitted.fetch_add(1, Ordering::Relaxed);
        let Some(sink) = &self.sink else {
            return;
        };
        if emitted >= self.max_records {
            if !self.truncated.swap(true, Ordering::Relaxed) {
                let _ = sink.tx.try_send(StageEvent::Truncated {
                    at_ns: self.now(),
                    max_records: self.max_records,
                });
            }
            self.failed.store(true, Ordering::Relaxed);
            return;
        }
        if sink.tx.try_send(event).is_err() {
            self.failed.store(true, Ordering::Relaxed);
        }
    }

    pub fn finish(&self) {
        let some = self.sink.as_ref();
        let Some(sink) = some else {
            return;
        };
        // The blocking send guarantees the writer receives its final marker even when
        // the bounded queue is full at shutdown; the writer then drains and syncs.
        let _ = sink.tx.send(StageEvent::RunEnd {
            at_ns: self.now(),
            emitted: self.emitted.load(Ordering::Relaxed),
            truncated: self.truncated.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
        });
        let mut thread = sink.thread.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(handle) = thread.take() {
            let result = handle.join();
            let failure = sink
                .failure
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            if result.is_err() || failure.is_some() {
                self.failed.store(true, Ordering::Relaxed);
            }
        }
    }
}

impl Drop for Diag {
    fn drop(&mut self) {
        // `finish` is the explicit path. A dropped route still drains what it can.
        let Some(sink) = &self.sink else {
            return;
        };
        let _ = sink.tx.send(StageEvent::RunEnd {
            at_ns: self.now(),
            emitted: self.emitted.load(Ordering::Relaxed),
            truncated: self.truncated.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
        });
        let mut thread = sink.thread.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(handle) = thread.take() {
            let _ = handle.join();
        }
    }
}

fn write_loop(
    file: File,
    rx: mpsc::Receiver<StageEvent>,
    failure: Arc<Mutex<Option<String>>>,
) -> Result<(), String> {
    let mut output = BufWriter::with_capacity(128 * 1024, file);
    let mut count = 0usize;
    let mut last = Instant::now();
    let result = (|| -> Result<(), String> {
        loop {
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(event) => {
                    serde_json::to_writer(&mut output, &event).map_err(|e| e.to_string())?;
                    output.write_all(b"\n").map_err(|e| e.to_string())?;
                    count += 1;
                    if matches!(event, StageEvent::RunEnd { .. }) {
                        break;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            if count >= 4096 || last.elapsed() >= Duration::from_millis(100) {
                output.flush().map_err(|e| e.to_string())?;
                count = 0;
                last = Instant::now();
            }
        }
        output.flush().map_err(|e| e.to_string())?;
        output.get_ref().sync_data().map_err(|e| e.to_string())
    })();
    if let Err(error) = &result {
        if let Ok(mut slot) = failure.lock() {
            *slot = Some(error.clone());
        }
    }
    result
}

/// Test/smoke helper: read the event objects as JSON values.
pub fn load(path: &Path) -> Result<Vec<serde_json::Value>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    text.lines()
        .enumerate()
        .map(|(index, line)| {
            serde_json::from_str(line)
                .map_err(|error| format!("invalid diagnostic line {}: {error}", index + 1))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_writes_no_journal() {
        let dir = tempfile::tempdir().unwrap();
        assert!(Diag::open(None, "q1").unwrap().is_none());
        assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
    }

    #[test]
    fn enabled_journal_is_bounded_and_identity_scoped() {
        let dir = tempfile::tempdir().unwrap();
        let diag = Diag::open(Some(&dir.path().join("stage")), "q1")
            .unwrap()
            .unwrap();
        diag.record(StageEvent::Q1RouteReceive {
            at_ns: diag.now(),
            request_id: 7,
            tenant_id: 1,
            topic_id: 3,
            partition_id: 0,
            incarnation: "42".into(),
            ownership_epoch: 7,
            producer_id: "100000".into(),
            producer_epoch: 0,
            sequence: 0,
            message_id: "1000000".into(),
        });
        diag.finish();
        let path = diag.path().unwrap();
        let events = load(path).unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0]["schema"], SCHEMA);
        assert_eq!(events[1]["event"], "q1_route_receive");
        assert_eq!(events[1]["message_id"], "1000000");
        assert_eq!(events[2]["event"], "run_end");
    }
}
