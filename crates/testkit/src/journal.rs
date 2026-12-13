//! Bounded, persistent JSONL journal shared by the independent generators.
//!
//! The writer uses a bounded synchronous queue: saturation is an error, never a silent
//! event loss. A single writer thread appends complete lines, periodically flushes and
//! synchronizes the file, and reports its final synchronization result through
//! `finish`.
#![forbid(unsafe_code)]

use serde::Serialize;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

enum LogCommand<T> {
    Event(T),
    Finish,
}

pub struct JsonlWriter<T> {
    tx: mpsc::SyncSender<LogCommand<T>>,
    failure: Arc<Mutex<Option<String>>>,
    closed: Arc<Mutex<bool>>,
}

impl<T: Serialize + Clone + Send + 'static> Clone for JsonlWriter<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            failure: self.failure.clone(),
            closed: self.closed.clone(),
        }
    }
}

impl<T: Serialize + Clone + Send + 'static> JsonlWriter<T> {
    pub fn record(&self, event: &T) -> Result<(), String> {
        let closed = self.closed.lock().unwrap();
        if *closed {
            return Err("JSONL journal closed".into());
        }
        if let Some(error) = self.failure.lock().unwrap().as_ref() {
            return Err(error.clone());
        }
        self.tx
            .try_send(LogCommand::Event(event.clone()))
            .map_err(|error| {
                let message = format!("JSONL journal queue saturated or disconnected: {error}");
                *self.failure.lock().unwrap() = Some(message.clone());
                message
            })
    }
}

pub struct JsonlLog<T> {
    writer: Option<JsonlWriter<T>>,
    thread: Option<JoinHandle<Result<(), String>>>,
}

impl<T: Serialize + Clone + Send + 'static> JsonlLog<T> {
    pub fn create(path: impl AsRef<Path>, capacity: usize) -> Result<Self, String> {
        if capacity == 0 {
            return Err("zero JSONL evidence queue capacity".into());
        }
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .map_err(|e| e.to_string())?;
        let (tx, rx) = mpsc::sync_channel::<LogCommand<T>>(capacity);
        let failure = Arc::new(Mutex::new(None));
        let thread = thread::spawn(move || {
            let mut output = BufWriter::with_capacity(256 * 1024, file);
            let mut count = 0usize;
            let mut last = std::time::Instant::now();
            loop {
                match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(LogCommand::Event(event)) => {
                        serde_json::to_writer(&mut output, &event).map_err(|e| e.to_string())?;
                        output.write_all(b"\n").map_err(|e| e.to_string())?;
                        count += 1;
                    }
                    Ok(LogCommand::Finish) => break,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
                if count >= 4096 || last.elapsed() >= Duration::from_millis(100) {
                    output.flush().map_err(|e| e.to_string())?;
                    count = 0;
                    last = std::time::Instant::now();
                }
            }
            output.flush().map_err(|e| e.to_string())?;
            output.get_ref().sync_data().map_err(|e| e.to_string())
        });
        Ok(Self {
            writer: Some(JsonlWriter {
                tx,
                failure,
                closed: Arc::new(Mutex::new(false)),
            }),
            thread: Some(thread),
        })
    }

    pub fn writer(&self) -> JsonlWriter<T> {
        self.writer.as_ref().expect("finished JSONL log").clone()
    }

    pub fn finish(mut self) -> Result<(), String> {
        let writer = self.writer.take().unwrap();
        {
            let mut closed = writer.closed.lock().unwrap();
            *closed = true;
            let _ = writer.tx.send(LogCommand::Finish);
        }
        let failure = writer.failure.clone();
        let result = self
            .thread
            .take()
            .unwrap()
            .join()
            .map_err(|_| "JSONL writer panicked")?;
        if let Some(error) = failure.lock().unwrap().take() {
            return Err(error);
        }
        result
    }
}
