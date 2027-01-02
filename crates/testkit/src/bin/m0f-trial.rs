//! Isolated M0.1f M0-C trial driver. Testkit-only; does not open broker listeners.
#![forbid(unsafe_code)]

use rovqet_testkit::m0f::{grouping, parse_flags, placement, scheduler};
use std::path::PathBuf;

fn usage() -> String {
    "usage: m0f-trial <calibrate|scheduler|placement|q1|q1-recover|q2> [flags]".into()
}

fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        return Err(usage());
    }
    let command = args[0].as_str();
    let rest = &args[1..];
    match command {
        "calibrate" => {
            let flags = parse_flags(rest)?;
            let spin = flags
                .get("--spin-iters")
                .ok_or_else(|| "missing --spin-iters".to_string())?
                .parse::<u64>()
                .map_err(|e| format!("spin: {e}"))?;
            let duration_ms = flags
                .get("--duration-ms")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(250);
            let out = PathBuf::from(
                flags
                    .get("--out")
                    .ok_or_else(|| "missing --out".to_string())?,
            );
            scheduler::run_calibrate(&out, spin, duration_ms)
        }
        "scheduler" => scheduler::dispatch(rest),
        "placement" => placement::dispatch(rest),
        "q1" | "q1-recover" | "q2" => {
            let mut forwarded = rest.to_vec();
            forwarded.push("--layer".into());
            forwarded.push(command.into());
            grouping::dispatch(&forwarded)
        }
        other => Err(format!("unknown command {other}\n{}", usage())),
    }
}

fn main() {
    if let Err(error) = run() {
        eprintln!("m0f-trial error: {error}");
        std::process::exit(2);
    }
}
