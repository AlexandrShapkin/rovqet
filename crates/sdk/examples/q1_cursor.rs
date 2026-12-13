//! Read-only Q1 durable group cursor observation for external benchmark evidence.
//!
//! Usage:
//!   q1_cursor topic tenant topic_id partition incarnation group generation
//!
//! The call continues an existing generation and never claims a new one. A clean
//! consumer run has no unacknowledged records, so the returned `next` is the durable
//! cursor. If a lease is outstanding the broker may return a delivery; the cursor is
//! still the continuation position and the caller must not treat the delivery as an
//! acknowledgment.
use rovqet_sdk::{Client, ClientConfig, GroupOptions, PartitionRef};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() != 7 {
        return Err(
            "usage: q1_cursor topic tenant topic_id partition incarnation group generation".into(),
        );
    }
    let mut config = ClientConfig {
        request_timeout: Duration::from_secs(20),
        ..ClientConfig::default()
    };
    if let Ok(endpoint) = std::env::var("ROVQET_ADDR") {
        config.endpoint = endpoint.parse()?;
    }
    let partition = PartitionRef {
        tenant_id: args[1].parse()?,
        topic_id: args[2].parse()?,
        partition_id: args[3].parse()?,
    };
    let incarnation: u128 = args[4].parse()?;
    let group_id: u64 = args[5].parse()?;
    let generation: u64 = args[6].parse()?;
    let mut client = Client::connect(config).await?;
    let batch = client
        .fetch_q1_group(
            &args[0],
            GroupOptions {
                partition,
                incarnation,
                group_id,
                generation: (generation != 0).then_some(generation),
                max_messages: 1,
                max_bytes: 128,
                wait: Duration::ZERO,
            },
        )
        .await?;
    println!(
        "{{\"generation\":{},\"next\":{},\"messages\":{}}}",
        batch.generation,
        batch.next.sequence,
        batch.messages.len(),
    );
    let _ = client.close().await;
    Ok(())
}
