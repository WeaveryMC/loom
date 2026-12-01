use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::PathBuf,
    time::{Duration, Instant, SystemTime},
};

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use iroh::{EndpointAddr, EndpointId, RelayUrl, TransportAddr};
use loom_iroh::{
    ALPN, accept_connections, build_endpoint, identity::load_or_create, ping_once, stats::Summary,
    wait_online,
};
use serde::Serialize;

#[derive(Debug, Parser)]
#[command(name = "loom-iroh", about = "Loom iroh connectivity proof of concept")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Id {
        #[arg(long)]
        identity: PathBuf,
    },
    Listen {
        #[arg(long)]
        identity: PathBuf,
        #[arg(long)]
        relay_url: Option<RelayUrl>,
        #[arg(long, requires = "relay_url")]
        relay_token: Option<String>,
    },
    Ping {
        #[arg(long)]
        identity: PathBuf,
        #[arg(long)]
        endpoint_id: EndpointId,
        #[arg(long)]
        relay_url: RelayUrl,
        #[arg(long)]
        relay_token: Option<String>,
        #[arg(long, num_args = 0.., value_delimiter = ' ')]
        addrs: Vec<SocketAddr>,
        #[arg(long, default_value_t = 5)]
        count: u32,
        #[arg(long, default_value_t = 200)]
        interval_ms: u64,
        #[arg(long, default_value_t = 5000)]
        timeout_ms: u64,
        #[arg(long)]
        error_details: bool,
    },
}

#[derive(Debug, Serialize)]
struct Attempt {
    index: u32,
    success: bool,
    rtt_ms: Option<f64>,
    selected_path_rtt_ms: Option<f64>,
    connection_paths: Vec<String>,
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct Report {
    started_at: String,
    node_id: String,
    summary: Summary,
    attempts: Vec<Attempt>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();
    match cli.command {
        Command::Id { identity } => {
            let key = load_or_create(&identity)?;
            println!(
                "{}",
                serde_json::json!({"node_id": key.public().to_string()})
            );
        }
        Command::Listen {
            identity,
            relay_url,
            relay_token,
        } => {
            let has_relay = relay_url.is_some();
            let endpoint =
                build_endpoint(load_or_create(&identity)?, relay_url, relay_token).await?;
            if has_relay {
                wait_online(&endpoint, 15000).await?;
            }
            let address = endpoint.addr();
            println!(
                "{}",
                serde_json::json!({
                    "node_id": endpoint.id().to_string(),
                    "node_addr": {
                        "id": address.id.to_string(),
                        "relay_urls": address.relay_urls().map(|url| url.to_string()).collect::<Vec<_>>(),
                        "ip_addresses": address.ip_addrs().map(|addr| addr.to_string()).collect::<Vec<_>>(),
                    }
                })
            );
            accept_connections(endpoint).await?;
        }
        Command::Ping {
            identity,
            endpoint_id,
            relay_url,
            relay_token,
            addrs,
            count,
            interval_ms,
            timeout_ms,
            error_details,
        } => {
            if count == 0 || count > 1000 {
                bail!("count must be between 1 and 1000");
            }
            if timeout_ms == 0 || timeout_ms > 300000 {
                bail!("timeout-ms must be between 1 and 300000");
            }
            let endpoint = build_endpoint(
                load_or_create(&identity)?,
                Some(relay_url.clone()),
                relay_token,
            )
            .await?;
            wait_online(&endpoint, timeout_ms).await?;
            let target = EndpointAddr::from_parts(
                endpoint_id,
                addrs
                    .into_iter()
                    .map(TransportAddr::Ip)
                    .chain(std::iter::once(TransportAddr::Relay(relay_url))),
            );
            let connection = tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                endpoint.connect(target, ALPN),
            )
            .await??;
            let mut attempts = Vec::with_capacity(count as usize);
            let mut rtts = Vec::new();
            for index in 1..=count {
                let attempt_start = Instant::now();
                let mut attempt = Attempt {
                    index,
                    success: false,
                    rtt_ms: None,
                    selected_path_rtt_ms: None,
                    connection_paths: Vec::new(),
                    error: None,
                };
                match ping_once(&connection, timeout_ms).await {
                    Ok(()) => {
                        attempt.success = true;
                        let elapsed = attempt_start.elapsed().as_secs_f64() * 1000.0;
                        attempt.rtt_ms = Some(elapsed);
                        rtts.push(elapsed);
                    }
                    Err(error) => {
                        attempt.error = Some(if error_details {
                            format!("{error:#}")
                        } else {
                            "error".to_string()
                        });
                    }
                }
                attempt.connection_paths = connection
                    .paths()
                    .iter()
                    .map(|path| {
                        if path.is_relay() {
                            "relay".to_string()
                        } else if path.is_ip() {
                            "direct".to_string()
                        } else {
                            "custom".to_string()
                        }
                    })
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                attempt.selected_path_rtt_ms = connection
                    .paths()
                    .iter()
                    .find(|path| path.is_selected())
                    .map(|path| path.rtt().as_secs_f64() * 1000.0);
                attempts.push(attempt);
                if index < count && interval_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(interval_ms)).await;
                }
            }
            let report = Report {
                started_at: format!("{:?}", SystemTime::now()),
                node_id: endpoint.id().to_string(),
                summary: Summary::from_rtts(attempts.len(), &rtts),
                attempts,
            };
            println!("{}", serde_json::to_string_pretty(&report)?);
            connection.close(0u32.into(), b"done");
            endpoint.close().await;
        }
    }
    Ok(())
}
