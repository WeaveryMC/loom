pub mod identity;
pub mod stats;

use anyhow::{Context, Result, anyhow};
use iroh::{
    Endpoint, RelayMode, RelayUrl, SecretKey,
    endpoint::{Connection, presets},
};
use iroh_relay::RelayMap;

pub const ALPN: &[u8] = b"loom/iroh-poc/0.1.0";

pub async fn build_endpoint(
    secret_key: SecretKey,
    relay_url: Option<RelayUrl>,
    relay_token: Option<String>,
) -> Result<Endpoint> {
    let mut builder = Endpoint::builder(presets::Minimal)
        .secret_key(secret_key)
        .alpns(vec![ALPN.to_vec()]);
    builder = match relay_url {
        Some(url) => {
            let mut map = RelayMap::from_iter([url]);
            if let Some(token) = relay_token {
                map = map.with_auth_token(token);
            }
            builder.relay_mode(RelayMode::Custom(map))
        }
        None => builder.relay_mode(RelayMode::Disabled),
    };
    builder.bind().await.context("bind endpoint")
}

pub async fn wait_online(endpoint: &Endpoint, timeout_ms: u64) -> Result<()> {
    tokio::time::timeout(
        std::time::Duration::from_millis(timeout_ms),
        endpoint.online(),
    )
    .await
    .map_err(|_| anyhow!("relay connection timed out"))?;
    Ok(())
}

pub async fn accept_connections(endpoint: Endpoint) -> Result<()> {
    while let Some(incoming) = endpoint.accept().await {
        let mut accepting = match incoming.accept() {
            Ok(accepting) => accepting,
            Err(error) => {
                tracing::warn!("incoming connection failed: {error:#}");
                continue;
            }
        };
        let alpn = accepting.alpn().await?;
        if alpn != ALPN {
            continue;
        }
        let connection = accepting.await?;
        tokio::spawn(async move {
            loop {
                let (mut send, mut recv) = match connection.accept_bi().await {
                    Ok(streams) => streams,
                    Err(error) => {
                        tracing::debug!("connection closed: {error:#}");
                        break;
                    }
                };
                let message = recv.read_to_end(4).await?;
                if message != b"ping" {
                    return Err(anyhow!("unexpected message"));
                }
                send.write_all(b"pong").await?;
                send.finish()?;
            }
            Ok::<(), anyhow::Error>(())
        });
    }
    Ok(())
}

pub async fn ping_once(connection: &Connection, timeout_ms: u64) -> Result<()> {
    tokio::time::timeout(std::time::Duration::from_millis(timeout_ms), async {
        let (mut send, mut recv) = connection.open_bi().await?;
        send.write_all(b"ping").await?;
        send.finish()?;
        let response = recv.read_to_end(4).await?;
        if response != b"pong" {
            return Err(anyhow!("invalid pong response"));
        }
        Ok(())
    })
    .await?
}
