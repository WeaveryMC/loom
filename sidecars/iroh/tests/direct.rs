use anyhow::Result;
use iroh::{EndpointAddr, SecretKey, TransportAddr};
use loom_iroh::{ALPN, accept_connections, build_endpoint, ping_once, wait_online};

#[tokio::test]
async fn direct_ping_roundtrip() -> Result<()> {
    let server = build_endpoint(SecretKey::generate(), None, None).await?;
    let server_id = server.id();
    let addresses = server
        .bound_sockets()
        .into_iter()
        .map(TransportAddr::Ip)
        .collect::<Vec<_>>();
    let target = EndpointAddr::from_parts(server_id, addresses);
    let server_task = tokio::spawn(accept_connections(server));

    let client = build_endpoint(SecretKey::generate(), None, None).await?;
    let connection = client.connect(target, ALPN).await?;
    ping_once(&connection, 2000).await?;
    assert!(connection.paths().iter().any(|path| path.is_ip()));
    connection.close(0u32.into(), b"done");
    client.close().await;
    server_task.abort();
    Ok(())
}

#[tokio::test]
async fn unreachable_relay_times_out() -> Result<()> {
    let endpoint = build_endpoint(
        SecretKey::generate(),
        Some("http://127.0.0.1:9".parse()?),
        None,
    )
    .await?;
    let error = wait_online(&endpoint, 50)
        .await
        .expect_err("expected timeout");
    assert!(error.to_string().contains("timed out"));
    Ok(())
}
