use anyhow::Result;
use iroh::{EndpointAddr, SecretKey, TransportAddr};
use loom_iroh::{ALPN, accept_connections, build_endpoint, ping_once};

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
