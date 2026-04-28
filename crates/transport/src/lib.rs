use anyhow::Result;
use orderbook::ConsolidatedBook;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tracing::{error, info, warn};

/// TCP server that publishes consolidated order book snapshots to connected clients.
/// Uses a broadcast channel so slow clients don't block the publisher.
///
/// Wire format: 4-byte big-endian length prefix + JSON payload.
pub async fn serve(addr: &str, book_tx: broadcast::Sender<ConsolidatedBook>) -> Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!(addr = addr, "transport server listening");

    loop {
        let (stream, peer) = listener.accept().await?;
        info!(peer = %peer, "client connected");

        let mut rx = book_tx.subscribe();

        tokio::spawn(async move {
            let (_, mut writer) = tokio::io::split(stream);

            loop {
                match rx.recv().await {
                    Ok(book) => {
                        let payload = match serde_json::to_vec(&book) {
                            Ok(p) => p,
                            Err(e) => {
                                error!("serialize error: {}", e);
                                continue;
                            }
                        };

                        // Length-prefixed framing: 4-byte big-endian length + payload
                        let len = (payload.len() as u32).to_be_bytes();
                        if writer.write_all(&len).await.is_err() {
                            break;
                        }
                        if writer.write_all(&payload).await.is_err() {
                            break;
                        }
                        if writer.flush().await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(peer = %peer, lagged = n, "client too slow, skipped messages");
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        break;
                    }
                }
            }

            info!(peer = %peer, "client disconnected");
        });
    }
}
