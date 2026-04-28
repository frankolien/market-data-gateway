use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use orderbook::{BookUpdate, Exchange, PriceLevel};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

const BINANCE_WS_URL: &str = "wss://stream.binance.com:9443/ws";

/// Binance depth update from the WebSocket stream.
#[derive(Debug, Deserialize)]
struct BinanceDepthUpdate {
    #[serde(rename = "lastUpdateId")]
    _last_update_id: u64,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

/// Binance combined stream wrapper.
#[derive(Debug, Deserialize)]
struct BinanceStreamMsg {
    stream: String,
    data: serde_json::Value,
}

fn parse_level(raw: &[String; 2]) -> Option<PriceLevel> {
    let price = Decimal::from_str(&raw[0]).ok()?;
    let quantity = Decimal::from_str(&raw[1]).ok()?;
    Some(PriceLevel {
        price,
        quantity,
        exchange: Exchange::Binance,
    })
}

/// Connect to Binance WebSocket and stream order book updates.
///
/// # Arguments
/// * `symbols` - Trading pairs like `["btcusdt", "ethusdt"]`
/// * `tx` - Channel to send normalized BookUpdate messages
/// * `throughput` - Optional throughput counter for metrics
pub async fn connect(
    symbols: Vec<String>,
    tx: mpsc::UnboundedSender<BookUpdate>,
    throughput: Option<metrics::ThroughputCounter>,
    latency: Option<metrics::LatencyRecorder>,
) -> Result<()> {
    let streams: Vec<String> = symbols
        .iter()
        .map(|s| format!("{}@depth20@100ms", s.to_lowercase()))
        .collect();

    let url = format!(
        "{}/stream?streams={}",
        BINANCE_WS_URL,
        streams.join("/")
    );

    info!(exchange = "binance", "connecting to {}", url);

    let (ws_stream, _) = connect_async(&url).await?;
    let (mut _write, mut read) = ws_stream.split();

    info!(exchange = "binance", symbols = ?symbols, "connected");

    while let Some(msg) = read.next().await {
        let _timer = latency.as_ref().map(|l| l.start_timer());

        match msg {
            Ok(Message::Text(text)) => {
                if let Some(counter) = &throughput {
                    counter.increment();
                }

                match serde_json::from_str::<BinanceStreamMsg>(&text) {
                    Ok(stream_msg) => {
                        // Extract symbol from stream name (e.g., "btcusdt@depth20@100ms")
                        let symbol = stream_msg
                            .stream
                            .split('@')
                            .next()
                            .unwrap_or("unknown")
                            .to_uppercase();

                        match serde_json::from_value::<BinanceDepthUpdate>(stream_msg.data) {
                            Ok(depth) => {
                                let bids: Vec<PriceLevel> =
                                    depth.bids.iter().filter_map(parse_level).collect();
                                let asks: Vec<PriceLevel> =
                                    depth.asks.iter().filter_map(parse_level).collect();

                                let update = BookUpdate {
                                    exchange: Exchange::Binance,
                                    symbol,
                                    bids,
                                    asks,
                                    timestamp_us: BookUpdate::now_micros(),
                                    is_snapshot: true, // depth20 is a snapshot
                                };

                                if tx.send(update).is_err() {
                                    warn!(exchange = "binance", "receiver dropped");
                                    break;
                                }
                            }
                            Err(e) => {
                                warn!(exchange = "binance", "failed to parse depth: {}", e);
                            }
                        }
                    }
                    Err(e) => {
                        warn!(exchange = "binance", "failed to parse message: {}", e);
                    }
                }
            }
            Ok(Message::Ping(data)) => {
                let _ = _write.send(Message::Pong(data)).await;
            }
            Ok(Message::Close(_)) => {
                info!(exchange = "binance", "connection closed");
                break;
            }
            Err(e) => {
                error!(exchange = "binance", "websocket error: {}", e);
                break;
            }
            _ => {}
        }
    }

    Ok(())
}
