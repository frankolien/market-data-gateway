use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use orderbook::{BookUpdate, Exchange, PriceLevel};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info};

const COINBASE_WS_URL: &str = "wss://ws-feed.exchange.coinbase.com";

#[derive(Debug, Deserialize)]
struct CoinbaseL2Update {
    #[serde(rename = "type")]
    msg_type: String,
    product_id: String,
    changes: Option<Vec<[String; 3]>>, // [side, price, size]
    bids: Option<Vec<[String; 2]>>,    // snapshot
    asks: Option<Vec<[String; 2]>>,    // snapshot
}

fn parse_snapshot_level(raw: &[String; 2], exchange: Exchange) -> Option<PriceLevel> {
    let price = Decimal::from_str(&raw[0]).ok()?;
    let quantity = Decimal::from_str(&raw[1]).ok()?;
    Some(PriceLevel {
        price,
        quantity,
        exchange,
    })
}

fn parse_change(raw: &[String; 3]) -> Option<(String, PriceLevel)> {
    let side = raw[0].clone();
    let price = Decimal::from_str(&raw[1]).ok()?;
    let quantity = Decimal::from_str(&raw[2]).ok()?;
    Some((
        side,
        PriceLevel {
            price,
            quantity,
            exchange: Exchange::Coinbase,
        },
    ))
}

pub async fn connect(
    symbols: Vec<String>,
    tx: mpsc::UnboundedSender<BookUpdate>,
    throughput: Option<metrics::ThroughputCounter>,
    latency: Option<metrics::LatencyRecorder>,
) -> Result<()> {
    info!(exchange = "coinbase", "connecting to {}", COINBASE_WS_URL);

    let (ws_stream, _) = connect_async(COINBASE_WS_URL).await?;
    let (mut write, mut read) = ws_stream.split();

    // Subscribe to level2 channel
    let product_ids: Vec<String> = symbols
        .iter()
        .map(|s| {
            // Convert "btcusdt" style to "BTC-USD" style
            let s = s.to_uppercase();
            if s.ends_with("USDT") || s.ends_with("USD") {
                let base = s.trim_end_matches("USDT").trim_end_matches("USD");
                format!("{}-USD", base)
            } else {
                s
            }
        })
        .collect();

    let subscribe = serde_json::json!({
        "type": "subscribe",
        "product_ids": product_ids,
        "channels": ["level2_batch"]
    });

    write
        .send(Message::Text(subscribe.to_string().into()))
        .await?;

    info!(exchange = "coinbase", products = ?product_ids, "subscribed");

    while let Some(msg) = read.next().await {
        let _timer = latency.as_ref().map(|l| l.start_timer());

        match msg {
            Ok(Message::Text(text)) => {
                if let Some(counter) = &throughput {
                    counter.increment();
                }

                match serde_json::from_str::<CoinbaseL2Update>(&text) {
                    Ok(update) => {
                        let symbol = update
                            .product_id
                            .replace('-', "")
                            .replace("USD", "USDT");

                        match update.msg_type.as_str() {
                            "snapshot" => {
                                let bids: Vec<PriceLevel> = update
                                    .bids
                                    .unwrap_or_default()
                                    .iter()
                                    .take(20)
                                    .filter_map(|l| {
                                        parse_snapshot_level(l, Exchange::Coinbase)
                                    })
                                    .collect();

                                let asks: Vec<PriceLevel> = update
                                    .asks
                                    .unwrap_or_default()
                                    .iter()
                                    .take(20)
                                    .filter_map(|l| {
                                        parse_snapshot_level(l, Exchange::Coinbase)
                                    })
                                    .collect();

                                let book_update = BookUpdate {
                                    exchange: Exchange::Coinbase,
                                    symbol,
                                    bids,
                                    asks,
                                    timestamp_us: BookUpdate::now_micros(),
                                    is_snapshot: true,
                                };

                                if tx.send(book_update).is_err() {
                                    break;
                                }
                            }
                            "l2update" => {
                                let mut bids = Vec::new();
                                let mut asks = Vec::new();

                                if let Some(changes) = update.changes {
                                    for change in &changes {
                                        if let Some((side, level)) = parse_change(change) {
                                            match side.as_str() {
                                                "buy" => bids.push(level),
                                                "sell" => asks.push(level),
                                                _ => {}
                                            }
                                        }
                                    }
                                }

                                let book_update = BookUpdate {
                                    exchange: Exchange::Coinbase,
                                    symbol,
                                    bids,
                                    asks,
                                    timestamp_us: BookUpdate::now_micros(),
                                    is_snapshot: false,
                                };

                                if tx.send(book_update).is_err() {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    Err(_) => {
                        // Non-L2 messages (subscriptions, heartbeats, etc.)
                    }
                }
            }
            Ok(Message::Ping(data)) => {
                let _ = write.send(Message::Pong(data)).await;
            }
            Ok(Message::Close(_)) => {
                info!(exchange = "coinbase", "connection closed");
                break;
            }
            Err(e) => {
                error!(exchange = "coinbase", "websocket error: {}", e);
                break;
            }
            _ => {}
        }
    }

    Ok(())
}
