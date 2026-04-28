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

const BYBIT_WS_URL: &str = "wss://stream.bybit.com/v5/public/spot";

#[derive(Debug, Deserialize)]
struct BybitResponse {
    #[allow(dead_code)]
    topic: Option<String>,
    #[serde(rename = "type")]
    msg_type: Option<String>,
    data: Option<BybitOrderBook>,
}

#[derive(Debug, Deserialize)]
struct BybitOrderBook {
    s: String,              // symbol
    b: Vec<[String; 2]>,    // bids [price, size]
    a: Vec<[String; 2]>,    // asks [price, size]
}

fn parse_level(raw: &[String; 2]) -> Option<PriceLevel> {
    let price = Decimal::from_str(&raw[0]).ok()?;
    let quantity = Decimal::from_str(&raw[1]).ok()?;
    Some(PriceLevel {
        price,
        quantity,
        exchange: Exchange::Bybit,
    })
}

pub async fn connect(
    symbols: Vec<String>,
    tx: mpsc::UnboundedSender<BookUpdate>,
    throughput: Option<metrics::ThroughputCounter>,
    latency: Option<metrics::LatencyRecorder>,
) -> Result<()> {
    info!(exchange = "bybit", "connecting to {}", BYBIT_WS_URL);

    let (ws_stream, _) = connect_async(BYBIT_WS_URL).await?;
    let (mut write, mut read) = ws_stream.split();

    let args: Vec<String> = symbols
        .iter()
        .map(|s| format!("orderbook.50.{}", s.to_uppercase()))
        .collect();

    let subscribe = serde_json::json!({
        "op": "subscribe",
        "args": args
    });

    write
        .send(Message::Text(subscribe.to_string().into()))
        .await?;

    info!(exchange = "bybit", symbols = ?symbols, "subscribed");

    // Bybit requires periodic pings
    let ping_interval = tokio::time::interval(std::time::Duration::from_secs(20));
    tokio::pin!(ping_interval);

    loop {
        tokio::select! {
            msg = read.next() => {
                let Some(msg) = msg else { break };
                let _timer = latency.as_ref().map(|l| l.start_timer());

                match msg {
                    Ok(Message::Text(text)) => {
                        if let Some(counter) = &throughput {
                            counter.increment();
                        }

                        match serde_json::from_str::<BybitResponse>(&text) {
                            Ok(resp) => {
                                if let (Some(data), Some(msg_type)) = (resp.data, &resp.msg_type) {
                                    let is_snapshot = msg_type == "snapshot";

                                    let bids: Vec<PriceLevel> =
                                        data.b.iter().filter_map(parse_level).collect();
                                    let asks: Vec<PriceLevel> =
                                        data.a.iter().filter_map(parse_level).collect();

                                    let update = BookUpdate {
                                        exchange: Exchange::Bybit,
                                        symbol: data.s,
                                        bids,
                                        asks,
                                        timestamp_us: BookUpdate::now_micros(),
                                        is_snapshot,
                                    };

                                    if tx.send(update).is_err() {
                                        warn!(exchange = "bybit", "receiver dropped");
                                        return Ok(());
                                    }
                                }
                            }
                            Err(_) => {
                                // Subscription confirmations, pong responses, etc.
                            }
                        }
                    }
                    Ok(Message::Close(_)) => {
                        info!(exchange = "bybit", "connection closed");
                        break;
                    }
                    Err(e) => {
                        error!(exchange = "bybit", "websocket error: {}", e);
                        break;
                    }
                    _ => {}
                }
            }
            _ = ping_interval.tick() => {
                let ping = serde_json::json!({"op": "ping"});
                if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                    break;
                }
            }
        }
    }

    Ok(())
}
