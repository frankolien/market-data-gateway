use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

/// Identifies which exchange a quote came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Exchange {
    Binance,
    Coinbase,
    Bybit,
}

impl std::fmt::Display for Exchange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Exchange::Binance => write!(f, "binance"),
            Exchange::Coinbase => write!(f, "coinbase"),
            Exchange::Bybit => write!(f, "bybit"),
        }
    }
}

/// A single price level in the order book.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price: Decimal,
    pub quantity: Decimal,
    pub exchange: Exchange,
}

/// An update from an exchange feed — either a snapshot or incremental delta.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookUpdate {
    pub exchange: Exchange,
    pub symbol: String,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub timestamp_us: u64,
    pub is_snapshot: bool,
}

impl BookUpdate {
    pub fn now_micros() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time went backwards")
            .as_micros() as u64
    }
}

/// A consolidated top-of-book view across all exchanges.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsolidatedBook {
    pub symbol: String,
    pub best_bid: Option<PriceLevel>,
    pub best_ask: Option<PriceLevel>,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub spread_bps: Option<Decimal>,
    pub timestamp_us: u64,
}

/// Signal emitted when a cross-exchange arbitrage opportunity is detected.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArbitrageSignal {
    pub symbol: String,
    pub buy_exchange: Exchange,
    pub buy_price: Decimal,
    pub sell_exchange: Exchange,
    pub sell_price: Decimal,
    pub spread_bps: Decimal,
    pub timestamp_us: u64,
}
