use crate::types::*;
use crossbeam::channel::Sender;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

/// Per-exchange order book state stored as sorted BTreeMaps.
/// Bids: highest price first (Reverse key). Asks: lowest price first.
struct ExchangeBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl ExchangeBook {
    fn new() -> Self {
        Self {
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    fn apply_update(&mut self, update: &BookUpdate) {
        if update.is_snapshot {
            self.bids.clear();
            self.asks.clear();
        }

        for level in &update.bids {
            if level.quantity.is_zero() {
                self.bids.remove(&level.price);
            } else {
                self.bids.insert(level.price, level.quantity);
            }
        }

        for level in &update.asks {
            if level.quantity.is_zero() {
                self.asks.remove(&level.price);
            } else {
                self.asks.insert(level.price, level.quantity);
            }
        }
    }

    fn best_bid(&self, exchange: Exchange) -> Option<PriceLevel> {
        self.bids.iter().next_back().map(|(&price, &quantity)| PriceLevel {
            price,
            quantity,
            exchange,
        })
    }

    fn best_ask(&self, exchange: Exchange) -> Option<PriceLevel> {
        self.asks.iter().next().map(|(&price, &quantity)| PriceLevel {
            price,
            quantity,
            exchange,
        })
    }

    fn top_bids(&self, n: usize, exchange: Exchange) -> Vec<PriceLevel> {
        self.bids
            .iter()
            .rev()
            .take(n)
            .map(|(&price, &quantity)| PriceLevel {
                price,
                quantity,
                exchange,
            })
            .collect()
    }

    fn top_asks(&self, n: usize, exchange: Exchange) -> Vec<PriceLevel> {
        self.asks
            .iter()
            .take(n)
            .map(|(&price, &quantity)| PriceLevel {
                price,
                quantity,
                exchange,
            })
            .collect()
    }
}

/// Consolidated order book across multiple exchanges.
/// Uses RwLock for concurrent read access with exclusive writes.
pub struct OrderBook {
    symbol: String,
    books: Arc<RwLock<std::collections::HashMap<Exchange, ExchangeBook>>>,
    arb_sender: Option<Sender<ArbitrageSignal>>,
    depth: usize,
}

impl OrderBook {
    pub fn new(symbol: &str, depth: usize, arb_sender: Option<Sender<ArbitrageSignal>>) -> Self {
        let mut books = std::collections::HashMap::new();
        books.insert(Exchange::Binance, ExchangeBook::new());
        books.insert(Exchange::Coinbase, ExchangeBook::new());
        books.insert(Exchange::Bybit, ExchangeBook::new());
        Self {
            symbol: symbol.to_string(),
            books: Arc::new(RwLock::new(books)),
            arb_sender,
            depth,
        }
    }

    /// Apply an update from an exchange feed. This acquires a write lock.
    pub fn update(&self, book_update: &BookUpdate) {
        let mut books = self.books.write().expect("poisoned rwlock");
        if let Some(book) = books.get_mut(&book_update.exchange) {
            book.apply_update(book_update);
        }

        // Check for cross-exchange arbitrage while we hold the lock
        if let Some(ref sender) = self.arb_sender {
            if let Some(signal) = self.detect_arbitrage_inner(&books) {
                let _ = sender.try_send(signal);
            }
        }
    }

    /// Get consolidated top-of-book across all exchanges.
    pub fn consolidated(&self) -> ConsolidatedBook {
        let books = self.books.read().expect("poisoned rwlock");

        let mut all_bids = Vec::new();
        let mut all_asks = Vec::new();

        for (&exchange, book) in books.iter() {
            all_bids.extend(book.top_bids(self.depth, exchange));
            all_asks.extend(book.top_asks(self.depth, exchange));
        }

        // Sort bids descending by price, asks ascending
        all_bids.sort_by(|a, b| b.price.cmp(&a.price));
        all_asks.sort_by(|a, b| a.price.cmp(&b.price));

        all_bids.truncate(self.depth);
        all_asks.truncate(self.depth);

        let best_bid = all_bids.first().cloned();
        let best_ask = all_asks.first().cloned();

        let spread_bps = match (&best_bid, &best_ask) {
            (Some(bid), Some(ask)) if !bid.price.is_zero() => {
                let spread = ask.price - bid.price;
                let mid = (ask.price + bid.price) / Decimal::TWO;
                if !mid.is_zero() {
                    Some((spread / mid) * Decimal::from(10_000))
                } else {
                    None
                }
            }
            _ => None,
        };

        ConsolidatedBook {
            symbol: self.symbol.clone(),
            best_bid,
            best_ask,
            bids: all_bids,
            asks: all_asks,
            spread_bps,
            timestamp_us: BookUpdate::now_micros(),
        }
    }

    fn detect_arbitrage_inner(
        &self,
        books: &std::collections::HashMap<Exchange, ExchangeBook>,
    ) -> Option<ArbitrageSignal> {
        let mut best_bid: Option<(Exchange, Decimal)> = None;
        let mut best_ask: Option<(Exchange, Decimal)> = None;

        for (&exchange, book) in books.iter() {
            if let Some(level) = book.best_bid(exchange) {
                if best_bid.is_none() || level.price > best_bid.unwrap().1 {
                    best_bid = Some((exchange, level.price));
                }
            }
            if let Some(level) = book.best_ask(exchange) {
                if best_ask.is_none() || level.price < best_ask.unwrap().1 {
                    best_ask = Some((exchange, level.price));
                }
            }
        }

        match (best_bid, best_ask) {
            (Some((bid_ex, bid_price)), Some((ask_ex, ask_price)))
                if bid_ex != ask_ex && bid_price > ask_price =>
            {
                let mid = (bid_price + ask_price) / Decimal::TWO;
                let spread_bps = if !mid.is_zero() {
                    ((bid_price - ask_price) / mid) * Decimal::from(10_000)
                } else {
                    Decimal::ZERO
                };

                // Only signal if spread is meaningful (> 0.5 bps)
                if spread_bps.to_f64().unwrap_or(0.0) > 0.5 {
                    Some(ArbitrageSignal {
                        symbol: self.symbol.clone(),
                        buy_exchange: ask_ex,
                        buy_price: ask_price,
                        sell_exchange: bid_ex,
                        sell_price: bid_price,
                        spread_bps,
                        timestamp_us: BookUpdate::now_micros(),
                    })
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_level(price: f64, qty: f64, exchange: Exchange) -> PriceLevel {
        PriceLevel {
            price: Decimal::from_f64_retain(price).unwrap(),
            quantity: Decimal::from_f64_retain(qty).unwrap(),
            exchange,
        }
    }

    #[test]
    fn test_apply_snapshot() {
        let book = OrderBook::new("BTCUSDT", 10, None);
        let update = BookUpdate {
            exchange: Exchange::Binance,
            symbol: "BTCUSDT".into(),
            bids: vec![
                make_level(50000.0, 1.0, Exchange::Binance),
                make_level(49999.0, 2.0, Exchange::Binance),
            ],
            asks: vec![
                make_level(50001.0, 1.5, Exchange::Binance),
                make_level(50002.0, 0.5, Exchange::Binance),
            ],
            timestamp_us: BookUpdate::now_micros(),
            is_snapshot: true,
        };

        book.update(&update);
        let consolidated = book.consolidated();
        assert_eq!(consolidated.bids.len(), 2);
        assert_eq!(consolidated.asks.len(), 2);
        assert!(consolidated.best_bid.is_some());
        assert!(consolidated.best_ask.is_some());
    }

    #[test]
    fn test_cross_exchange_consolidation() {
        let book = OrderBook::new("BTCUSDT", 10, None);

        // Binance has best bid
        book.update(&BookUpdate {
            exchange: Exchange::Binance,
            symbol: "BTCUSDT".into(),
            bids: vec![make_level(50000.0, 1.0, Exchange::Binance)],
            asks: vec![make_level(50005.0, 1.0, Exchange::Binance)],
            timestamp_us: BookUpdate::now_micros(),
            is_snapshot: true,
        });

        // Coinbase has best ask
        book.update(&BookUpdate {
            exchange: Exchange::Coinbase,
            symbol: "BTCUSDT".into(),
            bids: vec![make_level(49998.0, 1.0, Exchange::Coinbase)],
            asks: vec![make_level(50001.0, 1.0, Exchange::Coinbase)],
            timestamp_us: BookUpdate::now_micros(),
            is_snapshot: true,
        });

        let consolidated = book.consolidated();
        assert_eq!(consolidated.best_bid.unwrap().exchange, Exchange::Binance);
        assert_eq!(consolidated.best_ask.unwrap().exchange, Exchange::Coinbase);
    }

    #[test]
    fn test_arbitrage_detection() {
        let (sender, receiver) = crossbeam::channel::bounded(10);
        let book = OrderBook::new("BTCUSDT", 10, Some(sender));

        // Binance bid higher than Coinbase ask = arbitrage
        book.update(&BookUpdate {
            exchange: Exchange::Binance,
            symbol: "BTCUSDT".into(),
            bids: vec![make_level(50010.0, 1.0, Exchange::Binance)],
            asks: vec![make_level(50020.0, 1.0, Exchange::Binance)],
            timestamp_us: BookUpdate::now_micros(),
            is_snapshot: true,
        });

        book.update(&BookUpdate {
            exchange: Exchange::Coinbase,
            symbol: "BTCUSDT".into(),
            bids: vec![make_level(49990.0, 1.0, Exchange::Coinbase)],
            asks: vec![make_level(50005.0, 1.0, Exchange::Coinbase)],
            timestamp_us: BookUpdate::now_micros(),
            is_snapshot: true,
        });

        let signal = receiver.try_recv();
        assert!(signal.is_ok());
        let signal = signal.unwrap();
        assert_eq!(signal.buy_exchange, Exchange::Coinbase);
        assert_eq!(signal.sell_exchange, Exchange::Binance);
    }
}
