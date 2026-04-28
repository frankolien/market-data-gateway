use criterion::{black_box, criterion_group, criterion_main, Criterion};
use orderbook::{BookUpdate, Exchange, OrderBook, PriceLevel};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;

fn make_snapshot(exchange: Exchange, base_price: f64, levels: usize) -> BookUpdate {
    let bids: Vec<PriceLevel> = (0..levels)
        .map(|i| PriceLevel {
            price: Decimal::from_f64(base_price - i as f64).unwrap(),
            quantity: Decimal::from_f64(1.0 + i as f64 * 0.1).unwrap(),
            exchange,
        })
        .collect();

    let asks: Vec<PriceLevel> = (0..levels)
        .map(|i| PriceLevel {
            price: Decimal::from_f64(base_price + 1.0 + i as f64).unwrap(),
            quantity: Decimal::from_f64(1.0 + i as f64 * 0.1).unwrap(),
            exchange,
        })
        .collect();

    BookUpdate {
        exchange,
        symbol: "BTCUSDT".into(),
        bids,
        asks,
        timestamp_us: BookUpdate::now_micros(),
        is_snapshot: true,
    }
}

fn bench_update(c: &mut Criterion) {
    let book = OrderBook::new("BTCUSDT", 20, None);

    c.bench_function("orderbook_update_20_levels", |b| {
        b.iter(|| {
            let update = make_snapshot(Exchange::Binance, 50000.0, 20);
            book.update(black_box(&update));
        })
    });

    c.bench_function("orderbook_update_50_levels", |b| {
        b.iter(|| {
            let update = make_snapshot(Exchange::Binance, 50000.0, 50);
            book.update(black_box(&update));
        })
    });
}

fn bench_consolidated(c: &mut Criterion) {
    let book = OrderBook::new("BTCUSDT", 20, None);

    // Pre-populate all three exchanges
    book.update(&make_snapshot(Exchange::Binance, 50000.0, 20));
    book.update(&make_snapshot(Exchange::Coinbase, 50001.0, 20));
    book.update(&make_snapshot(Exchange::Bybit, 49999.0, 20));

    c.bench_function("consolidated_3_exchanges", |b| {
        b.iter(|| {
            black_box(book.consolidated());
        })
    });
}

fn bench_arbitrage_detection(c: &mut Criterion) {
    let (sender, _receiver) = crossbeam::channel::bounded(1000);
    let book = OrderBook::new("BTCUSDT", 20, Some(sender));

    c.bench_function("arbitrage_check_on_update", |b| {
        b.iter(|| {
            let update = make_snapshot(Exchange::Binance, 50000.0, 20);
            book.update(black_box(&update));
        })
    });
}

criterion_group!(benches, bench_update, bench_consolidated, bench_arbitrage_detection);
criterion_main!(benches);
