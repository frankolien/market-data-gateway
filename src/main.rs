use anyhow::Result;
use clap::Parser;
use orderbook::{ArbitrageSignal, BookUpdate, OrderBook};
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use tracing::{error, info, warn};

#[derive(Parser, Debug)]
#[command(name = "market-data-gateway")]
#[command(about = "Low-latency consolidated market data gateway")]
struct Args {
    /// Trading symbols to subscribe to (e.g., btcusdt,ethusdt)
    #[arg(short, long, value_delimiter = ',', default_value = "btcusdt,ethusdt")]
    symbols: Vec<String>,

    /// TCP address for the transport server
    #[arg(short, long, default_value = "127.0.0.1:9000")]
    transport_addr: String,

    /// Order book depth to maintain
    #[arg(short, long, default_value_t = 20)]
    depth: usize,

    /// Metrics reporting interval in seconds
    #[arg(short, long, default_value_t = 5)]
    metrics_interval: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(true)
        .with_thread_ids(true)
        .init();

    let args = Args::parse();

    info!(
        symbols = ?args.symbols,
        transport = %args.transport_addr,
        depth = args.depth,
        "starting market data gateway"
    );

    // --- Channels ---
    let (update_tx, mut update_rx) = mpsc::unbounded_channel::<BookUpdate>();
    let (arb_tx, arb_rx) = crossbeam::channel::bounded::<ArbitrageSignal>(100);
    let (book_broadcast_tx, _) = broadcast::channel::<orderbook::ConsolidatedBook>(256);
    let book_broadcast_tx2 = book_broadcast_tx.clone();

    // --- Metrics ---
    let binance_throughput = metrics::ThroughputCounter::new("binance");
    let coinbase_throughput = metrics::ThroughputCounter::new("coinbase");
    let bybit_throughput = metrics::ThroughputCounter::new("bybit");
    let binance_latency = metrics::LatencyRecorder::new("binance_processing");
    let coinbase_latency = metrics::LatencyRecorder::new("coinbase_processing");
    let bybit_latency = metrics::LatencyRecorder::new("bybit_processing");
    let aggregator_latency = metrics::LatencyRecorder::new("aggregator");

    // --- Order Books (one per symbol) ---
    let books: Arc<std::collections::HashMap<String, OrderBook>> = Arc::new(
        args.symbols
            .iter()
            .map(|s| {
                (
                    s.to_uppercase(),
                    OrderBook::new(&s.to_uppercase(), args.depth, Some(arb_tx.clone())),
                )
            })
            .collect(),
    );

    let symbols = args.symbols.clone();

    // --- Spawn exchange feeds ---

    // Binance
    let tx = update_tx.clone();
    let syms = symbols.clone();
    let tp = binance_throughput.clone();
    let lat = binance_latency.clone();
    tokio::spawn(async move {
        loop {
            if let Err(e) = feed_binance::connect(
                syms.clone(), tx.clone(), Some(tp.clone()), Some(lat.clone()),
            ).await {
                error!(exchange = "binance", "disconnected: {}", e);
            }
            warn!(exchange = "binance", "reconnecting in 3s...");
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        }
    });

    // Coinbase
    let tx = update_tx.clone();
    let syms = symbols.clone();
    let tp = coinbase_throughput.clone();
    let lat = coinbase_latency.clone();
    tokio::spawn(async move {
        loop {
            if let Err(e) = feed_coinbase::connect(
                syms.clone(), tx.clone(), Some(tp.clone()), Some(lat.clone()),
            ).await {
                error!(exchange = "coinbase", "disconnected: {}", e);
            }
            warn!(exchange = "coinbase", "reconnecting in 3s...");
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        }
    });

    // Bybit
    let tx = update_tx.clone();
    let syms = symbols.clone();
    let tp = bybit_throughput.clone();
    let lat = bybit_latency.clone();
    tokio::spawn(async move {
        loop {
            if let Err(e) = feed_bybit::connect(
                syms.clone(), tx.clone(), Some(tp.clone()), Some(lat.clone()),
            ).await {
                error!(exchange = "bybit", "disconnected: {}", e);
            }
            warn!(exchange = "bybit", "reconnecting in 3s...");
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        }
    });

    // --- Aggregator: processes updates → consolidated book ---
    let agg_books = books.clone();
    let agg_latency = aggregator_latency.clone();
    tokio::spawn(async move {
        while let Some(update) = update_rx.recv().await {
            let _timer = agg_latency.start_timer();
            if let Some(book) = agg_books.get(&update.symbol.to_uppercase()) {
                book.update(&update);
                let consolidated = book.consolidated();
                let _ = book_broadcast_tx.send(consolidated);
            }
        }
    });

    // --- Arbitrage signal logger ---
    std::thread::spawn(move || {
        while let Ok(signal) = arb_rx.recv() {
            info!(
                symbol = %signal.symbol,
                buy = %signal.buy_exchange,
                sell = %signal.sell_exchange,
                spread_bps = %signal.spread_bps,
                "ARBITRAGE DETECTED"
            );
        }
    });

    // --- Metrics reporter ---
    let met_binance_tp = binance_throughput;
    let met_coinbase_tp = coinbase_throughput;
    let met_bybit_tp = bybit_throughput;
    let met_binance_lat = binance_latency;
    let met_coinbase_lat = coinbase_latency;
    let met_bybit_lat = bybit_latency;
    let met_agg_lat = aggregator_latency;
    let metrics_interval = args.metrics_interval;

    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(std::time::Duration::from_secs(metrics_interval));
        loop {
            interval.tick().await;

            let (binance_mps, _) = met_binance_tp.snapshot_and_reset();
            let (coinbase_mps, _) = met_coinbase_tp.snapshot_and_reset();
            let (bybit_mps, _) = met_bybit_tp.snapshot_and_reset();

            info!(
                binance_mps = format!("{:.1}", binance_mps),
                coinbase_mps = format!("{:.1}", coinbase_mps),
                bybit_mps = format!("{:.1}", bybit_mps),
                "throughput"
            );

            info!("{}", met_binance_lat.snapshot());
            info!("{}", met_coinbase_lat.snapshot());
            info!("{}", met_bybit_lat.snapshot());
            info!("{}", met_agg_lat.snapshot());

            met_binance_lat.reset();
            met_coinbase_lat.reset();
            met_bybit_lat.reset();
            met_agg_lat.reset();
        }
    });

    // --- Transport server (blocks main task) ---
    transport::serve(&args.transport_addr, book_broadcast_tx2).await?;

    Ok(())
}
