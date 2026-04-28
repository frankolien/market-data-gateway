# Architecture: Market Data Gateway

## What This Project Is

A low-latency market data gateway that consolidates real-time order book data from Binance, Coinbase, and Bybit into a single unified view, detects cross-exchange arbitrage, and publishes the result over TCP.

This is a **systems engineering portfolio project** designed to demonstrate:
- Async Rust with `tokio` (concurrent WebSocket feeds, task orchestration)
- Lock-free and low-contention data structures (`crossbeam`, `RwLock`, atomics)
- Latency-sensitive design (HdrHistogram profiling, zero-allocation hot paths)
- Production patterns (reconnection, backpressure, structured logging, graceful degradation)

---

## Project Structure

```
market-data-gateway/
├── Cargo.toml              # Workspace root + main binary
├── src/
│   └── main.rs             # Entry point — wires feeds, aggregator, transport, metrics
├── crates/
│   ├── orderbook/          # Core: types, consolidated book, arbitrage detection
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── types.rs    # Exchange, PriceLevel, BookUpdate, ConsolidatedBook, ArbitrageSignal
│   │   │   └── book.rs     # OrderBook — per-exchange BTreeMaps, consolidation, arb detection
│   │   └── benches/
│   │       └── orderbook_bench.rs  # Criterion benchmarks
│   ├── feed-binance/       # Binance WebSocket client
│   ├── feed-coinbase/      # Coinbase WebSocket client
│   ├── feed-bybit/         # Bybit WebSocket client
│   ├── transport/          # TCP publishing server
│   └── metrics/            # HdrHistogram latency + atomic throughput counters
└── docs/
    ├── PRD.md
    └── ARCHITECTURE.md     # (this file)
```

---

## Data Flow

```
  ┌─────────────┐  ┌──────────────┐  ┌───────────┐
  │   Binance    │  │   Coinbase   │  │   Bybit   │
  │  WebSocket   │  │  WebSocket   │  │ WebSocket │
  └──────┬───────┘  └──────┬───────┘  └─────┬─────┘
         │                 │               │
         │  BookUpdate     │  BookUpdate   │  BookUpdate
         └────────┬────────┴───────┬───────┘
                  │                │
                  ▼                ▼
          ┌──────────────────────────┐
          │   mpsc::unbounded_channel │  ◄── Single consumer, no backpressure on feeds
          └────────────┬─────────────┘
                       │
                       ▼
          ┌────────────────────────┐
          │      Aggregator        │
          │  (per-symbol OrderBook)│
          │                        │
          │  1. Apply update       │
          │  2. Check arbitrage    │
          │  3. Build consolidated │
          └────────┬───────────────┘
                   │
          ┌────────┴────────┐
          │                 │
          ▼                 ▼
  ┌───────────────┐  ┌──────────────┐
  │  broadcast::   │  │  crossbeam:: │
  │  channel       │  │  channel     │
  └───────┬───────┘  └──────┬───────┘
          │                 │
          ▼                 ▼
  ┌───────────────┐  ┌──────────────┐
  │ TCP Transport │  │  Arbitrage   │
  │   Server      │  │   Logger     │
  └───────────────┘  └──────────────┘
```

---

## Key Design Decisions

### 1. Unbounded mpsc for Feed → Aggregator

**Why unbounded?** The aggregator is the fastest part of the pipeline (microseconds per update). Bounded channels would introduce backpressure on the WebSocket readers, risking disconnection. The risk of unbounded growth is minimal because the aggregator drains faster than feeds produce.

**Tradeoff:** In a pathological scenario (aggregator stalls), memory could grow. In production, you'd add a high-water-mark alert.

### 2. RwLock on OrderBook (not lock-free)

**Why not fully lock-free?** The consolidated book requires reading all three exchange books atomically to compute best bid/ask across venues. A sequence-lock or read-copy-update pattern would be more complex with marginal benefit — the write lock is held for ~microseconds per update.

**Where lock-free IS used:**
- `ThroughputCounter` uses `AtomicU64` for increment (zero contention on the hot path)
- `crossbeam::channel` for arbitrage signals (lock-free bounded MPMC)

### 3. BTreeMap for Price Levels

**Why not a sorted Vec?** BTreeMap gives O(log n) insert/remove for incremental updates. With a sorted Vec, inserting a price level in the middle is O(n). For snapshot-only feeds (Binance depth20), it doesn't matter — but Coinbase and Bybit send incremental deltas where BTreeMap wins.

**Why not a HashMap?** We need ordered traversal for best bid (highest) and best ask (lowest). BTreeMap gives this natively via `.iter().rev()` and `.iter()`.

### 4. Broadcast Channel for Transport

**Why not mpsc per client?** Broadcast allows adding/removing TCP clients without changing the publisher. Slow clients get a `Lagged` error instead of blocking the broadcast — critical for preventing one slow consumer from affecting all others.

### 5. Length-Prefixed TCP Framing

**Why not newline-delimited JSON?** JSON payloads can contain newlines in string fields. Length-prefixed framing is unambiguous, fast to parse (read 4 bytes → read N bytes), and is the standard pattern in financial protocols (FIX, ITCH, etc.).

### 6. Per-Feed Reconnection Loops

Each feed runs in its own `tokio::spawn` with an infinite reconnection loop. If Binance disconnects, Coinbase and Bybit continue producing data. The consolidated book simply shows stale Binance data (which is visible via timestamps) until reconnection succeeds.

---

## Rust Concepts Demonstrated

### Async & Concurrency
- **`tokio::spawn`** — one task per exchange feed, one for aggregator, one for metrics
- **`tokio::select!`** — Bybit feed multiplexes WebSocket reads with periodic ping sends
- **`mpsc::unbounded_channel`** — fan-in from multiple feeds to single aggregator
- **`broadcast::channel`** — fan-out from aggregator to multiple TCP clients

### Ownership & Lifetimes
- **`Arc<RwLock<HashMap<Exchange, ExchangeBook>>>`** — shared mutable state with explicit locking
- **`Arc<HashMap<String, OrderBook>>`** — read-only shared map, interior mutability via `RwLock` inside `OrderBook`
- **`Clone` on channel senders** — each feed gets its own owned sender handle

### Type System
- **`Decimal` from `rust_decimal`** — no floating-point precision loss on prices (critical for financial data)
- **Enum dispatch** — `Exchange` enum for type-safe exchange identification
- **Newtype wrappers** — `LatencyRecorder`, `ThroughputCounter` encapsulate thread-safe mutation

### Error Handling
- **`anyhow::Result`** — for top-level errors that propagate up
- **`try_send` / `is_err` patterns** — non-blocking error handling on channels
- **Graceful degradation** — malformed messages are logged and skipped, not propagated

### Performance Patterns
- **HdrHistogram** — constant-memory latency recording with accurate percentiles
- **`Ordering::Relaxed`** on throughput counters — no need for sequential consistency on a counter
- **RAII timer (`LatencyTimer`)** — records latency on drop, impossible to forget

---

## Benchmarks

Run benchmarks with:

```bash
cargo bench
```

This runs Criterion benchmarks in `crates/orderbook/benches/`:

| Benchmark | What it measures |
|---|---|
| `orderbook_update_20_levels` | Time to apply a 20-level snapshot to one exchange's book |
| `orderbook_update_50_levels` | Time to apply a 50-level snapshot |
| `consolidated_3_exchanges` | Time to merge all 3 exchanges into a consolidated view |
| `arbitrage_check_on_update` | Time for update + arbitrage detection |

## Running

```bash
# Start the gateway (connects to all 3 exchanges)
cargo run -- --symbols btcusdt,ethusdt

# In another terminal, connect a TCP client to see consolidated books
nc 127.0.0.1 9000 | xxd  # raw frames
```

## Testing

```bash
# Run all workspace tests
cargo test --workspace

# Run benchmarks
cargo bench

# Run with debug logging
RUST_LOG=debug cargo run -- --symbols btcusdt
```

---

## What I Learned Building This

### Rust-Specific
- **Workspace organization** — splitting a project into focused crates enforces clean module boundaries
- **`BTreeMap` vs `HashMap`** — when ordered access matters, BTreeMap is the right default
- **Channel selection** — `mpsc` for fan-in, `broadcast` for fan-out, `crossbeam` for cross-thread signaling
- **`RwLock` vs `Mutex`** — `RwLock` when reads vastly outnumber writes (consolidated book reads from transport + metrics)
- **`Decimal` for financial math** — floating point is unacceptable when comparing prices across exchanges

### Systems Engineering
- **Backpressure design** — every channel in the system has a deliberate strategy for what happens when the consumer is slow
- **Isolation** — feed failures are contained; one exchange disconnecting doesn't cascade
- **Observability first** — latency histograms and throughput counters are baked in, not bolted on
- **Framing protocols** — length-prefixed is simpler and more robust than delimiter-based for binary-safe transport
