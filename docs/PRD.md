# Product Requirements Document: Market Data Gateway

## Overview

A low-latency, production-grade market data gateway written in Rust that ingests real-time order book data from multiple cryptocurrency exchanges, normalizes it into a consolidated view, detects cross-exchange arbitrage opportunities, and publishes the consolidated book to downstream consumers over TCP.

## Problem Statement

Trading systems need a unified view of market liquidity across multiple exchanges. Each exchange uses different WebSocket APIs, message formats, and update semantics. Without a consolidation layer, downstream systems must independently manage connections, handle reconnections, normalize data, and merge order books — duplicating latency-sensitive logic across consumers.

## Goals

1. **Sub-millisecond processing latency** — from raw WebSocket message to consolidated book update
2. **Deterministic behavior under burst load** — no unbounded memory growth, no latency spikes from GC or allocation
3. **High throughput** — sustain thousands of order book updates per second across all feeds
4. **Cross-exchange arbitrage detection** — real-time identification of pricing discrepancies
5. **Observable** — per-feed latency histograms (p50/p99/p999), throughput counters, structured logging
6. **Resilient** — automatic reconnection with backoff, graceful degradation when a feed drops

## Non-Goals

- Order execution or trade placement
- Historical data storage or replay
- User authentication or access control
- Web-based UI (TCP transport only for v1)

## Architecture

### Data Flow

```
Exchange WebSocket Feeds (Binance, Coinbase, Bybit)
         │
         ▼
    Feed Crates (parse, normalize → BookUpdate)
         │
         ▼
    mpsc channel (unbounded, single consumer)
         │
         ▼
    Aggregator (apply updates to per-symbol OrderBook)
         │
         ├──▶ Broadcast channel → Transport Server → TCP clients
         │
         └──▶ crossbeam channel → Arbitrage Logger
```

### Crate Breakdown

| Crate | Responsibility |
|---|---|
| `orderbook` | Core data types, consolidated order book with BTreeMap-based storage, arbitrage detection |
| `feed-binance` | Binance WebSocket client, depth20 snapshot parsing |
| `feed-coinbase` | Coinbase WebSocket client, L2 snapshot + incremental updates |
| `feed-bybit` | Bybit v5 WebSocket client, orderbook.50 snapshots + deltas |
| `transport` | TCP server with length-prefixed JSON framing, broadcast-based fan-out |
| `metrics` | HdrHistogram-based latency recording, atomic throughput counters |

## Technical Requirements

### Performance

| Metric | Target |
|---|---|
| Message processing latency (p50) | < 50μs |
| Message processing latency (p99) | < 200μs |
| Message processing latency (p999) | < 1ms |
| Sustained throughput | > 5,000 messages/sec |
| Memory usage (steady state) | < 100MB |

### Reliability

- Automatic reconnection on WebSocket disconnect (3-second backoff)
- Isolated feed failures — one exchange dropping does not affect others
- Broadcast channel with lagged-client detection (warns, doesn't block)
- Graceful handling of malformed messages (log and skip)

### Observability

- Per-feed throughput (messages/second), reported every N seconds
- Per-feed processing latency histograms with p50/p99/p999 breakdowns
- Aggregator latency histogram
- Structured logging via `tracing` with thread IDs and targets
- Arbitrage signals logged with symbol, exchanges, and spread in basis points

## Supported Exchanges

| Exchange | API | Update Type |
|---|---|---|
| Binance | Combined streams (`/stream?streams=`) | depth20 snapshots @ 100ms |
| Coinbase | Level2 batch channel | Snapshot + incremental L2 updates |
| Bybit | v5 public spot | orderbook.50 snapshots + deltas |

## Configuration

All configuration via CLI arguments:

```
market-data-gateway \
  --symbols btcusdt,ethusdt \
  --transport-addr 127.0.0.1:9000 \
  --depth 20 \
  --metrics-interval 5
```

## Wire Protocol (Transport)

TCP clients connect to the transport server and receive a stream of consolidated order book snapshots.

**Frame format:**
```
[4 bytes: payload length (big-endian u32)][N bytes: JSON payload]
```

**Payload (JSON):**
```json
{
  "symbol": "BTCUSDT",
  "best_bid": { "price": "50000.50", "quantity": "1.5", "exchange": "Binance" },
  "best_ask": { "price": "50001.00", "quantity": "2.0", "exchange": "Coinbase" },
  "bids": [...],
  "asks": [...],
  "spread_bps": "0.99",
  "timestamp_us": 1710000000000000
}
```

## Success Criteria

1. Gateway connects to all 3 exchanges and streams data without errors for 1+ hour
2. Processing latency p99 stays below 200μs under sustained load
3. Arbitrage signals are correctly detected when cross-exchange spread > 0.5 bps
4. TCP clients receive consolidated books with < 5ms end-to-end latency
5. Clean reconnection after simulated network interruption
6. All unit tests and benchmarks pass

## Future Enhancements (v2)

- Shared-memory ring buffer transport (bypasses TCP overhead for co-located consumers)
- FIX protocol support for institutional consumers
- Prometheus metrics endpoint
- WebSocket transport option for browser-based dashboards
- Configurable arbitrage alerting (Slack, webhook)
- Historical tick storage with replay capability
