use hdrhistogram::Histogram;
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// Records latency measurements using HdrHistogram.
/// Thread-safe via Arc<Mutex<>> — acceptable here since metrics recording
/// is off the critical hot path.
#[derive(Clone)]
pub struct LatencyRecorder {
    name: String,
    histogram: Arc<Mutex<Histogram<u64>>>,
}

impl LatencyRecorder {
    pub fn new(name: &str) -> Self {
        let histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)
            .expect("failed to create histogram");
        Self {
            name: name.to_string(),
            histogram: Arc::new(Mutex::new(histogram)),
        }
    }

    /// Record a latency value in microseconds.
    pub fn record_micros(&self, micros: u64) {
        if let Ok(mut h) = self.histogram.lock() {
            let _ = h.record(micros);
        }
    }

    /// Start a timer that records elapsed time on drop.
    pub fn start_timer(&self) -> LatencyTimer {
        LatencyTimer {
            start: Instant::now(),
            recorder: self.clone(),
        }
    }

    /// Get a snapshot of the current latency distribution.
    pub fn snapshot(&self) -> LatencySnapshot {
        let h = self.histogram.lock().expect("poisoned mutex");
        LatencySnapshot {
            name: self.name.clone(),
            count: h.len(),
            min_us: h.min(),
            max_us: h.max(),
            mean_us: h.mean(),
            p50_us: h.value_at_quantile(0.50),
            p99_us: h.value_at_quantile(0.99),
            p999_us: h.value_at_quantile(0.999),
        }
    }

    pub fn reset(&self) {
        if let Ok(mut h) = self.histogram.lock() {
            h.reset();
        }
    }
}

pub struct LatencyTimer {
    start: Instant,
    recorder: LatencyRecorder,
}

impl Drop for LatencyTimer {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        self.recorder.record_micros(elapsed.as_micros() as u64);
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct LatencySnapshot {
    pub name: String,
    pub count: u64,
    pub min_us: u64,
    pub max_us: u64,
    pub mean_us: f64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
}

impl std::fmt::Display for LatencySnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{}] count={} min={}μs mean={:.1}μs p50={}μs p99={}μs p999={}μs max={}μs",
            self.name, self.count, self.min_us, self.mean_us, self.p50_us, self.p99_us,
            self.p999_us, self.max_us,
        )
    }
}

/// Atomic throughput counter — tracks messages per second.
#[derive(Clone)]
pub struct ThroughputCounter {
    name: String,
    count: Arc<std::sync::atomic::AtomicU64>,
    last_reset: Arc<Mutex<Instant>>,
}

impl ThroughputCounter {
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            last_reset: Arc::new(Mutex::new(Instant::now())),
        }
    }

    pub fn increment(&self) {
        self.count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Returns (messages_per_second, total_count) since last reset.
    pub fn snapshot_and_reset(&self) -> (f64, u64) {
        let count = self
            .count
            .swap(0, std::sync::atomic::Ordering::Relaxed);
        let mut last = self.last_reset.lock().expect("poisoned");
        let elapsed = last.elapsed().as_secs_f64();
        *last = Instant::now();
        let mps = if elapsed > 0.0 {
            count as f64 / elapsed
        } else {
            0.0
        };
        (mps, count)
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_latency_recorder() {
        let rec = LatencyRecorder::new("test");
        rec.record_micros(100);
        rec.record_micros(200);
        rec.record_micros(300);
        let snap = rec.snapshot();
        assert_eq!(snap.count, 3);
        assert_eq!(snap.min_us, 100);
        assert_eq!(snap.max_us, 300);
    }

    #[test]
    fn test_throughput_counter() {
        let counter = ThroughputCounter::new("test");
        counter.increment();
        counter.increment();
        counter.increment();
        let (_, total) = counter.snapshot_and_reset();
        assert_eq!(total, 3);
    }
}
