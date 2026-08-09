use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::Config;

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, Serialize)]
pub enum MetricStage {
    SmtpConnect,
    SmtpLogin,
    SmtpMailFrom,
    SmtpRcptTo,
    SmtpDataCmd,
    SmtpPayload,
    SmtpQuit,
    ImapConnect,
    ImapLogin,
    ImapSelect,
    ImapDbQuery,
    ImapLogout,
}

pub enum MetricMessage {
    Record(MetricStage, Duration),
    IncrementSent(usize),
    IncrementDelivered(usize),
    RecordError(String),
}

fn truncate_error(error: String, max_chars: usize) -> String {
    if error.chars().count() > max_chars {
        let visible_chars = max_chars.saturating_sub(3);
        format!(
            "{}...",
            error.chars().take(visible_chars).collect::<String>()
        )
    } else {
        error
    }
}

pub struct MetricRow {
    pub total_duration: Duration,
    pub count: u32,
    pub min: Duration,
    pub max: Duration,
    pub raw_latencies: Vec<Duration>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct MetricSummary {
    pub count: u32,
    pub average_ms: f64,
    pub minimum_ms: f64,
    pub maximum_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
}

impl Default for MetricRow {
    fn default() -> Self {
        Self {
            total_duration: Duration::ZERO,
            count: 0,
            min: Duration::MAX,
            max: Duration::ZERO,
            raw_latencies: Vec::with_capacity(1000),
        }
    }
}

impl MetricRow {
    pub fn update(&mut self, duration: Duration) {
        self.total_duration += duration;
        self.count += 1;
        self.min = self.min.min(duration);
        self.max = self.max.max(duration);
        self.raw_latencies.push(duration);
    }

    fn percentile_latency(&mut self, percentile: f64) -> Duration {
        if self.raw_latencies.is_empty() {
            return Duration::ZERO;
        }
        self.raw_latencies.sort_unstable();
        let rank = (percentile * self.raw_latencies.len() as f64).ceil() as usize;
        let index = rank.saturating_sub(1).min(self.raw_latencies.len() - 1);
        self.raw_latencies[index]
    }

    pub fn p50_latency(&mut self) -> Duration {
        self.percentile_latency(0.50)
    }

    pub fn p95_latency(&mut self) -> Duration {
        self.percentile_latency(0.95)
    }

    pub fn p99_latency(&mut self) -> Duration {
        self.percentile_latency(0.99)
    }

    pub fn summary(&mut self) -> MetricSummary {
        let average_ms = if self.count > 0 {
            self.total_duration.as_secs_f64() * 1000.0 / self.count as f64
        } else {
            0.0
        };
        MetricSummary {
            count: self.count,
            average_ms,
            minimum_ms: if self.count > 0 {
                self.min.as_secs_f64() * 1000.0
            } else {
                0.0
            },
            maximum_ms: self.max.as_secs_f64() * 1000.0,
            p50_ms: self.p50_latency().as_secs_f64() * 1000.0,
            p95_ms: self.p95_latency().as_secs_f64() * 1000.0,
            p99_ms: self.p99_latency().as_secs_f64() * 1000.0,
        }
    }
}

pub type MetricsCollection = (
    HashMap<MetricStage, MetricRow>,
    HashMap<String, usize>,
    usize,
    usize,
);

pub fn spawn_metrics_collector(
    mut rx: mpsc::Receiver<MetricMessage>,
    cfg: Arc<Config>,
) -> JoinHandle<MetricsCollection> {
    tokio::spawn(async move {
        let mut metrics_map: HashMap<MetricStage, MetricRow> = HashMap::new();
        let mut err_counts = HashMap::new();
        let mut total_sent = 0;
        let mut total_delivered = 0;

        while let Some(msg) = rx.recv().await {
            match msg {
                MetricMessage::Record(stage, duration) => {
                    metrics_map.entry(stage).or_default().update(duration);
                }
                MetricMessage::IncrementSent(count) => total_sent += count,
                MetricMessage::IncrementDelivered(count) => total_delivered += count,
                MetricMessage::RecordError(error) => {
                    let normalized = truncate_error(error, cfg.error_msg_max_len);
                    *err_counts.entry(normalized).or_insert(0) += 1;
                }
            }
        }
        (metrics_map, err_counts, total_sent, total_delivered)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row_with_millis(values: &[u64]) -> MetricRow {
        let mut row = MetricRow::default();
        for value in values {
            row.update(Duration::from_millis(*value));
        }
        row
    }

    #[test]
    fn percentiles_use_nearest_rank_without_off_by_one() {
        let mut row = row_with_millis(&(1..=20).collect::<Vec<_>>());
        assert_eq!(row.p50_latency(), Duration::from_millis(10));
        assert_eq!(row.p95_latency(), Duration::from_millis(19));
    }

    #[test]
    fn p99_reports_tail_latency() {
        let mut row = row_with_millis(&(1..=100).collect::<Vec<_>>());
        assert_eq!(row.p99_latency(), Duration::from_millis(99));
    }

    #[test]
    fn empty_percentile_is_zero() {
        let mut row = MetricRow::default();
        assert_eq!(row.p50_latency(), Duration::ZERO);
        assert_eq!(row.p95_latency(), Duration::ZERO);
        assert_eq!(row.p99_latency(), Duration::ZERO);
    }

    #[test]
    fn summary_is_machine_readable_and_complete() {
        let mut row = row_with_millis(&[10, 20, 30, 40]);
        let summary = row.summary();
        assert_eq!(summary.count, 4);
        assert_eq!(summary.average_ms, 25.0);
        assert_eq!(summary.p50_ms, 20.0);
        assert_eq!(summary.p95_ms, 40.0);
        let json = serde_json::to_value(summary).unwrap();
        assert_eq!(json["p99_ms"], 40.0);
    }

    #[test]
    fn multibyte_errors_are_truncated_on_character_boundaries() {
        assert_eq!(
            truncate_error("خطای چندبایتی SMTP".to_string(), 10),
            "خطای چن..."
        );
        assert_eq!(truncate_error("short".to_string(), 10), "short");
    }
}
