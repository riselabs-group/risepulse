use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::Config;

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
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

pub struct MetricRow {
    pub total_duration: Duration,
    pub count: u32,
    pub min: Duration,
    pub max: Duration,
    pub raw_latencies: Vec<Duration>,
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
        if duration < self.min {
            self.min = duration;
        }
        if duration > self.max {
            self.max = duration;
        }

        self.raw_latencies.push(duration);
    }

    pub fn p95_latency(&mut self) -> Duration {
        if self.raw_latencies.is_empty() {
            return Duration::ZERO;
        }
        self.raw_latencies.sort_unstable();
        let idx = (self.raw_latencies.len() as f64 * 0.95).floor() as usize;
        let safe_idx = idx.min(self.raw_latencies.len().saturating_sub(1));
        self.raw_latencies[safe_idx]
    }

    pub fn p50_latency(&mut self) -> Duration {
        if self.raw_latencies.is_empty() {
            return Duration::ZERO;
        }
        self.raw_latencies.sort_unstable();
        let idx = (self.raw_latencies.len() as f64 * 0.50).floor() as usize;
        let safe_idx = idx.min(self.raw_latencies.len().saturating_sub(1));
        self.raw_latencies[safe_idx]
    }
}

pub fn spawn_metrics_collector(
    mut rx: mpsc::Receiver<MetricMessage>,
    cfg: Arc<Config>,
) -> JoinHandle<(
    HashMap<MetricStage, MetricRow>,
    HashMap<String, usize>,
    usize,
    usize,
)> {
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
                MetricMessage::IncrementSent(cnt) => {
                    total_sent += cnt;
                }
                MetricMessage::IncrementDelivered(cnt) => {
                    total_delivered += cnt;
                }
                MetricMessage::RecordError(err) => {
                    let normalized = if err.len() > cfg.error_msg_max_len {
                        let safe_len = cfg.error_msg_max_len.saturating_sub(3);
                        format!("{}...", &err[..safe_len])
                    } else {
                        err
                    };
                    *err_counts.entry(normalized).or_insert(0) += 1;
                }
            }
        }

        (metrics_map, err_counts, total_sent, total_delivered)
    })
}
