use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;

use std::time::Duration;

#[derive(Clone, Serialize, Deserialize)]
pub struct Config {
    pub target_host: String,
    pub smtp_port: u16,
    pub imap_port: u16,
    pub email_domain: String,
    /// Stable, unique identifier for one benchmark repetition.
    pub benchmark_run_id: String,
    /// Reproducible payload selection and scheduling seed.
    pub random_seed: u64,
    pub user_password: String,
    pub ssl_verify_cert: bool,
    #[serde(with = "humantime_serde")]
    pub global_socket_timeout: Duration,

    pub smtp_response_buffer_size: usize,
    pub smtp_max_response_size: usize,

    pub payload_dir: String,
    pub payload_extension: String,
    pub base_sender_template: String,
    pub mpsc_channel_capacity: usize,
    pub error_msg_max_len: usize,

    pub imap_mailbox: String,
    pub imap_search_criteria: String,
    #[serde(with = "humantime_serde")]
    pub imap_poll_interval_base: Duration,
    pub imap_poll_interval_jitter: f64,

    pub s1_pairs_count: usize,
    pub s1_msgs_per_user: usize,
    pub s1_sender_template: String,
    pub s1_receiver_template: String,
    pub s1_receiver_offset: usize,
    pub s1_imap_max_poll_attempts: usize,
    #[serde(with = "humantime_serde")]
    pub s1_barrier_timeout: Duration,
    pub s1_stagger_delay_ms: u64,
    pub s1_startup_jitter_max: f64,
    #[serde(with = "humantime_serde")]
    pub s1_imap_max_wait_for_sender: Duration,

    pub s2_admin_email_template: String,
    pub s2_subscriber_template: String,
    pub s2_subscribers_count: usize,
    pub s2_messages_to_send: usize,
    pub s2_max_workers: usize,
    pub s2_imap_stagger_delay_ms: u64,
    pub s2_imap_max_poll_attempts: usize,
    #[serde(with = "humantime_serde")]
    pub s2_smtp_injection_timeout: Duration,
    #[serde(with = "humantime_serde")]
    pub s2_smtp_rcpt_timeout: Duration,
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        rustls::pki_types::ServerName::try_from(self.target_host.clone())
            .map_err(|_| "target_host is not a valid TLS DNS name or IP address".to_string())?;
        let run_id_valid = !self.benchmark_run_id.is_empty()
            && self.benchmark_run_id.len() <= 128
            && self
                .benchmark_run_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
        if !run_id_valid {
            return Err("benchmark_run_id must be 1-128 ASCII letters, digits, dots, underscores, or hyphens".to_string());
        }
        if self.benchmark_run_id == "smoke-local-r1" {
            return Err(
                "benchmark_run_id is still the generated placeholder; assign a fresh run ID"
                    .to_string(),
            );
        }
        if self.global_socket_timeout.is_zero()
            || self.s1_barrier_timeout.is_zero()
            || self.s1_imap_max_wait_for_sender.is_zero()
            || self.s2_smtp_injection_timeout.is_zero()
            || self.s2_smtp_rcpt_timeout.is_zero()
            || self.imap_poll_interval_base.is_zero()
        {
            return Err("timeouts must be greater than zero".to_string());
        }
        if self.smtp_response_buffer_size == 0
            || self.smtp_max_response_size < 4
            || self.mpsc_channel_capacity == 0
            || self.s1_pairs_count == 0
            || self.s1_msgs_per_user == 0
            || self.s1_imap_max_poll_attempts == 0
            || self.s2_subscribers_count == 0
            || self.s2_messages_to_send == 0
            || self.s2_max_workers == 0
            || self.s2_imap_max_poll_attempts == 0
        {
            return Err("counts, worker limits, channel capacity, and response sizes must be greater than zero".to_string());
        }
        if !self.imap_poll_interval_jitter.is_finite()
            || self.imap_poll_interval_jitter < 0.0
            || !self.s1_startup_jitter_max.is_finite()
            || self.s1_startup_jitter_max < 0.0
        {
            return Err("jitter values must be finite and non-negative".to_string());
        }
        if !self.s1_sender_template.contains("{id}")
            || !self.s1_receiver_template.contains("{id}")
            || !self.s2_subscriber_template.contains("{id}")
        {
            return Err("sender, receiver, and subscriber templates must contain {id}".to_string());
        }
        if self.s1_receiver_offset == 0 && self.s1_sender_template == self.s1_receiver_template {
            return Err("scenario 1 sender and receiver address ranges overlap".to_string());
        }
        Ok(())
    }

    pub fn load_or_generate() -> Result<Option<Self>, String> {
        let config_path = "config.toml";

        if !Path::new(config_path).exists() {
            println!("⚙️ No 'config.toml' found. Generating an enterprise configuration file...");
            fs::write(config_path, DEFAULT_TOML_TEMPLATE)
                .map_err(|error| format!("failed to write default config.toml: {error}"))?;
            println!("✅ Successfully created 'config.toml'!");
            println!(
                "🛑 [RISElabs Action]: Please edit 'config.toml' with your server specs before running the benchmark."
            );
            return Ok(None);
        }

        let config_str = fs::read_to_string(config_path)
            .map_err(|error| format!("failed to read config.toml: {error}"))?;
        let config = toml::from_str::<Self>(&config_str)
            .map_err(|error| format!("failed to parse config.toml: {error}"))?;
        config.validate()?;
        Ok(Some(config))
    }
}

const DEFAULT_TOML_TEMPLATE: &str = r#"
# ==============================================================================
# 🛠️ RISEPULSE MAIL BENCHMARK - CONFIGURATION MATRIX
# ==============================================================================
# WARNING: This file directly controls the scale and intensity of the network load.
# Misconfiguration may result in temporary denial of service (DoS) on your target MTA.

# TARGET_HOST: The exact IPv4, IPv6, or domain name of the Mail Transfer Agent (MTA).
# Example: "192.168.1.50" or "mail.riselabs.local"
target_host = "127.0.0.1" 

# EMAIL_DOMAIN: The master fallback domain used for generating virtual users.
# The orchestrator will dynamically replace `{domain}` in your templates with this value.
email_domain = "riselabs.local"

# BENCHMARK_RUN_ID: A unique, stable identifier for exactly one measured repetition.
# Use only ASCII letters, digits, dots, underscores, and hyphens.
# Example: v046-S0-U-s1-low-r1-20260807T120000Z
benchmark_run_id = "smoke-local-r1"

# RANDOM_SEED: Keep identical across directly compared variants and record it in every report.
random_seed = 20260807

# PORTS: RISEPulse currently performs implicit TLS immediately after TCP connect.
# Use SMTP 465 and IMAP 993. Ports 587/143 require STARTTLS, which this client does not implement.
smtp_port = 465
imap_port = 993

# USER_PASSWORD: The shared authentication credential. 
# RISEPulse assumes symmetric provisioning (all provisioned benchmark accounts share this password).
user_password = "[REDACTED]"

# SSL_VERIFY_CERT: Security strictness for TLS/SSL connections.
# Set to `false` if your target server uses a self-signed certificate or is in a local test lab.
# Set to `true` only for production environments with valid CA signatures.
ssl_verify_cert = false

# GLOBAL_SOCKET_TIMEOUT: The absolute maximum wait time for any single TCP read/write operation.
# Prevents RISEPulse threads from freezing if the target server drops the connection silently.
global_socket_timeout = "45s"


# SMTP_RESPONSE_BUFFER_SIZE: Initial memory allocation (in bytes) for reading server responses.
# Keeping this low (e.g., 128) saves RAM when spanning tens of thousands of concurrent sockets.
smtp_response_buffer_size = 128

# SMTP_MAX_RESPONSE_SIZE: OOM (Out-of-Memory) Protection Mechanism.
# If a broken or malicious server sends an infinite text stream instead of a valid SMTP code,
# the connection will be violently terminated once it hits this byte limit. (Default: 1MB)
smtp_max_response_size = 1048576 


# PAYLOAD_DIR: The relative directory where pre-compiled `.eml` files are stored.
# These files must be generated using the Python payload builder prior to execution.
payload_dir = "payloads"
payload_extension = "eml"

# BASE_SENDER_TEMPLATE: The exact hardcoded email string inside your `.eml` files.
# The engine will search for this specific string in the file and replace it dynamically 
# with the active sender's address in memory (Zero-Disk-I/O replacement).
base_sender_template = "base@riselabs.local"

# MPSC_CHANNEL_CAPACITY: The buffer size for the async telemetry and reporting pipeline.
# If you are running extremely aggressive loads (>10,000 requests/sec), increase this to prevent bottlenecks.
mpsc_channel_capacity = 10000

# ERROR_MSG_MAX_LEN: Truncation limit for raw server errors in the final forensic report.
# Prevents the JSON/TXT output from being flooded by massive HTML/Text stack traces.
error_msg_max_len = 60


# IMAP_MAILBOX: The target directory the IMAP workers will monitor for incoming traffic.
imap_mailbox = "INBOX"

# IMAP_SEARCH_CRITERIA: The standard IMAP protocol query used to count messages.
# "ALL" counts every message. "UNSEEN" counts only unread messages.
imap_search_criteria = "ALL"

# POLLING FALLBACK SETTINGS:
# These settings are utilized strictly when the server fails to support IMAP IDLE (Push Notifications).
# BASE is the exact interval to sleep between checks. JITTER adds a random fractional delay to prevent
# "Thundering Herd" scenarios where thousands of sockets query the database at the exact same millisecond.
imap_poll_interval_base = "1s"
imap_poll_interval_jitter = 1.0


# ==============================================================================
# 🟢 SCENARIO 1: Decoupled P2P Benchmark (1-to-1 Duplex Communication)
# ==============================================================================
# Tests symmetrical processing power: 1 Sender exclusively emails 1 Receiver.

# S1_PAIRS_COUNT: Total active sender-receiver pipelines.
# E.g., A value of 100 will spawn exactly 100 SMTP connections and 100 IMAP connections simultaneously.
s1_pairs_count = 100

# S1_MSGS_PER_USER: The payload depth. How many emails each individual sender will dispatch sequentially.
s1_msgs_per_user = 10

# 🌟 DYNAMIC MULTI-DOMAIN TEMPLATES:
# `{id}` will be dynamically replaced by the current sequence number.
# `{domain}` will be automatically replaced by `email_domain`.
# ADVANCED OVERRIDE: You can hardcode domains here if needed (e.g., "bench{id}@custom-domain.com").
s1_sender_template = "benchuser{id}@{domain}"
s1_receiver_template = "recvuser{id}@{domain}"

# S1_RECEIVER_OFFSET: Mathematical separation between sender and receiver IDs.
# If offset is 100: Sender `bench1` will explicitly target Receiver `bench101`.
s1_receiver_offset = 100

# S1_IMAP_MAX_POLL_ATTEMPTS: Circuit breaker for the IMAP loop. 
# If the server is too slow to deliver the email, the receiver gives up after this many checks.
s1_imap_max_poll_attempts = 60

# S1_BARRIER_TIMEOUT: Synchronization failsafe. 
# Senders will not start until ALL receivers are online. If receivers fail to connect 
# within this timeframe, the orchestrator aborts the test to prevent deadlocks.
s1_barrier_timeout = "90s"

# S1_STAGGER_DELAY_MS: Time (in milliseconds) to pause between spawning each new socket connection.
# Increase this if your target firewall/fail2ban blocks the test due to connection rate limits.
s1_stagger_delay_ms = 0

# S1_STARTUP_JITTER_MAX: Random maximum delay (in seconds) applied to senders before firing their first payload.
# Useful for simulating organic, unsynchronized human traffic.
s1_startup_jitter_max = 0.0

# S1_IMAP_MAX_WAIT_FOR_SENDER: The absolute End-to-End latency limit for a single message pipeline.
s1_imap_max_wait_for_sender = "300s"


# ==============================================================================
# 🔴 SCENARIO 2: Mass Broadcast Fan-out (1-to-N Asymmetric Injection)
# ==============================================================================
# Tests internal MTA queue dynamics and disk I/O limits. 1 Admin emails N Subscribers.

# 🌟 DYNAMIC MULTI-DOMAIN TEMPLATES:
# You can easily test cross-domain routing by setting different domains for the Admin and Subscribers.
s2_admin_email_template = "channel_admin@{domain}"
s2_subscriber_template = "subscriber{id}@{domain}"

# S2_SUBSCRIBERS_COUNT: The breadth of the fan-out constraint. 
# Defines exactly how many recipients are packed into the SMTP `RCPT TO` envelope.
s2_subscribers_count = 2000

# S2_MESSAGES_TO_SEND: How many consecutive broadcast waves the Admin will trigger.
# Total generated emails in MTA backend = (s2_subscribers_count * s2_messages_to_send).
s2_messages_to_send = 10

# S2_MAX_WORKERS: Async concurrency cap for the Phase 2 Delivery Tracking.
# Prevents your local machine from crashing due to running out of File Descriptors (ulimit).
s2_max_workers = 200

# S2_IMAP_STAGGER_DELAY_MS: Milliseconds to wait before initiating the next IMAP inbox tracker.
s2_imap_stagger_delay_ms = 5

# S2_IMAP_MAX_POLL_ATTEMPTS: The number of loops Phase 2 will execute to find the missing broadcast messages.
s2_imap_max_poll_attempts = 150

# S2_SMTP_INJECTION_TIMEOUT: Extended socket timeout specifically allocated for the `DATA` command.
# Uploading a large payload over a congested network to 2000 users requires significant time.
s2_smtp_injection_timeout = "120s"

# S2_SMTP_RCPT_TIMEOUT: Crucial speed constraint for the `RCPT TO` loop.
# Must be kept low (e.g., "2s") so a single bad recipient doesn't stall the entire broadcast injection.
s2_smtp_rcpt_timeout = "2s"
"#;

#[cfg(test)]
mod tests {
    use super::{Config, DEFAULT_TOML_TEMPLATE};

    fn default_config() -> Config {
        toml::from_str(DEFAULT_TOML_TEMPLATE).unwrap()
    }

    #[test]
    fn generated_placeholder_run_id_is_rejected() {
        assert!(default_config().validate().is_err());
    }

    #[test]
    fn valid_fresh_run_id_passes_validation() {
        let mut config = default_config();
        config.benchmark_run_id = "v046-S0-U-s1-low-r1-20260807T120000Z".to_string();
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn invalid_ranges_fail_before_network_activity() {
        let mut config = default_config();
        config.benchmark_run_id = "fresh-run".to_string();
        config.s2_max_workers = 0;
        assert!(config.validate().is_err());

        config.s2_max_workers = 1;
        config.imap_poll_interval_jitter = -1.0;
        assert!(config.validate().is_err());
    }
}
