use rand::Rng;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

use crate::config::Config;
use crate::network::imap::connect_and_login_imap;
use crate::network::smtp::{connect_and_auth_smtp, send_smtp_cmd};
use crate::utils::payload::build_ready_payloads;

pub struct S2MessageMetric {
    pub mail_from: f64,
    pub rcpt_to: f64,
    pub data: f64,
    pub accepted_rcpt: usize,
}

pub struct TrackingResult {
    pub total_delivered: usize,
    pub fully_delivered: usize,
    pub partially_delivered: usize,
    pub zero_delivered: usize,
    pub successful_latencies: Vec<f64>,
    pub delivery_errors: HashMap<String, usize>,
}

pub async fn run_scenario_2(config: Config, payloads: Vec<String>) {
    println!("\n{}", "=".repeat(85));
    println!("🚀 SCENARIO 2: RISEPulse BROADCAST FAN-OUT");
    println!("{}", "=".repeat(85));

    let admin_email = config
        .s2_admin_email_template
        .replace("{domain}", &config.email_domain);
    let tls_config = Arc::new(tokio_rustls::TlsConnector::from(
        crate::network::tls::create_tls_config(&config),
    ));
    let server_name = rustls::ServerName::try_from(config.target_host.as_str()).unwrap();
    let payloads_arc = Arc::new(payloads);

    let initial_counts = fetch_baselines(&config, tls_config.clone(), server_name.clone()).await;

    let (message_metrics, rcpt_errors, global_e2e_start) = execute_broadcast_injection(
        &config,
        tls_config.clone(),
        server_name.clone(),
        &admin_email,
        payloads_arc,
    )
    .await;

    let mut s2_report_buffer = String::new();

    print_phase1_report(
        config.s2_subscribers_count,
        &message_metrics,
        &rcpt_errors,
        &mut s2_report_buffer,
    );

    let tracking_result = track_delivery_queues(
        &config,
        tls_config,
        server_name,
        initial_counts,
        global_e2e_start,
    )
    .await;

    print_phase2_report(
        &config,
        config.s2_subscribers_count,
        tracking_result,
        &mut s2_report_buffer,
    );

    let _ = std::fs::create_dir_all("results");
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let filepath = format!("results/RISEPulse_Scenario2_{}.txt", timestamp);
    if let Ok(_) = std::fs::write(&filepath, s2_report_buffer) {
        println!(
            "\n💾 [RISElabs Archive]: Broadcast report successfully saved to -> {}",
            filepath
        );
    }
}

async fn fetch_baselines(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::ServerName,
) -> HashMap<usize, usize> {
    println!(
        "🔥 Initiating Payload Avalanche: Injecting {} broadcasts...",
        cfg.s2_messages_to_send
    );

    let mut initial_counts = HashMap::with_capacity(cfg.s2_subscribers_count);
    let (tx, mut rx) = mpsc::channel(cfg.mpsc_channel_capacity);
    let sem = Arc::new(Semaphore::new(cfg.s2_max_workers));
    let mut join_set = JoinSet::new();

    for id in 1..=cfg.s2_subscribers_count {
        let c = cfg.clone();
        let t = tx.clone();
        let s = sem.clone();
        let tls = tls_conn.clone();
        let sn = s_name.clone();

        join_set.spawn(async move {
            let _permit = s.acquire().await.unwrap();
            let sub_email = c
                .s2_subscriber_template
                .replace("{id}", &id.to_string())
                .replace("{domain}", &c.email_domain);
            let mut count = 0;

            if let Ok(mut session) = connect_and_login_imap(&c, tls, sn, &sub_email).await {
                if let Ok(Ok(res)) = timeout(
                    c.global_socket_timeout,
                    session.search(&c.imap_search_criteria),
                )
                .await
                {
                    count = res.len();
                }
                let _ = session.logout().await;
            }
            let _ = t.send((id, count)).await;
        });
    }

    drop(tx);
    while let Some((id, count)) = rx.recv().await {
        initial_counts.insert(id, count);
    }
    while join_set.join_next().await.is_some() {}

    println!("✅ Baselines fetched for all active mailboxes.");
    initial_counts
}

async fn execute_broadcast_injection(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::ServerName,
    admin_email: &str,
    payloads: Arc<Vec<String>>,
) -> (Vec<S2MessageMetric>, HashMap<String, usize>, Instant) {
    let mut message_metrics = Vec::with_capacity(cfg.s2_messages_to_send);
    let mut rcpt_errors = HashMap::new();

    let ready_payloads = build_ready_payloads(
        &payloads,
        &cfg.base_sender_template,
        admin_email,
        cfg.s2_messages_to_send,
    );

    println!(
        "🔥 Initiating Payload Avalanche: Injecting {} massive broadcasts...",
        cfg.s2_messages_to_send
    );

    let mut reader = match connect_and_auth_smtp(cfg, tls_conn, s_name, admin_email).await {
        Ok(r) => r,
        Err(e) => {
            println!(
                "❌ CRITICAL ERROR: Failed to setup Admin SMTP connection: {}",
                e
            );
            return (message_metrics, rcpt_errors, Instant::now());
        }
    };

    for (msg_idx, payload) in ready_payloads.into_iter().enumerate() {
        let mut m_metric = S2MessageMetric {
            mail_from: 0.0,
            rcpt_to: 0.0,
            data: 0.0,
            accepted_rcpt: 0,
        };
        let mut injection_failed = false;

        let t0 = Instant::now();
        match send_smtp_cmd(
            cfg,
            cfg.global_socket_timeout,
            &mut reader,
            &format!("MAIL FROM:<{}>", admin_email),
        )
        .await
        {
            Ok(res) if res.starts_with("250") => m_metric.mail_from = t0.elapsed().as_secs_f64(),
            _ => injection_failed = true,
        }

        if !injection_failed {
            let t0 = Instant::now();
            for i in 1..=cfg.s2_subscribers_count {
                let sub_email = cfg
                    .s2_subscriber_template
                    .replace("{id}", &i.to_string())
                    .replace("{domain}", &cfg.email_domain);
                if let Ok(res) = send_smtp_cmd(
                    cfg,
                    cfg.s2_smtp_rcpt_timeout,
                    &mut reader,
                    &format!("RCPT TO:<{}>", sub_email),
                )
                .await
                {
                    if res.starts_with("250") || res.starts_with("251") {
                        m_metric.accepted_rcpt += 1;
                    } else {
                        *rcpt_errors.entry(res.trim().to_string()).or_insert(0) += 1;
                    }
                }
            }
            m_metric.rcpt_to = t0.elapsed().as_secs_f64();
        }

        if !injection_failed && m_metric.accepted_rcpt > 0 {
            let t0 = Instant::now();
            if let Ok(res) =
                send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, "DATA").await
            {
                if res.starts_with("354") {
                    let _ = send_smtp_cmd(
                        cfg,
                        cfg.s2_smtp_injection_timeout,
                        &mut reader,
                        &format!("{}\r\n.", payload),
                    )
                    .await;
                    m_metric.data = t0.elapsed().as_secs_f64();
                }
            }
        }

        message_metrics.push(m_metric);
        println!(
            "   -> Broadcast #{}/{} injected completely.",
            msg_idx + 1,
            cfg.s2_messages_to_send
        );

        if injection_failed {
            break;
        }
    }

    let _ = send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, "QUIT").await;

    (message_metrics, rcpt_errors, Instant::now())
}

async fn track_delivery_queues(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::ServerName,
    initial_counts: HashMap<usize, usize>,
    global_e2e_start: Instant,
) -> TrackingResult {
    println!(
        "\n📡 PHASE 2: TRACKING DELIVERY STATE (Monitoring {} Inboxes)...",
        cfg.s2_subscribers_count
    );

    let (tx, mut rx) = mpsc::channel(cfg.mpsc_channel_capacity);
    let sem = Arc::new(Semaphore::new(cfg.s2_max_workers));
    let mut tracking_set = JoinSet::new();

    for id in 1..=cfg.s2_subscribers_count {
        let c = cfg.clone();
        let t = tx.clone();
        let s = sem.clone();
        let tls = tls_conn.clone();
        let sn = s_name.clone();
        let init_count = *initial_counts.get(&id).unwrap_or(&0);

        tracking_set.spawn(async move {
            let _permit = s.acquire().await.unwrap();
            let mut highest_received = 0;
            let mut err_msg: Option<String> = None;
            let mut latency = 0.0;

            let sub_email = c
                .s2_subscriber_template
                .replace("{id}", &id.to_string())
                .replace("{domain}", &c.email_domain);

            if c.s2_imap_stagger_delay_ms > 0 {
                sleep(Duration::from_millis(
                    c.s2_imap_stagger_delay_ms * (id as u64),
                ))
                .await;
            }

            let mut session = match connect_and_login_imap(&c, tls, sn, &sub_email).await {
                Ok(s) => s,
                Err(e) => {
                    let _ = t.send((id, 0, Some(e), 0.0)).await;
                    return;
                }
            };

            let mut attempts = 0;
            while attempts < c.s2_imap_max_poll_attempts {
                let jitter = rand::thread_rng().gen_range(0.0..c.imap_poll_interval_jitter);
                sleep(c.imap_poll_interval_base + Duration::from_secs_f64(jitter)).await;

                if let Ok(Ok(res)) = timeout(
                    c.global_socket_timeout,
                    session.search(&c.imap_search_criteria),
                )
                .await
                {
                    highest_received = res.len().saturating_sub(init_count);
                    if highest_received >= c.s2_messages_to_send {
                        latency = global_e2e_start.elapsed().as_secs_f64();
                        break;
                    }
                }
                attempts += 1;
            }

            if highest_received < c.s2_messages_to_send {
                err_msg = Some(format!(
                    "Timeout: {}/{}",
                    highest_received, c.s2_messages_to_send
                ));
            }

            let _ = session.logout().await;
            let _ = t.send((id, highest_received, err_msg, latency)).await;
        });
    }

    drop(tx);

    let mut result = TrackingResult {
        total_delivered: 0,
        fully_delivered: 0,
        partially_delivered: 0,
        zero_delivered: 0,
        successful_latencies: Vec::new(),
        delivery_errors: HashMap::new(),
    };

    while let Some((_, recv, err, lat)) = rx.recv().await {
        result.total_delivered += recv;
        if recv == cfg.s2_messages_to_send {
            result.fully_delivered += 1;
            result.successful_latencies.push(lat);
        } else if recv > 0 {
            result.partially_delivered += 1;
            if let Some(e) = err {
                *result.delivery_errors.entry(e).or_insert(0) += 1;
            }
        } else {
            result.zero_delivered += 1;
            if let Some(e) = err {
                *result.delivery_errors.entry(e).or_insert(0) += 1;
            }
        }
    }

    while tracking_set.join_next().await.is_some() {}
    result
}

fn print_phase1_report(
    total_subs: usize,
    message_metrics: &[S2MessageMetric],
    rcpt_errors: &HashMap<String, usize>,
    buffer: &mut String,
) {
    macro_rules! emit {
        ($($arg:tt)*) => {
            let line = format!($($arg)*);
            println!("{}", line);
            buffer.push_str(&line);
            buffer.push('\n');
        }
    }

    emit!("\n{}", "=".repeat(95));
    emit!(" 📡 PHASE 1: INJECTION DEGRADATION & STATE MACHINE HEALTH");
    emit!("{}", "=".repeat(95));
    let rcpt_header = format!("RCPT TO ({})", total_subs);
    emit!(
        "| {:<7} | {:>14} | {:>18} | {:>14} | {:>12} |",
        "SEQ ID",
        "ENV-SENDER(s)",
        rcpt_header,
        "PAYLOAD(s)",
        "ACK RATE"
    );
    emit!("{}", "-".repeat(95));

    for (idx, m) in message_metrics.iter().enumerate() {
        emit!(
            "| {:<7} | {:>14.3} | {:>18.3} | {:>14.3} | {:>12} |",
            idx + 1,
            m.mail_from,
            m.rcpt_to,
            m.data,
            m.accepted_rcpt
        );
    }

    if !rcpt_errors.is_empty() {
        emit!("\n{}", "=".repeat(95));
        emit!(" 🚨 PROTOCOL REJECTION FORENSICS (SMTP Gateway)");
        emit!("{}", "=".repeat(95));
        for (err, cnt) in rcpt_errors {
            emit!(
                "   [GATEWAY FAULT] Occurrences: {:<5} | Reason: {}",
                cnt,
                err
            );
        }
    }
}

fn print_phase2_report(cfg: &Config, total_subs: usize, res: TrackingResult, buffer: &mut String) {
    macro_rules! emit {
        ($($arg:tt)*) => {
            let line = format!($($arg)*);
            println!("{}", line);
            buffer.push_str(&line);
            buffer.push('\n');
        }
    }

    emit!("\n{}", "=".repeat(95));
    emit!(" 📡 PHASE 2: FAN-OUT QUEUE DYNAMICS & ASYNC DELIVERY PIPELINE");
    emit!("{}", "=".repeat(95));

    if res.successful_latencies.is_empty() {
        emit!(
            " [CRITICAL ERROR] Zero subscribers achieved full delivery. Unable to compute latency percentiles."
        );
    } else {
        let mut sorted_l = res.successful_latencies.clone();
        sorted_l.sort_by(|a, b| a.partial_cmp(b).unwrap());

        let min_l = sorted_l.first().unwrap();
        let max_l = sorted_l.last().unwrap();
        let avg_l = sorted_l.iter().sum::<f64>() / sorted_l.len() as f64;

        let p50_idx = (sorted_l.len() as f64 * 0.50) as usize;
        let p50_l = sorted_l[p50_idx.min(sorted_l.len().saturating_sub(1))];

        let p95_idx = (sorted_l.len() as f64 * 0.95) as usize;
        let p95_l = sorted_l[p95_idx.min(sorted_l.len().saturating_sub(1))];

        emit!(
            "| {:<18} | {:>10} | {:<55} |",
            "METRIC",
            "LATENCY",
            "SYSTEMATIC IMPLICATION"
        );
        emit!("{}", "-".repeat(95));
        emit!(
            "| {:<18} | {:>9.3}s | Absolute minimum time for full N-message delivery.",
            "Minimum Latency",
            min_l
        );
        emit!(
            "| {:<18} | {:>9.3}s | Mean queue processing latency across complete deliveries.",
            "Average Latency",
            avg_l
        );
        emit!(
            "| {:<18} | {:>9.3}s | Median (P50): 50% of subscribers synced faster than this.",
            "50th Pctl (P50)",
            p50_l
        );
        emit!(
            "| {:<18} | {:>9.3}s | Tail (P95): 95% of subscribers synced faster than this.",
            "95th Pctl (P95)",
            p95_l
        );
        emit!(
            "| {:<18} | {:>9.3}s | Absolute maximum latency observed (Bottleneck limit).",
            "Maximum Latency",
            max_l
        );
    }

    emit!("\n{}", "=".repeat(95));
    emit!(" 🎯 SYSTEM YIELD & GLOBAL RELIABILITY FORENSICS");
    emit!("{}", "=".repeat(95));
    let expected = total_subs * cfg.s2_messages_to_send;
    let deliv_rate = if expected > 0 {
        (res.total_delivered as f64 / expected as f64) * 100.0
    } else {
        0.0
    };

    emit!(
        " Expected Global Deliveries : {} discrete transactions",
        expected
    );
    emit!(
        " Acknowledged Deliveries    : {} transactions ({:.2}%)",
        res.total_delivered,
        deliv_rate
    );
    emit!("{}", "-".repeat(95));

    let full_str = format!("({}/{})", cfg.s2_messages_to_send, cfg.s2_messages_to_send);
    emit!(
        " [OPTIMAL]  Absolute Delivery {:<7} : {}",
        full_str,
        res.fully_delivered
    );
    emit!(
        " [WARNING]  Partial Delivery          : {}",
        res.partially_delivered
    );
    emit!(
        " [CRITICAL] Delivery Failure          : {}",
        res.zero_delivered
    );

    if !res.delivery_errors.is_empty() {
        emit!("\n{}", "=".repeat(95));
        emit!(" 🚨 QUEUE BACKPRESSURE & CONNECTION DROPS (IMAP Forensics)");
        emit!("{}", "=".repeat(95));
        for (err, count) in &res.delivery_errors {
            emit!(
                "   [SUBSYSTEM FAULT] Affected nodes: {:<5} | Reason: {}",
                count,
                err
            );
        }
    }

    emit!("\n{}", "=".repeat(95));
    emit!(" 📌 TERMINOLOGY REFERENCE & METRICS GUIDE:");
    emit!(
        "  • INJECTION DEGRADATION : Measures how the SMTP gateway slows down as the RCPT TO list grows."
    );
    emit!(
        "  • FAN-OUT QUEUE DYNAMICS: Measures the internal MTA processing speed to duplicate and route messages."
    );
    emit!(
        "  • P95 (Tail Latency)    : Indicates the worst-case scenario for queue congestion and disk I/O limits."
    );
    emit!(
        "  • BACKPRESSURE          : Occurs when IMAP delivery workers cannot keep up with SMTP ingress speed."
    );
    emit!("{}", "=".repeat(95));
}
