use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Barrier, mpsc};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

use crate::config::Config;
use crate::metrics::{
    MetricMessage, MetricRow, MetricStage, MetricSummary, spawn_metrics_collector,
};
use crate::network::imap::{connect_and_login_imap, reconcile_run_delivery};
use crate::network::smtp::{connect_and_auth_smtp, is_smtp_success, send_smtp_cmd};
use crate::utils::fs::publish_report_bundle;
use crate::utils::payload::{build_ready_payloads, deterministic_jitter, imap_run_search_criteria};

#[derive(Serialize)]
struct Scenario1JsonReport {
    schema_version: u32,
    run_id: String,
    scenario: &'static str,
    target_host: String,
    smtp_port: u16,
    imap_port: u16,
    email_domain: String,
    tls_certificate_verification: bool,
    pairs: usize,
    messages_per_pair: usize,
    payload_pool_count: usize,
    socket_timeout_seconds: f64,
    observer_timeout_seconds: f64,
    stagger_delay_ms: u64,
    startup_jitter_max_seconds: f64,
    random_seed: u64,
    expected_messages: usize,
    smtp_accepted_messages: usize,
    unique_expected_sequences_observed: usize,
    smtp_acceptance_rate_percent: f64,
    delivery_rate_percent: f64,
    measured_duration_seconds: f64,
    smtp_messages_per_second: f64,
    verified_deliveries_per_second: f64,
    stages: BTreeMap<String, MetricSummary>,
    errors: BTreeMap<String, usize>,
}

pub async fn run_scenario_1(config: Config, payloads: Vec<String>) -> Result<(), String> {
    println!("\n{}", "=".repeat(95));
    println!("🚀 SCENARIO 1: RISEPulse DECOUPLED P2P BENCHMARK");
    println!("{}", "=".repeat(95));

    let pairs = config.s1_pairs_count;
    let barrier = Arc::new(Barrier::new(pairs + 1));
    let (ready_tx, mut ready_rx) = mpsc::channel::<Result<(), String>>(pairs);

    let (tx, rx) = mpsc::channel::<MetricMessage>(config.mpsc_channel_capacity);

    let metrics_handle = spawn_metrics_collector(rx, Arc::new(config.clone()));

    let tls_config = Arc::new(tokio_rustls::TlsConnector::from(
        crate::network::tls::create_tls_config(&config),
    ));
    let server_name = rustls::pki_types::ServerName::try_from(config.target_host.clone())
        .map_err(|_| "target_host is not a valid TLS server name".to_string())?;
    let payload_pool_count = payloads.len();
    let payloads_arc = Arc::new(payloads);

    let mut join_set = JoinSet::new();

    println!("⏳ Starting IMAP Receivers and waiting for connections...");
    for i in 1..=pairs {
        join_set.spawn(imap_receiver_task(
            i,
            config.clone(),
            tx.clone(),
            tls_config.clone(),
            server_name.clone(),
            barrier.clone(),
            ready_tx.clone(),
        ));
    }
    drop(ready_tx);

    let readiness = timeout(config.s1_barrier_timeout, async {
        let mut ready_count = 0;
        let mut setup_errors = Vec::new();
        for _ in 0..pairs {
            match ready_rx.recv().await {
                Some(Ok(())) => ready_count += 1,
                Some(Err(error)) => setup_errors.push(error),
                None => {
                    setup_errors.push("receiver readiness channel closed early".to_string());
                    break;
                }
            }
        }
        (ready_count, setup_errors)
    })
    .await;

    let (ready_count, setup_errors) = match readiness {
        Ok(result) => result,
        Err(_) => {
            join_set.abort_all();
            return Err("timed out waiting for IMAP receiver readiness".to_string());
        }
    };

    if ready_count != pairs || !setup_errors.is_empty() {
        let error = format!(
            "only {ready_count}/{pairs} IMAP receivers became ready; errors: {}",
            setup_errors
                .into_iter()
                .take(5)
                .collect::<Vec<_>>()
                .join(" | ")
        );
        eprintln!("❌ INVALID RUN: {error}");
        join_set.abort_all();
        return Err(error);
    }

    if timeout(config.s1_barrier_timeout, barrier.wait())
        .await
        .is_err()
    {
        return Err("orchestrator timed out waiting for IMAP receivers".to_string());
    }

    println!("✅ All IMAP receivers connected and waiting behind the barrier...");
    println!("🔥 Starting SMTP Senders...");

    // Start before spawning sender tasks so task scheduling and the first SMTP
    // operations cannot occur outside the measured interval.
    let global_start_time = Instant::now();
    for i in 1..=pairs {
        join_set.spawn(smtp_sender_task(
            i,
            config.clone(),
            tx.clone(),
            tls_config.clone(),
            server_name.clone(),
            payloads_arc.clone(),
        ));
    }

    let mut worker_failures = Vec::new();
    while let Some(result) = join_set.join_next().await {
        if let Err(error) = result {
            worker_failures.push(error.to_string());
        }
    }
    drop(tx);

    if !worker_failures.is_empty() {
        return Err(format!(
            "worker task failures: {}",
            worker_failures.join(" | ")
        ));
    }

    let (metrics_map, err_counts, total_sent, total_delivered) = metrics_handle
        .await
        .map_err(|error| format!("metrics collector task failed: {error}"))?;
    let global_duration = global_start_time.elapsed().as_secs_f64();

    print_report(
        &config,
        payload_pool_count,
        global_duration,
        metrics_map,
        err_counts,
        total_sent,
        total_delivered,
    )
}

async fn imap_receiver_task(
    i: usize,
    cfg: Config,
    t_chan: mpsc::Sender<MetricMessage>,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::pki_types::ServerName<'static>,
    b: Arc<Barrier>,
    ready: mpsc::Sender<Result<(), String>>,
) {
    let rec_id = i + cfg.s1_receiver_offset;
    let receiver_email = cfg
        .s1_receiver_template
        .replace("{id}", &rec_id.to_string())
        .replace("{domain}", &cfg.email_domain);

    if cfg.s1_stagger_delay_ms > 0 {
        sleep(Duration::from_millis(i as u64 * cfg.s1_stagger_delay_ms)).await;
    }

    let run_search = match imap_run_search_criteria(&cfg.benchmark_run_id) {
        Ok(search) => search,
        Err(error) => {
            let _ = ready.send(Err(error.clone())).await;
            let _ = t_chan.send(MetricMessage::RecordError(error)).await;
            return;
        }
    };

    let setup_start = Instant::now();
    let mut session_opt =
        match connect_and_login_imap(&cfg, tls_conn, s_name, &receiver_email).await {
            Ok(mut session) => {
                let _ = t_chan
                    .send(MetricMessage::Record(
                        MetricStage::ImapConnect,
                        setup_start.elapsed(),
                    ))
                    .await;

                let search_start = Instant::now();
                match timeout(cfg.global_socket_timeout, session.search(&run_search)).await {
                    Ok(Ok(ids)) if ids.is_empty() => {
                        let _ = t_chan
                            .send(MetricMessage::Record(
                                MetricStage::ImapDbQuery,
                                search_start.elapsed(),
                            ))
                            .await;
                        let _ = ready.send(Ok(())).await;
                        Some(session)
                    }
                    Ok(Ok(ids)) => {
                        let error = format!(
                            "{receiver_email}: benchmark_run_id '{}' already matches {} message(s)",
                            cfg.benchmark_run_id,
                            ids.len()
                        );
                        let _ = ready.send(Err(error.clone())).await;
                        let _ = t_chan.send(MetricMessage::RecordError(error)).await;
                        None
                    }
                    Ok(Err(error)) => {
                        let error = format!("{receiver_email}: IMAP SEARCH failed: {error}");
                        let _ = ready.send(Err(error.clone())).await;
                        let _ = t_chan.send(MetricMessage::RecordError(error)).await;
                        None
                    }
                    Err(_) => {
                        let error = format!("{receiver_email}: IMAP SEARCH timed out");
                        let _ = ready.send(Err(error.clone())).await;
                        let _ = t_chan.send(MetricMessage::RecordError(error)).await;
                        None
                    }
                }
            }
            Err(error) => {
                let error = format!("{receiver_email}: {error}");
                let _ = ready.send(Err(error.clone())).await;
                let _ = t_chan.send(MetricMessage::RecordError(error)).await;
                None
            }
        };

    if session_opt.is_none() {
        return;
    }

    if timeout(cfg.s1_barrier_timeout, b.wait()).await.is_err() {
        let _ = t_chan
            .send(MetricMessage::RecordError(
                "Barrier Timeout (Deadlock Prevented)".into(),
            ))
            .await;
        return;
    }

    let mut actual_received = 0;
    let mut delivery_complete = false;
    let mut last_reconciliation_error: Option<String> = None;
    let expected = cfg.s1_msgs_per_user;
    let polling_start = Instant::now();
    let mut poll_attempts = 0;

    while !delivery_complete && poll_attempts < cfg.s1_imap_max_poll_attempts {
        if polling_start.elapsed() >= cfg.s1_imap_max_wait_for_sender {
            let _ = t_chan
                .send(MetricMessage::RecordError(format!(
                    "IMAP Polling Timeout: Received {}/{}",
                    actual_received, cfg.s1_msgs_per_user
                )))
                .await;
            break;
        }

        if let Some(ref mut session) = session_opt {
            let search_start = Instant::now();
            match timeout(cfg.global_socket_timeout, session.search(&run_search)).await {
                Ok(Ok(ids)) => {
                    let _ = t_chan
                        .send(MetricMessage::Record(
                            MetricStage::ImapDbQuery,
                            search_start.elapsed(),
                        ))
                        .await;
                    match timeout(
                        cfg.global_socket_timeout,
                        reconcile_run_delivery(session, &cfg.benchmark_run_id, expected, &ids),
                    )
                    .await
                    {
                        Ok(Ok(reconciliation)) => {
                            actual_received = expected - reconciliation.missing_sequences.len();
                            if reconciliation.is_complete() {
                                delivery_complete = true;
                                last_reconciliation_error = None;
                                break;
                            }
                            last_reconciliation_error = Some(format!(
                                "missing={:?} duplicates={:?} unexpected={:?} malformed={}",
                                reconciliation.missing_sequences,
                                reconciliation.duplicate_sequences,
                                reconciliation.unexpected_sequences,
                                reconciliation.malformed_headers
                            ));
                        }
                        Ok(Err(error)) => {
                            let _ = t_chan
                                .send(MetricMessage::RecordError(format!(
                                    "IMAP reconciliation failed: {error}"
                                )))
                                .await;
                        }
                        Err(_) => {
                            let _ = t_chan
                                .send(MetricMessage::RecordError(
                                    "IMAP reconciliation timed out".into(),
                                ))
                                .await;
                        }
                    }
                }
                Ok(Err(error)) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError(format!(
                            "IMAP Search Error: {error}"
                        )))
                        .await;
                }
                Err(_) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError("IMAP Search Timeout".into()))
                        .await;
                }
            }
        }

        let session = match session_opt.take() {
            Some(session) => session,
            None => break,
        };

        let time_left = cfg
            .s1_imap_max_wait_for_sender
            .saturating_sub(polling_start.elapsed());
        let idle_window = cfg.imap_poll_interval_base.min(time_left);

        let idle_result = async {
            let mut idle = session.idle();
            idle.init().await?;
            let (idle_wait, _) = idle.wait();

            match timeout(idle_window, idle_wait).await {
                Ok(Ok(_)) | Err(_) => idle.done().await,
                Ok(Err(error)) => Err(error),
            }
        }
        .await;

        match idle_result {
            Ok(s) => session_opt = Some(s),
            Err(e) => {
                let _ = t_chan
                    .send(MetricMessage::RecordError(format!(
                        "IMAP IDLE Error: {}",
                        e
                    )))
                    .await;
                break;
            }
        }

        if let Some(ref mut session) = session_opt {
            let search_start = Instant::now();
            if let Ok(Ok(ids)) =
                timeout(cfg.global_socket_timeout, session.search(&run_search)).await
            {
                let _ = t_chan
                    .send(MetricMessage::Record(
                        MetricStage::ImapDbQuery,
                        search_start.elapsed(),
                    ))
                    .await;
                match timeout(
                    cfg.global_socket_timeout,
                    reconcile_run_delivery(session, &cfg.benchmark_run_id, expected, &ids),
                )
                .await
                {
                    Ok(Ok(reconciliation)) => {
                        actual_received = expected - reconciliation.missing_sequences.len();
                        if reconciliation.is_complete() {
                            delivery_complete = true;
                            last_reconciliation_error = None;
                            break;
                        }
                        last_reconciliation_error = Some(format!(
                            "missing={:?} duplicates={:?} unexpected={:?} malformed={}",
                            reconciliation.missing_sequences,
                            reconciliation.duplicate_sequences,
                            reconciliation.unexpected_sequences,
                            reconciliation.malformed_headers
                        ));
                    }
                    Ok(Err(error)) => {
                        let _ = t_chan
                            .send(MetricMessage::RecordError(format!(
                                "IMAP reconciliation failed: {error}"
                            )))
                            .await;
                    }
                    Err(_) => {
                        let _ = t_chan
                            .send(MetricMessage::RecordError(
                                "IMAP reconciliation timed out".into(),
                            ))
                            .await;
                    }
                }
            }
        }
        poll_attempts += 1;
    }

    if !delivery_complete {
        let detail = last_reconciliation_error
            .unwrap_or_else(|| "no successful reconciliation was observed".to_string());
        let _ = t_chan
            .send(MetricMessage::RecordError(format!(
                "IMAP reconciliation incomplete after {poll_attempts} attempts: unique expected sequences {actual_received}/{}; {detail}",
                cfg.s1_msgs_per_user,
            )))
            .await;
    }

    if let Some(mut session) = session_opt {
        let logout_start = Instant::now();
        let _ = timeout(cfg.global_socket_timeout, session.logout()).await;
        let _ = t_chan
            .send(MetricMessage::Record(
                MetricStage::ImapLogout,
                logout_start.elapsed(),
            ))
            .await;
    }

    let _ = t_chan
        .send(MetricMessage::IncrementDelivered(actual_received))
        .await;
}

async fn smtp_sender_task(
    i: usize,
    cfg: Config,
    t_chan: mpsc::Sender<MetricMessage>,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::pki_types::ServerName<'static>,
    pls: Arc<Vec<String>>,
) {
    let sender_email = cfg
        .s1_sender_template
        .replace("{id}", &i.to_string())
        .replace("{domain}", &cfg.email_domain);
    let target_email = cfg
        .s1_receiver_template
        .replace("{id}", &(i + cfg.s1_receiver_offset).to_string())
        .replace("{domain}", &cfg.email_domain);

    let ready_payloads = match build_ready_payloads(
        &pls,
        &cfg.base_sender_template,
        &sender_email,
        cfg.s1_msgs_per_user,
        &cfg.benchmark_run_id,
        cfg.random_seed ^ i as u64,
    ) {
        Ok(payloads) => payloads,
        Err(error) => {
            let _ = t_chan.send(MetricMessage::RecordError(error)).await;
            return;
        }
    };

    if cfg.s1_stagger_delay_ms > 0 {
        sleep(Duration::from_millis(i as u64 * cfg.s1_stagger_delay_ms)).await;
    }
    if cfg.s1_startup_jitter_max > 0.0 {
        let jitter_time =
            deterministic_jitter(cfg.random_seed, i as u64, 0, cfg.s1_startup_jitter_max);
        sleep(Duration::from_secs_f64(jitter_time)).await;
    }

    let connect_start = Instant::now();
    let mut reader = match connect_and_auth_smtp(&cfg, tls_conn, s_name, &sender_email).await {
        Ok(r) => {
            let _ = t_chan
                .send(MetricMessage::Record(
                    MetricStage::SmtpConnect,
                    connect_start.elapsed(),
                ))
                .await;
            r
        }
        Err(e) => {
            let _ = t_chan.send(MetricMessage::RecordError(e)).await;
            return;
        }
    };

    let mut success = 0;

    for payload in ready_payloads {
        let send_start = Instant::now();
        let mut msg_failed = false;

        match send_smtp_cmd(
            &cfg,
            cfg.global_socket_timeout,
            &mut reader,
            &format!("MAIL FROM:<{}>", sender_email),
        )
        .await
        {
            Ok(res) if is_smtp_success(&res, &["250"]) => {}
            Ok(res) => {
                let _ = t_chan
                    .send(MetricMessage::RecordError(format!(
                        "SMTP MailFrom Rejected: {}",
                        res.trim()
                    )))
                    .await;
                msg_failed = true;
            }
            Err(e) => {
                let _ = t_chan
                    .send(MetricMessage::RecordError(format!(
                        "SMTP MailFrom Error: {}",
                        e
                    )))
                    .await;
                msg_failed = true;
            }
        }

        if !msg_failed {
            match send_smtp_cmd(
                &cfg,
                cfg.global_socket_timeout,
                &mut reader,
                &format!("RCPT TO:<{}>", target_email),
            )
            .await
            {
                Ok(res) if is_smtp_success(&res, &["250", "251"]) => {}
                Ok(res) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError(format!(
                            "SMTP RcptTo Rejected: {}",
                            res.trim()
                        )))
                        .await;
                    msg_failed = true;
                }
                Err(e) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError(format!(
                            "SMTP RcptTo Error: {}",
                            e
                        )))
                        .await;
                    msg_failed = true;
                }
            }
        }

        if !msg_failed {
            match send_smtp_cmd(&cfg, cfg.global_socket_timeout, &mut reader, "DATA").await {
                Ok(res) if is_smtp_success(&res, &["354"]) => {}
                Ok(res) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError(format!(
                            "SMTP Data Rejected: {}",
                            res.trim()
                        )))
                        .await;
                    msg_failed = true;
                }
                Err(e) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError(format!(
                            "SMTP Data Error: {}",
                            e
                        )))
                        .await;
                    msg_failed = true;
                }
            }
        }

        if !msg_failed {
            match send_smtp_cmd(
                &cfg,
                cfg.global_socket_timeout,
                &mut reader,
                &format!("{}\r\n.", payload),
            )
            .await
            {
                Ok(res) if is_smtp_success(&res, &["250"]) => {
                    let _ = t_chan
                        .send(MetricMessage::Record(
                            MetricStage::SmtpPayload,
                            send_start.elapsed(),
                        ))
                        .await;
                    success += 1;
                }
                Ok(res) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError(format!(
                            "SMTP Payload Rejected: {}",
                            res.trim()
                        )))
                        .await;
                    msg_failed = true;
                }
                Err(e) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError(format!(
                            "SMTP Payload Error: {}",
                            e
                        )))
                        .await;
                    msg_failed = true;
                }
            }
        }

        if msg_failed {
            break;
        }
    }

    let _ = t_chan.send(MetricMessage::IncrementSent(success)).await;

    if success == cfg.s1_msgs_per_user {
        let quit_start = Instant::now();
        let _ = send_smtp_cmd(&cfg, cfg.global_socket_timeout, &mut reader, "QUIT").await;
        let _ = t_chan
            .send(MetricMessage::Record(
                MetricStage::SmtpQuit,
                quit_start.elapsed(),
            ))
            .await;
    }
}

pub fn print_report(
    config: &Config,
    payload_pool_count: usize,
    global_duration: f64,
    mut metrics_map: HashMap<MetricStage, MetricRow>,
    err_counts: HashMap<String, usize>,
    total_sent: usize,
    total_delivered: usize,
) -> Result<(), String> {
    let expected_msgs = config.s1_pairs_count * config.s1_msgs_per_user;
    let json_stages: BTreeMap<String, MetricSummary> = metrics_map
        .iter_mut()
        .map(|(stage, row)| (format!("{stage:?}"), row.summary()))
        .collect();
    let json_errors: BTreeMap<String, usize> = err_counts.clone().into_iter().collect();

    let mut report_buffer = String::new();

    macro_rules! emit {
        ($($arg:tt)*) => {
            let line = format!($($arg)*);
            println!("{}", line);
            report_buffer.push_str(&line);
            report_buffer.push('\n');
        }
    }

    emit!("\n{}", "=".repeat(95));
    emit!(" 📊 LATENCY DISTRIBUTION & PROTOCOL METRICS");
    emit!("{}", "=".repeat(95));
    emit!(
        "| {:<18} | {:<6} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} |",
        "TRANSACTION STAGE",
        "COUNT",
        "AVG(ms)",
        "MIN(ms)",
        "MAX(ms)",
        "P50(ms)",
        "P95(ms)",
        "P99(ms)"
    );
    emit!("{}", "-".repeat(95));

    macro_rules! print_row {
        ($name:expr, $stage:expr) => {
            if let Some(row) = metrics_map.get_mut(&$stage) {
                if row.count > 0 {
                    let avg = (row.total_duration.as_secs_f64() / row.count as f64) * 1000.0;
                    let min = row.min.as_secs_f64() * 1000.0;
                    let max = row.max.as_secs_f64() * 1000.0;
                    let p50 = row.p50_latency().as_secs_f64() * 1000.0;
                    let p95 = row.p95_latency().as_secs_f64() * 1000.0;
                    let p99 = row.p99_latency().as_secs_f64() * 1000.0;
                    emit!(
                        "| {:<18} | {:<6} | {:>8.2} | {:>8.2} | {:>8.2} | {:>8.2} | {:>8.2} | {:>8.2} |",
                        $name,
                        row.count,
                        avg,
                        min,
                        max,
                        p50,
                        p95,
                        p99
                    );
                } else {
                    emit!(
                        "| {:<18} | {:<6} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} |",
                        $name,
                        "0",
                        "-",
                        "-",
                        "-",
                        "-",
                        "-",
                        "-"
                    );
                }
            } else {
                emit!(
                    "| {:<18} | {:<6} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} |",
                    $name,
                    "0",
                    "-",
                    "-",
                    "-",
                    "-",
                    "-",
                    "-"
                );
            }
        };
    }

    print_row!("SMTP Connect", MetricStage::SmtpConnect);
    print_row!("SMTP Payload Inject", MetricStage::SmtpPayload);
    print_row!("SMTP Quit (Teardown)", MetricStage::SmtpQuit);
    emit!("{}", "-".repeat(95));
    print_row!("IMAP Connect", MetricStage::ImapConnect);
    print_row!("IMAP Mailbox Query", MetricStage::ImapDbQuery);
    print_row!("IMAP Logout", MetricStage::ImapLogout);

    emit!("\n{}", "=".repeat(95));
    emit!(" 🎯 PAYLOAD DELIVERY YIELD & RELIABILITY FORENSICS");
    emit!("{}", "=".repeat(95));
    let sent_rate = if expected_msgs > 0 {
        (total_sent as f64 / expected_msgs as f64) * 100.0
    } else {
        0.0
    };
    let deliv_rate = if expected_msgs > 0 {
        (total_delivered as f64 / expected_msgs as f64) * 100.0
    } else {
        0.0
    };

    emit!(
        " SMTP Injection Yield   : {}/{} ({:.2}%) successful payload transmissions.",
        total_sent,
        expected_msgs,
        sent_rate
    );
    emit!(
        " IMAP Retrieval Yield   : {}/{} ({:.2}%) acknowledged peer deliveries.",
        total_delivered,
        expected_msgs,
        deliv_rate
    );

    emit!("\n{}", "=".repeat(95));
    emit!(" ⚙️  SYSTEM THROUGHPUT & RESOURCE EFFICIENCY");
    emit!("{}", "=".repeat(95));
    emit!(" Global Execution Time  : {:.3} seconds", global_duration);

    let safe_duration = if global_duration < 0.001 {
        0.001
    } else {
        global_duration
    };
    emit!(
        " SMTP Egress Velocity   : {:.2} messages/sec",
        total_sent as f64 / safe_duration
    );
    emit!(
        " E2E Network Throughput : {:.2} messages/sec (End-to-End)",
        total_delivered as f64 / safe_duration
    );

    if !err_counts.is_empty() {
        emit!("\n{}", "=".repeat(95));
        emit!(" 🚨 ANOMALY DETECTION & ERROR FORENSICS");
        emit!("{}", "=".repeat(95));
        let mut sorted_errors: Vec<_> = err_counts.iter().collect();
        sorted_errors.sort_by_key(|entry| std::cmp::Reverse(entry.1));
        for (err, count) in sorted_errors {
            emit!(
                "   [CRITICAL] Fault occurrences: {:<4} | Reason: {}",
                count,
                err
            );
        }
    } else {
        emit!(
            "\n ✅ STATUS: Zero execution anomalies detected. Optimal system stability achieved."
        );
    }

    emit!("\n{}", "=".repeat(95));
    emit!(" 📌 TERMINOLOGY REFERENCE & METRICS GUIDE:");
    emit!(
        "  • P50 (Median Latency): 50% of the network transactions completed faster than this value."
    );
    emit!(
        "  • P95 (Tail Latency)  : 95% of transactions were faster than this. Highlights system bottlenecks."
    );
    emit!(
        "  • Egress Velocity     : The absolute rate at which the benchmark injected emails via SMTP."
    );
    emit!(
        "  • E2E Throughput      : The realistic rate at which emails were sent, processed, and received."
    );
    emit!("{}", "=".repeat(95));

    let json_report = Scenario1JsonReport {
        schema_version: 2,
        run_id: config.benchmark_run_id.clone(),
        scenario: "p2p",
        target_host: config.target_host.clone(),
        smtp_port: config.smtp_port,
        imap_port: config.imap_port,
        email_domain: config.email_domain.clone(),
        tls_certificate_verification: config.ssl_verify_cert,
        pairs: config.s1_pairs_count,
        messages_per_pair: config.s1_msgs_per_user,
        payload_pool_count,
        socket_timeout_seconds: config.global_socket_timeout.as_secs_f64(),
        observer_timeout_seconds: config.s1_imap_max_wait_for_sender.as_secs_f64(),
        stagger_delay_ms: config.s1_stagger_delay_ms,
        startup_jitter_max_seconds: config.s1_startup_jitter_max,
        random_seed: config.random_seed,
        expected_messages: expected_msgs,
        smtp_accepted_messages: total_sent,
        unique_expected_sequences_observed: total_delivered,
        smtp_acceptance_rate_percent: sent_rate,
        delivery_rate_percent: deliv_rate,
        measured_duration_seconds: global_duration,
        smtp_messages_per_second: total_sent as f64 / safe_duration,
        verified_deliveries_per_second: total_delivered as f64 / safe_duration,
        stages: json_stages,
        errors: json_errors,
    };
    let json_bytes = serde_json::to_vec_pretty(&json_report)
        .map_err(|error| format!("failed to serialize JSON report: {error}"))?;
    let report_directory = publish_report_bundle(
        std::path::Path::new("results"),
        &config.benchmark_run_id,
        "scenario1.txt",
        report_buffer.as_bytes(),
        "scenario1.json",
        &json_bytes,
    )?;
    println!(
        "\n💾 Report bundle saved to -> {}",
        report_directory.display()
    );

    if total_sent != expected_msgs || total_delivered != expected_msgs || !err_counts.is_empty() {
        return Err(format!(
            "correctness gate failed: expected={expected_msgs} smtp_accepted={total_sent} unique_delivered={total_delivered} error_classes={}",
            err_counts.len()
        ));
    }
    Ok(())
}
