use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

use crate::config::Config;
use crate::network::imap::{connect_and_login_imap, reconcile_run_delivery};
use crate::network::smtp::{connect_and_auth_smtp, is_smtp_success, send_smtp_cmd};
use crate::utils::fs::publish_report_bundle;
use crate::utils::payload::{build_ready_payloads, deterministic_jitter, imap_run_search_criteria};

#[derive(Debug, Clone, Serialize)]
pub struct S2MessageMetric {
    pub mail_from: f64,
    pub rcpt_to: f64,
    pub data: f64,
    pub accepted_rcpt: usize,
    pub message_accepted: bool,
}

#[derive(Debug, Serialize)]
pub struct TrackingResult {
    pub total_delivered: usize,
    pub fully_delivered: usize,
    pub partially_delivered: usize,
    pub zero_delivered: usize,
    pub successful_latencies: Vec<f64>,
    pub delivery_errors: HashMap<String, usize>,
}

#[derive(Debug)]
struct MailboxObservation {
    id: usize,
    unique_expected_sequences: usize,
    reconciliation_complete: bool,
    error: Option<String>,
    latency_seconds: f64,
}

fn apply_mailbox_observation(
    result: &mut TrackingResult,
    expected_per_mailbox: usize,
    observation: MailboxObservation,
) {
    result.total_delivered += observation.unique_expected_sequences;

    if observation.reconciliation_complete {
        result.fully_delivered += 1;
        result
            .successful_latencies
            .push(observation.latency_seconds);
        return;
    }

    if observation.unique_expected_sequences > 0 {
        result.partially_delivered += 1;
    } else {
        result.zero_delivered += 1;
    }

    let error = observation.error.unwrap_or_else(|| {
        format!(
            "Mailbox {} failed reconciliation: unique_expected={}/{}",
            observation.id, observation.unique_expected_sequences, expected_per_mailbox
        )
    });
    *result.delivery_errors.entry(error).or_insert(0) += 1;
}

#[derive(Debug, Default, Serialize)]
struct QuantileSummary {
    count: usize,
    minimum: f64,
    average: f64,
    maximum: f64,
    p50: f64,
    p95: f64,
    p99: f64,
}

fn quantile_summary(values: &[f64]) -> QuantileSummary {
    if values.is_empty() {
        return QuantileSummary::default();
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let nearest_rank = |percentile: f64| {
        let rank = (percentile * sorted.len() as f64).ceil() as usize;
        sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
    };
    QuantileSummary {
        count: sorted.len(),
        minimum: sorted[0],
        average: sorted.iter().sum::<f64>() / sorted.len() as f64,
        maximum: sorted[sorted.len() - 1],
        p50: nearest_rank(0.50),
        p95: nearest_rank(0.95),
        p99: nearest_rank(0.99),
    }
}

#[derive(Serialize)]
struct Scenario2JsonReport<'a> {
    schema_version: u32,
    run_id: &'a str,
    scenario: &'static str,
    target_host: &'a str,
    smtp_port: u16,
    imap_port: u16,
    email_domain: &'a str,
    tls_certificate_verification: bool,
    subscribers: usize,
    messages_to_send: usize,
    payload_pool_count: usize,
    max_observer_workers: usize,
    observer_poll_base_seconds: f64,
    observer_poll_jitter_max_seconds: f64,
    observer_stagger_delay_ms: u64,
    observer_max_poll_attempts: usize,
    random_seed: u64,
    expected_broadcasts: usize,
    accepted_broadcasts: usize,
    expected_deliveries: usize,
    accepted_envelope_recipients: usize,
    unique_expected_sequences_observed: usize,
    delivery_rate_percent: f64,
    full_mailboxes: usize,
    partial_mailboxes: usize,
    zero_mailboxes: usize,
    completion_latency_seconds: QuantileSummary,
    injection: &'a [S2MessageMetric],
    smtp_errors: BTreeMap<String, usize>,
    delivery_errors: BTreeMap<String, usize>,
}

pub async fn run_scenario_2(config: Config, payloads: Vec<String>) -> Result<(), String> {
    println!("\n{}", "=".repeat(85));
    println!("🚀 SCENARIO 2: RISEPulse BROADCAST FAN-OUT");
    println!("{}", "=".repeat(85));

    let admin_email = config
        .s2_admin_email_template
        .replace("{domain}", &config.email_domain);
    let tls_config = Arc::new(tokio_rustls::TlsConnector::from(
        crate::network::tls::create_tls_config(&config),
    ));
    let server_name = rustls::pki_types::ServerName::try_from(config.target_host.clone())
        .map_err(|_| "target_host is not a valid TLS server name".to_string())?;
    let payload_pool_count = payloads.len();
    let payloads_arc = Arc::new(payloads);

    let initial_counts =
        match fetch_baselines(&config, tls_config.clone(), server_name.clone()).await {
            Ok(counts) => counts,
            Err(error) => return Err(format!("unable to verify subscriber baseline: {error}")),
        };
    let contaminated_mailboxes = initial_counts.values().filter(|count| **count > 0).count();
    if contaminated_mailboxes > 0 {
        return Err(format!(
            "benchmark_run_id '{}' already exists in {} subscriber mailbox(es)",
            config.benchmark_run_id, contaminated_mailboxes
        ));
    }

    let (message_metrics, rcpt_errors, global_e2e_start) = execute_broadcast_injection(
        &config,
        tls_config.clone(),
        server_name.clone(),
        &admin_email,
        payloads_arc,
    )
    .await?;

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
    .await?;

    print_phase2_report(
        &config,
        config.s2_subscribers_count,
        &tracking_result,
        &mut s2_report_buffer,
    );

    let expected_deliveries = config.s2_subscribers_count * config.s2_messages_to_send;
    let accepted_broadcasts = message_metrics
        .iter()
        .filter(|metric| metric.message_accepted)
        .count();
    let accepted_envelope_recipients = message_metrics
        .iter()
        .filter(|metric| metric.message_accepted)
        .map(|metric| metric.accepted_rcpt)
        .sum();
    let delivery_rate_percent = if expected_deliveries > 0 {
        tracking_result.total_delivered as f64 / expected_deliveries as f64 * 100.0
    } else {
        0.0
    };
    let json_report = Scenario2JsonReport {
        schema_version: 2,
        run_id: &config.benchmark_run_id,
        scenario: "broadcast",
        target_host: &config.target_host,
        smtp_port: config.smtp_port,
        imap_port: config.imap_port,
        email_domain: &config.email_domain,
        tls_certificate_verification: config.ssl_verify_cert,
        subscribers: config.s2_subscribers_count,
        messages_to_send: config.s2_messages_to_send,
        payload_pool_count,
        max_observer_workers: config.s2_max_workers,
        observer_poll_base_seconds: config.imap_poll_interval_base.as_secs_f64(),
        observer_poll_jitter_max_seconds: config.imap_poll_interval_jitter,
        observer_stagger_delay_ms: config.s2_imap_stagger_delay_ms,
        observer_max_poll_attempts: config.s2_imap_max_poll_attempts,
        random_seed: config.random_seed,
        expected_broadcasts: config.s2_messages_to_send,
        accepted_broadcasts,
        expected_deliveries,
        accepted_envelope_recipients,
        unique_expected_sequences_observed: tracking_result.total_delivered,
        delivery_rate_percent,
        full_mailboxes: tracking_result.fully_delivered,
        partial_mailboxes: tracking_result.partially_delivered,
        zero_mailboxes: tracking_result.zero_delivered,
        completion_latency_seconds: quantile_summary(&tracking_result.successful_latencies),
        injection: &message_metrics,
        smtp_errors: rcpt_errors
            .iter()
            .map(|(error, count)| (error.clone(), *count))
            .collect(),
        delivery_errors: tracking_result
            .delivery_errors
            .iter()
            .map(|(error, count)| (error.clone(), *count))
            .collect(),
    };
    let json_bytes = serde_json::to_vec_pretty(&json_report)
        .map_err(|error| format!("failed to serialize JSON report: {error}"))?;
    let report_directory = publish_report_bundle(
        std::path::Path::new("results"),
        &config.benchmark_run_id,
        "scenario2.txt",
        s2_report_buffer.as_bytes(),
        "scenario2.json",
        &json_bytes,
    )?;
    println!(
        "\n💾 Report bundle saved to -> {}",
        report_directory.display()
    );

    if accepted_broadcasts != config.s2_messages_to_send
        || accepted_envelope_recipients != expected_deliveries
        || tracking_result.total_delivered != expected_deliveries
        || tracking_result.fully_delivered != config.s2_subscribers_count
        || !rcpt_errors.is_empty()
        || !tracking_result.delivery_errors.is_empty()
    {
        return Err(format!(
            "correctness gate failed: expected_broadcasts={} accepted_broadcasts={} expected_deliveries={} accepted_recipients={} unique_deliveries={} full_mailboxes={} smtp_error_classes={} observer_error_classes={}",
            config.s2_messages_to_send,
            accepted_broadcasts,
            expected_deliveries,
            accepted_envelope_recipients,
            tracking_result.total_delivered,
            tracking_result.fully_delivered,
            rcpt_errors.len(),
            tracking_result.delivery_errors.len()
        ));
    }
    Ok(())
}

async fn fetch_baselines(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::pki_types::ServerName<'static>,
) -> Result<HashMap<usize, usize>, String> {
    println!(
        "🔥 Initiating Payload Avalanche: Injecting {} broadcasts...",
        cfg.s2_messages_to_send
    );

    let mut initial_counts = HashMap::with_capacity(cfg.s2_subscribers_count);
    let run_search = imap_run_search_criteria(&cfg.benchmark_run_id)?;
    let (tx, mut rx) = mpsc::channel(cfg.mpsc_channel_capacity);
    let sem = Arc::new(Semaphore::new(cfg.s2_max_workers));
    let mut join_set = JoinSet::new();

    for id in 1..=cfg.s2_subscribers_count {
        let c = cfg.clone();
        let t = tx.clone();
        let s = sem.clone();
        let tls = tls_conn.clone();
        let sn = s_name.clone();
        let search = run_search.clone();

        join_set.spawn(async move {
            let Ok(_permit) = s.acquire().await else {
                let _ = t
                    .send((
                        id,
                        Err("baseline semaphore closed unexpectedly".to_string()),
                    ))
                    .await;
                return;
            };
            let sub_email = c
                .s2_subscriber_template
                .replace("{id}", &id.to_string())
                .replace("{domain}", &c.email_domain);
            let result = match connect_and_login_imap(&c, tls, sn, &sub_email).await {
                Ok(mut session) => {
                    let result = match timeout(c.global_socket_timeout, session.search(&search))
                        .await
                    {
                        Ok(Ok(messages)) => Ok(messages.len()),
                        Ok(Err(error)) => Err(format!("{sub_email}: IMAP SEARCH failed: {error}")),
                        Err(_) => Err(format!("{sub_email}: IMAP SEARCH timed out")),
                    };
                    let _ = session.logout().await;
                    result
                }
                Err(error) => Err(format!("{sub_email}: {error}")),
            };
            let _ = t.send((id, result)).await;
        });
    }

    drop(tx);
    let mut errors = Vec::new();
    while let Some((id, result)) = rx.recv().await {
        match result {
            Ok(count) => {
                initial_counts.insert(id, count);
            }
            Err(error) => errors.push(error),
        }
    }
    while let Some(join_result) = join_set.join_next().await {
        if let Err(error) = join_result {
            errors.push(format!("baseline worker failed: {error}"));
        }
    }

    if errors.is_empty() && initial_counts.len() == cfg.s2_subscribers_count {
        println!("✅ Baselines fetched for all active mailboxes.");
        Ok(initial_counts)
    } else {
        let sample = errors.into_iter().take(5).collect::<Vec<_>>().join(" | ");
        Err(format!(
            "verified {}/{} mailboxes; sample errors: {}",
            initial_counts.len(),
            cfg.s2_subscribers_count,
            sample
        ))
    }
}

async fn execute_broadcast_injection(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::pki_types::ServerName<'static>,
    admin_email: &str,
    payloads: Arc<Vec<String>>,
) -> Result<(Vec<S2MessageMetric>, HashMap<String, usize>, Instant), String> {
    let mut message_metrics = Vec::with_capacity(cfg.s2_messages_to_send);
    let mut rcpt_errors = HashMap::new();

    let ready_payloads = build_ready_payloads(
        &payloads,
        &cfg.base_sender_template,
        admin_email,
        cfg.s2_messages_to_send,
        &cfg.benchmark_run_id,
        cfg.random_seed,
    )?;

    println!(
        "🔥 Initiating Payload Avalanche: Injecting {} massive broadcasts...",
        cfg.s2_messages_to_send
    );

    let mut reader = match connect_and_auth_smtp(cfg, tls_conn, s_name, admin_email).await {
        Ok(r) => r,
        Err(error) => {
            return Err(format!("failed to setup admin SMTP connection: {error}"));
        }
    };

    let global_e2e_start = Instant::now();
    let mut connection_desynchronized = false;
    for (msg_idx, payload) in ready_payloads.into_iter().enumerate() {
        let mut m_metric = S2MessageMetric {
            mail_from: 0.0,
            rcpt_to: 0.0,
            data: 0.0,
            accepted_rcpt: 0,
            message_accepted: false,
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
            Ok(res) if is_smtp_success(&res, &["250"]) => {
                m_metric.mail_from = t0.elapsed().as_secs_f64();
            }
            Ok(res) => {
                *rcpt_errors
                    .entry(format!("MAIL FROM rejected: {}", res.trim()))
                    .or_insert(0) += 1;
                injection_failed = true;
            }
            Err(error) => {
                *rcpt_errors
                    .entry(format!("MAIL FROM error: {error}"))
                    .or_insert(0) += 1;
                injection_failed = true;
            }
        }

        if !injection_failed {
            let t0 = Instant::now();
            for i in 1..=cfg.s2_subscribers_count {
                let sub_email = cfg
                    .s2_subscriber_template
                    .replace("{id}", &i.to_string())
                    .replace("{domain}", &cfg.email_domain);
                match send_smtp_cmd(
                    cfg,
                    cfg.s2_smtp_rcpt_timeout,
                    &mut reader,
                    &format!("RCPT TO:<{}>", sub_email),
                )
                .await
                {
                    Ok(res) if is_smtp_success(&res, &["250", "251"]) => {
                        m_metric.accepted_rcpt += 1;
                    }
                    Ok(res) => {
                        *rcpt_errors.entry(res.trim().to_string()).or_insert(0) += 1;
                    }
                    Err(error) => {
                        *rcpt_errors
                            .entry(format!("RCPT TO {sub_email} error: {error}"))
                            .or_insert(0) += 1;
                        injection_failed = true;
                        connection_desynchronized = true;
                        break;
                    }
                }
            }
            m_metric.rcpt_to = t0.elapsed().as_secs_f64();
        }

        if !injection_failed && m_metric.accepted_rcpt == 0 {
            *rcpt_errors
                .entry("No recipients accepted for broadcast".to_string())
                .or_insert(0) += 1;
            injection_failed = true;
        }

        if !injection_failed && m_metric.accepted_rcpt > 0 {
            let t0 = Instant::now();
            match send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, "DATA").await {
                Ok(res) if is_smtp_success(&res, &["354"]) => {
                    match send_smtp_cmd(
                        cfg,
                        cfg.s2_smtp_injection_timeout,
                        &mut reader,
                        &format!("{}\r\n.", payload),
                    )
                    .await
                    {
                        Ok(final_res) if is_smtp_success(&final_res, &["250"]) => {
                            m_metric.data = t0.elapsed().as_secs_f64();
                            m_metric.message_accepted = true;
                        }
                        Ok(final_res) => {
                            *rcpt_errors
                                .entry(format!("DATA payload rejected: {}", final_res.trim()))
                                .or_insert(0) += 1;
                            injection_failed = true;
                        }
                        Err(error) => {
                            *rcpt_errors
                                .entry(format!("DATA payload error: {error}"))
                                .or_insert(0) += 1;
                            injection_failed = true;
                            connection_desynchronized = true;
                        }
                    }
                }
                Ok(res) => {
                    *rcpt_errors
                        .entry(format!("DATA command rejected: {}", res.trim()))
                        .or_insert(0) += 1;
                    injection_failed = true;
                }
                Err(error) => {
                    *rcpt_errors
                        .entry(format!("DATA command error: {error}"))
                        .or_insert(0) += 1;
                    injection_failed = true;
                    connection_desynchronized = true;
                }
            }
        }

        println!(
            "   -> Broadcast #{}/{} accepted={} recipients={}.",
            msg_idx + 1,
            cfg.s2_messages_to_send,
            m_metric.message_accepted,
            m_metric.accepted_rcpt
        );
        message_metrics.push(m_metric);

        if injection_failed {
            break;
        }
    }

    if !connection_desynchronized {
        let _ = send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, "QUIT").await;
    }

    Ok((message_metrics, rcpt_errors, global_e2e_start))
}

async fn track_delivery_queues(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::pki_types::ServerName<'static>,
    initial_counts: HashMap<usize, usize>,
    global_e2e_start: Instant,
) -> Result<TrackingResult, String> {
    println!(
        "\n📡 PHASE 2: TRACKING DELIVERY STATE (Monitoring {} Inboxes)...",
        cfg.s2_subscribers_count
    );

    let (tx, mut rx) = mpsc::channel(cfg.mpsc_channel_capacity);
    let sem = Arc::new(Semaphore::new(cfg.s2_max_workers));
    let mut tracking_set = JoinSet::new();
    let run_search = imap_run_search_criteria(&cfg.benchmark_run_id)?;

    for id in 1..=cfg.s2_subscribers_count {
        let c = cfg.clone();
        let t = tx.clone();
        let s = sem.clone();
        let tls = tls_conn.clone();
        let sn = s_name.clone();
        let _init_count = *initial_counts.get(&id).unwrap_or(&0);
        let search = run_search.clone();

        tracking_set.spawn(async move {
            let Ok(_permit) = s.acquire().await else {
                let _ = t
                    .send(MailboxObservation {
                        id,
                        unique_expected_sequences: 0,
                        reconciliation_complete: false,
                        error: Some("tracking semaphore closed unexpectedly".to_string()),
                        latency_seconds: 0.0,
                    })
                    .await;
                return;
            };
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
                    let _ = t
                        .send(MailboxObservation {
                            id,
                            unique_expected_sequences: 0,
                            reconciliation_complete: false,
                            error: Some(e),
                            latency_seconds: 0.0,
                        })
                        .await;
                    return;
                }
            };

            let mut attempts = 0;
            let mut reconciliation_complete = false;
            while attempts < c.s2_imap_max_poll_attempts {
                let jitter = deterministic_jitter(
                    c.random_seed,
                    id as u64,
                    attempts as u64,
                    c.imap_poll_interval_jitter,
                );
                sleep(c.imap_poll_interval_base + Duration::from_secs_f64(jitter)).await;

                match timeout(c.global_socket_timeout, session.search(&search)).await {
                    Ok(Ok(ids)) => match timeout(
                        c.global_socket_timeout,
                        reconcile_run_delivery(
                            &mut session,
                            &c.benchmark_run_id,
                            c.s2_messages_to_send,
                            &ids,
                        ),
                    )
                    .await
                    {
                        Ok(Ok(reconciliation)) => {
                            highest_received = c.s2_messages_to_send
                                - reconciliation.missing_sequences.len();
                            if reconciliation.is_complete() {
                                latency = global_e2e_start.elapsed().as_secs_f64();
                                reconciliation_complete = true;
                                err_msg = None;
                                break;
                            }
                            err_msg = Some(format!(
                                "Reconciliation incomplete: missing={:?} duplicates={:?} unexpected={:?} malformed={}",
                                reconciliation.missing_sequences,
                                reconciliation.duplicate_sequences,
                                reconciliation.unexpected_sequences,
                                reconciliation.malformed_headers
                            ));
                        }
                        Ok(Err(error)) => {
                            err_msg = Some(format!("IMAP reconciliation failed: {error}"));
                        }
                        Err(_) => {
                            err_msg = Some("IMAP reconciliation timed out".to_string());
                        }
                    },
                    Ok(Err(error)) => {
                        err_msg = Some(format!("IMAP SEARCH failed: {error}"));
                    }
                    Err(_) => {
                        err_msg = Some("IMAP SEARCH timed out".to_string());
                    }
                }
                attempts += 1;
            }

            if !reconciliation_complete {
                let detail = err_msg.unwrap_or_else(|| "no observer error recorded".to_string());
                err_msg = Some(format!(
                    "Reconciliation failed: unique expected sequences {}/{}; {}",
                    highest_received, c.s2_messages_to_send, detail
                ));
            }

            let _ = session.logout().await;
            let _ = t
                .send(MailboxObservation {
                    id,
                    unique_expected_sequences: highest_received,
                    reconciliation_complete,
                    error: err_msg,
                    latency_seconds: latency,
                })
                .await;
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

    while let Some(observation) = rx.recv().await {
        apply_mailbox_observation(&mut result, cfg.s2_messages_to_send, observation);
    }

    while let Some(join_result) = tracking_set.join_next().await {
        if let Err(error) = join_result {
            *result
                .delivery_errors
                .entry(format!("tracking worker failed: {error}"))
                .or_insert(0) += 1;
        }
    }
    Ok(result)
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

fn print_phase2_report(cfg: &Config, total_subs: usize, res: &TrackingResult, buffer: &mut String) {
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
        let summary = quantile_summary(&res.successful_latencies);

        emit!(
            "| {:<18} | {:>10} | {:<55} |",
            "METRIC",
            "OBSERVED",
            "SYSTEMATIC IMPLICATION"
        );
        emit!("{}", "-".repeat(95));
        emit!(
            "| {:<18} | {:>9.3}s | Earliest observer-confirmed complete mailbox.",
            "Observer Min",
            summary.minimum
        );
        emit!(
            "| {:<18} | {:>9.3}s | Mean observer completion time, including polling delay.",
            "Observer Average",
            summary.average
        );
        emit!(
            "| {:<18} | {:>9.3}s | Median (P50): 50% of subscribers synced faster than this.",
            "50th Pctl (P50)",
            summary.p50
        );
        emit!(
            "| {:<18} | {:>9.3}s | Tail (P95): 95% of subscribers synced faster than this.",
            "95th Pctl (P95)",
            summary.p95
        );
        emit!(
            "| {:<18} | {:>9.3}s | Tail (P99), nearest-rank method shared with JSON.",
            "99th Pctl (P99)",
            summary.p99
        );
        emit!(
            "| {:<18} | {:>9.3}s | Latest observer-confirmed complete mailbox.",
            "Observer Max",
            summary.maximum
        );
        emit!(
            " Observer timing includes tracker scheduling, stagger, polling interval, and jitter; it is not a direct server delivery timestamp."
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

#[cfg(test)]
mod tests {
    use super::{MailboxObservation, TrackingResult, apply_mailbox_observation, quantile_summary};
    use std::collections::HashMap;

    #[test]
    fn broadcast_quantiles_use_nearest_rank_and_include_p99() {
        let values: Vec<f64> = (1..=100).map(f64::from).collect();
        let summary = quantile_summary(&values);
        assert_eq!(summary.count, 100);
        assert_eq!(summary.p50, 50.0);
        assert_eq!(summary.p95, 95.0);
        assert_eq!(summary.p99, 99.0);
    }

    #[test]
    fn empty_broadcast_quantiles_are_zero() {
        let summary = quantile_summary(&[]);
        assert_eq!(summary.count, 0);
        assert_eq!(summary.p99, 0.0);
    }

    fn empty_tracking_result() -> TrackingResult {
        TrackingResult {
            total_delivered: 0,
            fully_delivered: 0,
            partially_delivered: 0,
            zero_delivered: 0,
            successful_latencies: Vec::new(),
            delivery_errors: HashMap::new(),
        }
    }

    #[test]
    fn full_unique_count_with_anomaly_is_not_classified_as_full() {
        let mut result = empty_tracking_result();
        apply_mailbox_observation(
            &mut result,
            3,
            MailboxObservation {
                id: 7,
                unique_expected_sequences: 3,
                reconciliation_complete: false,
                error: Some("duplicate sequence 2".into()),
                latency_seconds: 1.0,
            },
        );

        assert_eq!(result.total_delivered, 3);
        assert_eq!(result.fully_delivered, 0);
        assert_eq!(result.partially_delivered, 1);
        assert!(result.successful_latencies.is_empty());
        assert_eq!(result.delivery_errors.get("duplicate sequence 2"), Some(&1));
    }

    #[test]
    fn exact_reconciliation_is_classified_as_full() {
        let mut result = empty_tracking_result();
        apply_mailbox_observation(
            &mut result,
            3,
            MailboxObservation {
                id: 7,
                unique_expected_sequences: 3,
                reconciliation_complete: true,
                error: None,
                latency_seconds: 1.25,
            },
        );

        assert_eq!(result.total_delivered, 3);
        assert_eq!(result.fully_delivered, 1);
        assert_eq!(result.partially_delivered, 0);
        assert_eq!(result.successful_latencies, vec![1.25]);
        assert!(result.delivery_errors.is_empty());
    }
}
