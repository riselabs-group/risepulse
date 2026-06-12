use rand::Rng;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Barrier, mpsc};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

use crate::config::Config;
use crate::metrics::{MetricMessage, MetricRow, MetricStage, spawn_metrics_collector};
use crate::network::imap::connect_and_login_imap;
use crate::network::smtp::{connect_and_auth_smtp, send_smtp_cmd};
use crate::utils::payload::build_ready_payloads;

pub async fn run_scenario_1(config: Config, payloads: Vec<String>) {
    println!("\n{}", "=".repeat(95));
    println!("🚀 SCENARIO 1: RISEPulse DECOUPLED P2P BENCHMARK");
    println!("{}", "=".repeat(95));

    let pairs = config.s1_pairs_count;
    let barrier = Arc::new(Barrier::new(pairs + 1));

    let (tx, rx) = mpsc::channel::<MetricMessage>(config.mpsc_channel_capacity);

    let metrics_handle = spawn_metrics_collector(rx, Arc::new(config.clone()));

    let tls_config = Arc::new(tokio_rustls::TlsConnector::from(
        crate::network::tls::create_tls_config(&config),
    ));
    let server_name = rustls::ServerName::try_from(config.target_host.as_str()).unwrap();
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
        ));
    }

    if timeout(config.s1_barrier_timeout, barrier.wait())
        .await
        .is_err()
    {
        println!("❌ CRITICAL ERROR: Orchestrator timed out waiting for IMAP receivers. Aborting!");
        return;
    }

    println!("✅ All IMAP receivers connected and waiting behind the barrier...");
    println!("🔥 Starting SMTP Senders...");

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

    let global_start_time = Instant::now();

    drop(tx);

    let (metrics_map, err_counts, total_sent, total_delivered) = metrics_handle.await.unwrap();
    let global_duration = global_start_time.elapsed().as_secs_f64();

    while let Some(res) = join_set.join_next().await {
        if let Err(e) = res {
            println!(
                "⚠️ SEVERE WARNING: A worker task panicked or was cancelled! {:?}",
                e
            );
        }
    }

    print_report(
        &config,
        global_duration,
        metrics_map,
        err_counts,
        total_sent,
        total_delivered,
    );
}

async fn imap_receiver_task(
    i: usize,
    cfg: Config,
    t_chan: mpsc::Sender<MetricMessage>,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::ServerName,
    b: Arc<Barrier>,
) {
    let rec_id = i + cfg.s1_receiver_offset;
    let receiver_email = cfg
        .s1_receiver_template
        .replace("{id}", &rec_id.to_string())
        .replace("{domain}", &cfg.email_domain);

    if cfg.s1_stagger_delay_ms > 0 {
        sleep(Duration::from_millis(i as u64 * cfg.s1_stagger_delay_ms)).await;
    }

    let mut initial_count = 0;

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
                if let Ok(Ok(ids)) = timeout(
                    cfg.global_socket_timeout,
                    session.search(&cfg.imap_search_criteria),
                )
                .await
                {
                    initial_count = ids.len();
                    let _ = t_chan
                        .send(MetricMessage::Record(
                            MetricStage::ImapDbQuery,
                            search_start.elapsed(),
                        ))
                        .await;
                }
                Some(session)
            }
            Err(e) => {
                let _ = t_chan.send(MetricMessage::RecordError(e)).await;
                None
            }
        };

    if timeout(cfg.s1_barrier_timeout, b.wait()).await.is_err() {
        let _ = t_chan
            .send(MetricMessage::RecordError(
                "Barrier Timeout (Deadlock Prevented)".into(),
            ))
            .await;
        return;
    }

    let mut actual_received = 0;
    let expected = initial_count + cfg.s1_msgs_per_user;
    let polling_start = Instant::now();

    while actual_received < cfg.s1_msgs_per_user {
        if polling_start.elapsed() >= cfg.s1_imap_max_wait_for_sender {
            let _ = t_chan
                .send(MetricMessage::RecordError(format!(
                    "IMAP Polling Timeout: Received {}/{}",
                    actual_received, cfg.s1_msgs_per_user
                )))
                .await;
            break;
        }

        let session = match session_opt.take() {
            Some(s) => s,
            None => break,
        };

        let time_left = cfg
            .s1_imap_max_wait_for_sender
            .saturating_sub(polling_start.elapsed());

        let idle_result = async {
            let mut idle = session.idle();
            idle.init().await?;
            let (idle_wait, _) = idle.wait();

            match timeout(time_left, idle_wait).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => return Err(e),
                Err(_) => {
                    let _ = idle.done().await;
                    return Err(async_imap::error::Error::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "IDLE wait timed out",
                    )));
                }
            };
            idle.done().await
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
            if let Ok(Ok(ids)) = timeout(
                cfg.global_socket_timeout,
                session.search(&cfg.imap_search_criteria),
            )
            .await
            {
                let _ = t_chan
                    .send(MetricMessage::Record(
                        MetricStage::ImapDbQuery,
                        search_start.elapsed(),
                    ))
                    .await;
                if ids.len() >= expected {
                    actual_received = cfg.s1_msgs_per_user;
                    break;
                } else if ids.len() > initial_count {
                    actual_received = ids.len() - initial_count;
                }
            }
        }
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
    s_name: rustls::ServerName,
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

    let ready_payloads = build_ready_payloads(
        &pls,
        &cfg.base_sender_template,
        &sender_email,
        cfg.s1_msgs_per_user,
    );

    if cfg.s1_stagger_delay_ms > 0 {
        sleep(Duration::from_millis(i as u64 * cfg.s1_stagger_delay_ms)).await;
    }
    if cfg.s1_startup_jitter_max > 0.0 {
        let jitter_time = rand::thread_rng().gen_range(0.0..cfg.s1_startup_jitter_max);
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
            Ok(res) if res.starts_with("250") => {}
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
                Ok(res) if res.starts_with("250") || res.starts_with("251") => {}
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
                Ok(res) if res.starts_with("354") => {}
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
                Ok(res) if res.starts_with("250") => {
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
                }
                Err(e) => {
                    let _ = t_chan
                        .send(MetricMessage::RecordError(format!(
                            "SMTP Payload Error: {}",
                            e
                        )))
                        .await;
                }
            }
        }

        if msg_failed {
            break;
        }
    }

    let _ = t_chan.send(MetricMessage::IncrementSent(success)).await;

    let quit_start = Instant::now();
    let _ = send_smtp_cmd(&cfg, cfg.global_socket_timeout, &mut reader, "QUIT").await;
    let _ = t_chan
        .send(MetricMessage::Record(
            MetricStage::SmtpQuit,
            quit_start.elapsed(),
        ))
        .await;
}

pub fn print_report(
    config: &Config,
    global_duration: f64,
    mut metrics_map: HashMap<MetricStage, MetricRow>,
    err_counts: HashMap<String, usize>,
    total_sent: usize,
    total_delivered: usize,
) {
    let expected_msgs = config.s1_pairs_count * config.s1_msgs_per_user;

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
        "| {:<18} | {:<6} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} |",
        "TRANSACTION STAGE",
        "COUNT",
        "AVG(ms)",
        "MIN(ms)",
        "MAX(ms)",
        "P50(ms)",
        "P95(ms)"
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
                    emit!(
                        "| {:<18} | {:<6} | {:>8.2} | {:>8.2} | {:>8.2} | {:>8.2} | {:>8.2} |",
                        $name,
                        row.count,
                        avg,
                        min,
                        max,
                        p50,
                        p95
                    );
                } else {
                    emit!(
                        "| {:<18} | {:<6} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} |",
                        $name,
                        "0",
                        "-",
                        "-",
                        "-",
                        "-",
                        "-"
                    );
                }
            } else {
                emit!(
                    "| {:<18} | {:<6} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} |",
                    $name,
                    "0",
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
        let mut sorted_errors: Vec<_> = err_counts.into_iter().collect();
        sorted_errors.sort_by(|a, b| b.1.cmp(&a.1));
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

    let _ = std::fs::create_dir_all("results");
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let filepath = format!("results/RISEPulse_Scenario1_{}.txt", timestamp);
    if let Ok(_) = std::fs::write(&filepath, report_buffer) {
        println!(
            "\n💾 [RISElabs Archive]: Report successfully saved to -> {}",
            filepath
        );
    }
}
