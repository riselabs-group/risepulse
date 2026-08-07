use crate::config::Config;
use futures_util::TryStreamExt;
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::utils::payload::{RUN_ID_HEADER, SEQUENCE_HEADER};

type ImapSession = async_imap::Session<tokio_rustls::client::TlsStream<TcpStream>>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct DeliveryReconciliation {
    pub fetched_messages: usize,
    pub unique_sequences: Vec<usize>,
    pub duplicate_sequences: Vec<usize>,
    pub missing_sequences: Vec<usize>,
    pub unexpected_sequences: Vec<usize>,
    pub malformed_headers: usize,
}

impl DeliveryReconciliation {
    pub fn is_complete(&self) -> bool {
        self.missing_sequences.is_empty()
            && self.unexpected_sequences.is_empty()
            && self.duplicate_sequences.is_empty()
            && self.malformed_headers == 0
            && self.fetched_messages == self.unique_sequences.len()
    }
}

fn header_value<'a>(headers: &'a str, name: &str) -> Option<&'a str> {
    headers.lines().find_map(|line| {
        let (header_name, value) = line.split_once(':')?;
        header_name.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

pub fn reconcile_sequences(
    expected_run_id: &str,
    expected_count: usize,
    fetched_headers: &[String],
) -> DeliveryReconciliation {
    let mut counts = HashMap::<usize, usize>::new();
    let mut malformed_headers = 0;

    for headers in fetched_headers {
        let run_id = header_value(headers, RUN_ID_HEADER);
        let sequence = header_value(headers, SEQUENCE_HEADER)
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0);

        match (run_id, sequence) {
            (Some(run_id), Some(sequence)) if run_id == expected_run_id => {
                *counts.entry(sequence).or_default() += 1;
            }
            _ => malformed_headers += 1,
        }
    }

    let expected = (1..=expected_count).collect::<BTreeSet<_>>();
    let observed = counts.keys().copied().collect::<BTreeSet<_>>();

    DeliveryReconciliation {
        fetched_messages: fetched_headers.len(),
        unique_sequences: observed.iter().copied().collect(),
        duplicate_sequences: counts
            .iter()
            .filter_map(|(sequence, count)| (*count > 1).then_some(*sequence))
            .collect(),
        missing_sequences: expected.difference(&observed).copied().collect(),
        unexpected_sequences: observed.difference(&expected).copied().collect(),
        malformed_headers,
    }
}

pub async fn reconcile_run_delivery(
    session: &mut ImapSession,
    run_id: &str,
    expected_count: usize,
    sequence_numbers: &std::collections::HashSet<u32>,
) -> Result<DeliveryReconciliation, String> {
    if sequence_numbers.is_empty() {
        return Ok(reconcile_sequences(run_id, expected_count, &[]));
    }

    let sequence_set = sequence_numbers
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join(",");

    let mut stream = session
        .fetch(
            sequence_set,
            format!(
                "BODY.PEEK[HEADER.FIELDS ({} {})]",
                RUN_ID_HEADER, SEQUENCE_HEADER
            ),
        )
        .await
        .map_err(|error| format!("IMAP FETCH command failed: {error}"))?;

    let mut headers = Vec::new();
    while let Some(fetch) = stream
        .try_next()
        .await
        .map_err(|error| format!("IMAP FETCH response failed: {error}"))?
    {
        let header = fetch
            .header()
            .ok_or_else(|| "IMAP FETCH response omitted requested headers".to_string())?;
        headers.push(String::from_utf8_lossy(header).into_owned());
    }
    drop(stream);

    Ok(reconcile_sequences(run_id, expected_count, &headers))
}

pub async fn connect_and_login_imap(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::pki_types::ServerName<'static>,
    user_email: &str,
) -> Result<async_imap::Session<tokio_rustls::client::TlsStream<TcpStream>>, String> {
    let tcp = timeout(
        cfg.global_socket_timeout,
        TcpStream::connect((cfg.target_host.clone(), cfg.imap_port)),
    )
    .await
    .map_err(|_| "IMAP TCP Connection Timeout".to_string())?
    .map_err(|e| format!("IMAP TCP Connection Error: {}", e))?;

    tcp.set_nodelay(true)
        .map_err(|e| format!("Failed to set IMAP TCP NoDelay: {}", e))?;

    let tls_stream = timeout(cfg.global_socket_timeout, tls_conn.connect(s_name, tcp))
        .await
        .map_err(|_| "IMAP TLS Handshake Timeout".to_string())?
        .map_err(|e| format!("IMAP TLS Handshake Error: {}", e))?;

    let mut client = async_imap::Client::new(tls_stream);

    let greeting_res = timeout(cfg.global_socket_timeout, client.read_response())
        .await
        .map_err(|_| "IMAP Greeting Timeout".to_string())?;

    match greeting_res {
        Ok(Some(_)) => {}
        Ok(None) => {
            return Err("IMAP Server dropped connection before sending greeting".to_string());
        }
        Err(error) => return Err(format!("IMAP Greeting Protocol Error: {error}")),
    }

    let login_res = timeout(
        cfg.global_socket_timeout,
        client.login(user_email, cfg.user_password.clone()),
    )
    .await
    .map_err(|_| "IMAP Login Timeout".to_string())?;

    let mut session = match login_res {
        Ok(s) => s,
        Err(e) => return Err(format!("IMAP Login Failed for {}: {}", user_email, e.0)),
    };

    timeout(
        cfg.global_socket_timeout,
        session.select(cfg.imap_mailbox.clone()),
    )
    .await
    .map_err(|_| "IMAP Select Mailbox Timeout".to_string())?
    .map_err(|e| format!("IMAP Select Mailbox Failed ({}): {}", cfg.imap_mailbox, e))?;

    Ok(session)
}

#[cfg(test)]
mod tests {
    use super::reconcile_sequences;

    fn headers(run_id: &str, sequence: usize) -> String {
        format!("X-RISEPulse-Run-ID: {run_id}\r\nX-RISEPulse-Sequence: {sequence}\r\n")
    }

    #[test]
    fn exact_distinct_sequence_set_is_complete() {
        let fetched = vec![
            headers("run-1", 3),
            headers("run-1", 1),
            headers("run-1", 2),
        ];
        let result = reconcile_sequences("run-1", 3, &fetched);
        assert!(result.is_complete());
        assert_eq!(result.unique_sequences, vec![1, 2, 3]);
    }

    #[test]
    fn duplicate_cannot_replace_a_missing_sequence() {
        let fetched = vec![
            headers("run-1", 1),
            headers("run-1", 1),
            headers("run-1", 2),
        ];
        let result = reconcile_sequences("run-1", 3, &fetched);
        assert!(!result.is_complete());
        assert_eq!(result.duplicate_sequences, vec![1]);
        assert_eq!(result.missing_sequences, vec![3]);
    }

    #[test]
    fn malformed_wrong_run_and_unexpected_sequence_fail_reconciliation() {
        let fetched = vec![
            headers("other-run", 1),
            "X-RISEPulse-Run-ID: run-1\r\nX-RISEPulse-Sequence: nope\r\n".to_string(),
            headers("run-1", 4),
        ];
        let result = reconcile_sequences("run-1", 3, &fetched);
        assert!(!result.is_complete());
        assert_eq!(result.malformed_headers, 2);
        assert_eq!(result.unexpected_sequences, vec![4]);
        assert_eq!(result.missing_sequences, vec![1, 2, 3]);
    }
}
