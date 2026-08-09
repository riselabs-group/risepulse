use crate::config::Config;
use base64::{Engine as _, engine::general_purpose};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::timeout;

pub async fn connect_and_auth_smtp(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::pki_types::ServerName<'static>,
    sender_email: &str,
) -> Result<BufReader<tokio_rustls::client::TlsStream<TcpStream>>, String> {
    let tcp = timeout(
        cfg.global_socket_timeout,
        TcpStream::connect((cfg.target_host.clone(), cfg.smtp_port)),
    )
    .await
    .map_err(|_| "SMTP TCP Connection Timeout".to_string())?
    .map_err(|e| format!("SMTP TCP Connection Error: {}", e))?;

    tcp.set_nodelay(true)
        .map_err(|e| format!("Failed to set SMTP TCP NoDelay: {}", e))?;

    let tls_stream = timeout(cfg.global_socket_timeout, tls_conn.connect(s_name, tcp))
        .await
        .map_err(|_| "SMTP TLS Handshake Timeout".to_string())?
        .map_err(|e| format!("SMTP TLS Handshake Error: {}", e))?;

    let mut reader = BufReader::new(tls_stream);

    let banner = send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, "")
        .await
        .map_err(|e| format!("SMTP Banner Error: {}", e))?;

    if !is_smtp_success(&banner, &["220"]) {
        return Err(format!(
            "Invalid SMTP Banner from Server: {}",
            banner.trim()
        ));
    }

    let ehlo_cmd = format!("EHLO {}", cfg.target_host);
    let ehlo_res = send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, &ehlo_cmd)
        .await
        .map_err(|e| format!("SMTP EHLO Error: {}", e))?;

    if !is_smtp_success(&ehlo_res, &["250"]) {
        return Err(format!("SMTP EHLO Rejected: {}", ehlo_res.trim()));
    }

    let auth_str = format!("\0{}\0{}", sender_email, cfg.user_password);
    let auth_b64 = general_purpose::STANDARD.encode(auth_str);
    let auth_cmd = format!("AUTH PLAIN {}", auth_b64);

    let auth_res = send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, &auth_cmd)
        .await
        .map_err(|e| format!("SMTP Auth Error: {}", e))?;

    if !is_smtp_success(&auth_res, &["235"]) {
        return Err(format!(
            "SMTP Authentication Failed for {}: {}",
            sender_email,
            auth_res.trim()
        ));
    }

    Ok(reader)
}

pub fn is_smtp_success(response: &str, accepted_codes: &[&str]) -> bool {
    let final_line = response.lines().last().unwrap_or_default();
    accepted_codes.iter().any(|code| {
        code.len() == 3
            && final_line.as_bytes().get(..3) == Some(code.as_bytes())
            && matches!(final_line.as_bytes().get(3), Some(b' '))
    })
}

fn smtp_reply_prefix(line: &[u8]) -> Result<([u8; 3], u8), String> {
    if line.len() < 4
        || !line[..3].iter().all(u8::is_ascii_digit)
        || !matches!(line[3], b' ' | b'-')
    {
        return Err(format!(
            "Malformed SMTP reply line: {}",
            String::from_utf8_lossy(line).trim_end()
        ));
    }
    Ok(([line[0], line[1], line[2]], line[3]))
}

pub async fn send_smtp_cmd<S>(
    cfg: &Config,
    timeout_dur: Duration,
    reader: &mut BufReader<S>,
    cmd: &str,
) -> Result<String, String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    timeout(timeout_dur, async {
        if !cmd.is_empty() {
            let full_cmd = format!("{}\r\n", cmd);
            reader
                .write_all(full_cmd.as_bytes())
                .await
                .map_err(|e| e.to_string())?;
            reader.flush().await.map_err(|e| e.to_string())?;
        }

        let mut response_bytes = Vec::with_capacity(cfg.smtp_response_buffer_size);
        let mut final_response = String::with_capacity(cfg.smtp_response_buffer_size);
        let mut reply_code: Option<[u8; 3]> = None;

        loop {
            response_bytes.clear();
            let n = reader
                .read_until(b'\n', &mut response_bytes)
                .await
                .map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("SMTP connection closed before a complete reply".to_string());
            }

            let (code, separator) = smtp_reply_prefix(&response_bytes)?;
            if let Some(expected_code) = reply_code {
                if expected_code != code {
                    return Err("SMTP multiline reply changed status code".to_string());
                }
            } else {
                reply_code = Some(code);
            }

            let line = String::from_utf8_lossy(&response_bytes);
            final_response.push_str(&line);

            if final_response.len() > cfg.smtp_max_response_size {
                return Err(format!(
                    "Response exceeded max size limit ({} bytes)",
                    cfg.smtp_max_response_size
                ));
            }

            if separator == b' ' {
                break;
            }
        }
        Ok(final_response)
    })
    .await
    .map_err(|_| "Socket Operation Timeout".to_string())
    .and_then(|r| r)
}

#[cfg(test)]
mod tests {
    use super::{is_smtp_success, smtp_reply_prefix};

    #[test]
    fn final_data_acceptance_requires_a_250_reply() {
        assert!(is_smtp_success("250 2.0.0 queued\r\n", &["250"]));
        assert!(!is_smtp_success(
            "451 4.3.0 temporary failure\r\n",
            &["250"]
        ));
        assert!(!is_smtp_success("", &["250"]));
        assert!(!is_smtp_success("2500 malformed\r\n", &["250"]));
        assert!(!is_smtp_success("250-malformed continuation\r\n", &["250"]));
    }

    #[test]
    fn rcpt_accepts_250_or_251_only() {
        assert!(is_smtp_success("250 2.1.5 ok\r\n", &["250", "251"]));
        assert!(is_smtp_success("251 2.1.5 forward\r\n", &["250", "251"]));
        assert!(!is_smtp_success("252 cannot verify\r\n", &["250", "251"]));
    }

    #[test]
    fn smtp_reply_prefix_requires_three_digits_and_valid_separator() {
        assert_eq!(smtp_reply_prefix(b"250 ok\r\n").unwrap(), (*b"250", b' '));
        assert_eq!(smtp_reply_prefix(b"250-more\r\n").unwrap(), (*b"250", b'-'));
        assert!(smtp_reply_prefix(b"2500 malformed\r\n").is_err());
        assert!(smtp_reply_prefix(b"xx0 invalid\r\n").is_err());
    }
}
