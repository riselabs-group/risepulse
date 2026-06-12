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
    s_name: rustls::ServerName,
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

    if !banner.starts_with("220") {
        return Err(format!(
            "Invalid SMTP Banner from Server: {}",
            banner.trim()
        ));
    }

    let ehlo_cmd = format!("EHLO {}", cfg.target_host);
    let ehlo_res = send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, &ehlo_cmd)
        .await
        .map_err(|e| format!("SMTP EHLO Error: {}", e))?;

    if !ehlo_res.starts_with("250") {
        return Err(format!("SMTP EHLO Rejected: {}", ehlo_res.trim()));
    }

    let auth_str = format!("\0{}\0{}", sender_email, cfg.user_password);
    let auth_b64 = general_purpose::STANDARD.encode(auth_str);
    let auth_cmd = format!("AUTH PLAIN {}", auth_b64);

    let auth_res = send_smtp_cmd(cfg, cfg.global_socket_timeout, &mut reader, &auth_cmd)
        .await
        .map_err(|e| format!("SMTP Auth Error: {}", e))?;

    if !auth_res.starts_with("235") {
        return Err(format!(
            "SMTP Authentication Failed for {}: {}",
            sender_email,
            auth_res.trim()
        ));
    }

    Ok(reader)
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

        loop {
            response_bytes.clear();
            let n = reader
                .read_until(b'\n', &mut response_bytes)
                .await
                .map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }

            let line = String::from_utf8_lossy(&response_bytes);
            final_response.push_str(&line);

            if final_response.len() > cfg.smtp_max_response_size {
                return Err(format!(
                    "Response exceeded max size limit ({} bytes)",
                    cfg.smtp_max_response_size
                ));
            }

            if line.len() >= 4 && line.as_bytes().get(3) == Some(&b' ') {
                break;
            }
        }
        Ok(final_response)
    })
    .await
    .map_err(|_| "Socket Operation Timeout".to_string())
    .and_then(|r| r)
}
