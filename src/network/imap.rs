use crate::config::Config;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::time::timeout;

pub async fn connect_and_login_imap(
    cfg: &Config,
    tls_conn: Arc<tokio_rustls::TlsConnector>,
    s_name: rustls::ServerName,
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
        Some(Ok(_)) => {}
        Some(Err(e)) => return Err(format!("IMAP Greeting Protocol Error: {}", e)),
        None => return Err("IMAP Server dropped connection before sending greeting".to_string()),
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
