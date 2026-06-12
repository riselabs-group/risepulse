#[macro_export]
macro_rules! try_metric {
    ($timeout:expr, $expr:expr, $err_prefix:expr, $chan:expr, $ctrl:tt) => {
        match tokio::time::timeout($timeout, $expr).await {
            Ok(Ok(val)) => val,
            Ok(Err(e)) => {
                let _ = $chan
                    .send($crate::metrics::MetricMessage::RecordError(format!(
                        "{}: {}",
                        $err_prefix, e
                    )))
                    .await;
                $ctrl;
            }
            Err(_) => {
                let _ = $chan
                    .send($crate::metrics::MetricMessage::RecordError(format!(
                        "{}: Timeout elapsed",
                        $err_prefix
                    )))
                    .await;
                $ctrl;
            }
        }
    };

    ($timeout:expr, $expr:expr, $err_prefix:expr, $chan:expr) => {
        $crate::try_metric!($timeout, $expr, $err_prefix, $chan, return)
    };
}

#[macro_export]
macro_rules! try_metric_opt {
    ($timeout:expr, $expr:expr, $err_prefix:expr, $chan:expr, $ctrl:tt) => {
        match tokio::time::timeout($timeout, $expr).await {
            Ok(Some(Ok(val))) => val,
            Ok(Some(Err(e))) => {
                let _ = $chan
                    .send($crate::metrics::MetricMessage::RecordError(format!(
                        "{}: {}",
                        $err_prefix, e
                    )))
                    .await;
                $ctrl;
            }
            Ok(None) => {
                let _ = $chan
                    .send($crate::metrics::MetricMessage::RecordError(format!(
                        "{}: No response from server",
                        $err_prefix
                    )))
                    .await;
                $ctrl;
            }
            Err(_) => {
                let _ = $chan
                    .send($crate::metrics::MetricMessage::RecordError(format!(
                        "{}: Timeout elapsed",
                        $err_prefix
                    )))
                    .await;
                $ctrl;
            }
        }
    };

    ($timeout:expr, $expr:expr, $err_prefix:expr, $chan:expr) => {
        $crate::try_metric_opt!($timeout, $expr, $err_prefix, $chan, return)
    };
}
