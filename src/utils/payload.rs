use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

pub const RUN_ID_HEADER: &str = "X-RISEPulse-Run-ID";
pub const SEQUENCE_HEADER: &str = "X-RISEPulse-Sequence";

/// Prepare payloads in memory before the measured network phase.
///
/// Every generated message receives a run-specific header. Payload selection is
/// deterministic for a given seed so directly compared variants receive the
/// same payload sequence.
pub fn build_ready_payloads(
    raw_payloads: &[String],
    base_template: &str,
    sender_email: &str,
    count: usize,
    run_id: &str,
    seed: u64,
) -> Result<Vec<String>, String> {
    if raw_payloads.is_empty() {
        return Err("payload pool must not be empty".to_string());
    }
    let mut ready_payloads = Vec::with_capacity(count);
    let mut rng = StdRng::seed_from_u64(seed);

    for sequence in 1..=count {
        let raw = &raw_payloads[rng.gen_range(0..raw_payloads.len())];
        let customized = raw.replace(base_template, sender_email);
        let safe_payload = customized.replace("\r\n.", "\r\n..");
        ready_payloads.push(add_run_headers(&safe_payload, run_id, sequence));
    }

    Ok(ready_payloads)
}

pub fn deterministic_jitter(seed: u64, stream_id: u64, attempt: u64, maximum: f64) -> f64 {
    if maximum <= 0.0 {
        return 0.0;
    }
    let mixed_seed = seed
        ^ stream_id.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ attempt.wrapping_mul(0xD1B5_4A32_D192_ED03);
    StdRng::seed_from_u64(mixed_seed).gen_range(0.0..maximum)
}

pub fn imap_run_search_criteria(run_id: &str) -> Result<String, String> {
    if !run_id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err("run_id contains characters unsafe for IMAP SEARCH".to_string());
    }
    Ok(format!("HEADER {RUN_ID_HEADER} \"{run_id}\""))
}

fn add_run_headers(payload: &str, run_id: &str, sequence: usize) -> String {
    format!("{RUN_ID_HEADER}: {run_id}\r\n{SEQUENCE_HEADER}: {sequence}\r\n{payload}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payloads_include_run_identity_and_unique_sequence() {
        let payloads = build_ready_payloads(
            &["From: base@example.test\r\nSubject: Test\r\n\r\nbody".into()],
            "base@example.test",
            "sender@example.test",
            2,
            "v046-S0-U-s1-r1",
            42,
        )
        .unwrap();

        assert_eq!(payloads.len(), 2);
        assert!(
            payloads[0]
                .starts_with("X-RISEPulse-Run-ID: v046-S0-U-s1-r1\r\nX-RISEPulse-Sequence: 1\r\n")
        );
        assert!(payloads[1].contains("X-RISEPulse-Sequence: 2\r\n"));
        assert!(payloads[0].contains("From: sender@example.test"));
    }

    #[test]
    fn same_seed_produces_identical_payload_assignment() {
        let pool = vec!["payload-a".into(), "payload-b".into(), "payload-c".into()];
        let first = build_ready_payloads(&pool, "unused", "sender", 20, "run-1", 1234).unwrap();
        let second = build_ready_payloads(&pool, "unused", "sender", 20, "run-1", 1234).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn deterministic_jitter_is_repeatable_and_bounded() {
        let first = deterministic_jitter(123, 5, 2, 1.5);
        let second = deterministic_jitter(123, 5, 2, 1.5);
        assert_eq!(first, second);
        assert!((0.0..1.5).contains(&first));
        assert_eq!(deterministic_jitter(123, 5, 2, 0.0), 0.0);
    }

    #[test]
    fn imap_search_is_scoped_to_the_run_header() {
        assert_eq!(
            imap_run_search_criteria("v2202-S3-T-s2-r3").unwrap(),
            "HEADER X-RISEPulse-Run-ID \"v2202-S3-T-s2-r3\""
        );
    }

    #[test]
    fn unsafe_run_id_is_rejected() {
        assert!(imap_run_search_criteria("run\" OR ALL").is_err());
    }
}
