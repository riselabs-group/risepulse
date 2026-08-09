use crate::config::Config;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

pub fn publish_report_bundle(
    results_root: &Path,
    run_id: &str,
    text_name: &str,
    text: &[u8],
    json_name: &str,
    json: &[u8],
) -> Result<PathBuf, String> {
    fs::create_dir_all(results_root).map_err(|error| {
        format!(
            "failed to create results directory '{}': {error}",
            results_root.display()
        )
    })?;

    let final_directory = results_root.join(run_id);
    let lock_path = results_root.join(format!(".{run_id}.lock"));
    let staging_directory = results_root.join(format!(
        ".{run_id}.tmp-{}-{}",
        std::process::id(),
        std::thread::current().name().unwrap_or("worker")
    ));

    let lock = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&lock_path)
        .map_err(|error| format!("failed to acquire report bundle lock: {error}"))?;

    if final_directory.exists() {
        drop(lock);
        let _ = fs::remove_file(&lock_path);
        return Err(format!(
            "report bundle already exists for this run ID: {}",
            final_directory.display()
        ));
    }

    if let Err(error) = fs::create_dir(&staging_directory) {
        drop(lock);
        let _ = fs::remove_file(&lock_path);
        return Err(format!(
            "failed to create report staging directory '{}': {error}",
            staging_directory.display()
        ));
    }

    let result = (|| {
        for (name, content) in [(text_name, text), (json_name, json)] {
            let path = staging_directory.join(name);
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .map_err(|error| {
                    format!("failed to create report '{}': {error}", path.display())
                })?;
            file.write_all(content)
                .map_err(|error| format!("failed to write report '{}': {error}", path.display()))?;
            file.sync_all()
                .map_err(|error| format!("failed to sync report '{}': {error}", path.display()))?;
        }

        fs::File::open(&staging_directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| {
                format!(
                    "failed to sync report bundle '{}': {error}",
                    staging_directory.display()
                )
            })?;

        fs::rename(&staging_directory, &final_directory).map_err(|error| {
            format!(
                "failed to atomically publish report bundle '{}': {error}",
                final_directory.display()
            )
        })?;
        Ok(final_directory.clone())
    })();

    if result.is_err() {
        let _ = fs::remove_dir_all(&staging_directory);
    }
    drop(lock);
    let _ = fs::remove_file(&lock_path);
    result
}

pub fn load_payloads(config: &Config) -> Result<Vec<String>, String> {
    let entries = fs::read_dir(&config.payload_dir).map_err(|error| {
        format!(
            "failed to open payload directory '{}': {error}",
            config.payload_dir
        )
    })?;

    let mut paths = Vec::<PathBuf>::new();
    for entry in entries {
        let path = entry
            .map_err(|error| format!("failed to read payload directory entry: {error}"))?
            .path();
        if path
            .extension()
            .is_some_and(|extension| extension.to_string_lossy() == config.payload_extension)
        {
            paths.push(path);
        }
    }
    paths.sort();

    if paths.is_empty() {
        return Err(format!(
            "no '.{}' payload files found in '{}'; benchmark fallback payloads are disabled",
            config.payload_extension, config.payload_dir
        ));
    }

    let mut payloads = Vec::with_capacity(paths.len());
    for path in paths {
        let bytes = fs::read(&path)
            .map_err(|error| format!("failed to read payload file {:?}: {error}", path))?;
        let content = String::from_utf8(bytes)
            .map_err(|error| format!("payload file {:?} is not valid UTF-8: {error}", path))?;
        payloads.push(content);
    }

    println!(
        "✅ Successfully loaded {} payload(s) from '{}'.",
        payloads.len(),
        config.payload_dir
    );
    Ok(payloads)
}

#[cfg(test)]
mod tests {
    use super::{load_payloads, publish_report_bundle};
    use crate::config::Config;
    use std::fs;

    #[test]
    fn missing_payload_directory_fails_closed() {
        let config_text = include_str!("../../config.example.toml")
            .replace("smoke-local-r1", "fresh-test-run")
            .replace(
                "payload_dir = \"payloads\"",
                "payload_dir = \"definitely-missing-payload-dir\"",
            );
        let config: Config = toml::from_str(&config_text).unwrap();
        assert!(load_payloads(&config).is_err());
    }

    #[test]
    fn report_bundle_is_atomic_and_refuses_to_overwrite() {
        let root = std::env::temp_dir().join(format!(
            "risepulse-report-bundle-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);

        let published = publish_report_bundle(
            &root,
            "run-1",
            "scenario1.txt",
            b"text",
            "scenario1.json",
            b"json",
        )
        .unwrap();
        assert_eq!(fs::read(published.join("scenario1.txt")).unwrap(), b"text");
        assert_eq!(fs::read(published.join("scenario1.json")).unwrap(), b"json");
        assert!(
            publish_report_bundle(
                &root,
                "run-1",
                "scenario1.txt",
                b"replacement",
                "scenario1.json",
                b"replacement",
            )
            .is_err()
        );

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn report_bundle_does_not_replace_an_empty_destination_directory() {
        let root =
            std::env::temp_dir().join(format!("risepulse-report-race-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("run-2")).unwrap();

        assert!(
            publish_report_bundle(
                &root,
                "run-2",
                "scenario1.txt",
                b"text",
                "scenario1.json",
                b"json",
            )
            .is_err()
        );
        assert!(root.join("run-2").is_dir());
        assert!(fs::read_dir(root.join("run-2")).unwrap().next().is_none());

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn concurrent_publishers_have_exactly_one_winner() {
        let root = std::env::temp_dir().join(format!(
            "risepulse-report-contention-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut workers = Vec::new();

        for marker in [b"first".as_slice(), b"second".as_slice()] {
            let root = root.clone();
            let barrier = barrier.clone();
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                publish_report_bundle(
                    &root,
                    "run-3",
                    "scenario1.txt",
                    marker,
                    "scenario1.json",
                    marker,
                )
            }));
        }

        let successes = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(Result::is_ok)
            .count();
        assert_eq!(successes, 1);
        assert!(root.join("run-3/scenario1.txt").is_file());
        assert!(root.join("run-3/scenario1.json").is_file());

        fs::remove_dir_all(root).unwrap();
    }
}
