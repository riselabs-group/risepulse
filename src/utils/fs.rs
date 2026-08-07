use crate::config::Config;
use std::fs;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

fn rename_no_replace(source: &Path, destination: &Path) -> Result<(), String> {
    let source = std::ffi::CString::new(source.as_os_str().as_bytes())
        .map_err(|_| format!("invalid staging path: {}", source.display()))?;
    let destination = std::ffi::CString::new(destination.as_os_str().as_bytes())
        .map_err(|_| format!("invalid report path: {}", destination.display()))?;
    // SAFETY: both pointers are valid NUL-terminated strings for the duration
    // of the call. RENAME_NOREPLACE makes publication race-safe.
    let result = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            destination.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error().to_string())
    }
}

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
    let staging_directory = results_root.join(format!(
        ".{run_id}.tmp-{}-{}",
        std::process::id(),
        std::thread::current().name().unwrap_or("worker")
    ));

    if final_directory.exists() {
        return Err(format!(
            "report bundle already exists for this run ID: {}",
            final_directory.display()
        ));
    }

    fs::create_dir(&staging_directory).map_err(|error| {
        format!(
            "failed to create report staging directory '{}': {error}",
            staging_directory.display()
        )
    })?;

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

        rename_no_replace(&staging_directory, &final_directory).map_err(|error| {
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
}
