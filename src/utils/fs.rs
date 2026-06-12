use crate::config::Config;
use std::fs;

pub fn load_payloads(config: &Config) -> Vec<String> {
    let mut pool = Vec::new();

    match fs::read_dir(config.payload_dir.clone()) {
        Ok(entries) => {
            for entry_result in entries {
                match entry_result {
                    Ok(entry) => {
                        let path = entry.path();

                        // 🔴 ۱. استفاده از پسوندِ تعریف شده در فایل کانفیگ
                        if path.extension().map_or(false, |ext| {
                            ext.to_string_lossy() == config.payload_extension
                        }) {
                            // 🔴 ۲. خواندن ایمن فایل‌ها (جلوگیری از دور ریخته شدن ایمیل‌ها بخاطر ارور UTF-8)
                            match fs::read(&path) {
                                Ok(bytes) => {
                                    let content = String::from_utf8_lossy(&bytes).into_owned();
                                    pool.push(content);
                                }
                                Err(e) => {
                                    eprintln!("⚠️ Failed to read payload file {:?}: {}", path, e)
                                }
                            }
                        }
                    }
                    Err(e) => eprintln!("⚠️ Error reading directory entry: {}", e),
                }
            }
        }
        Err(e) => {
            eprintln!(
                "🚨 Failed to open payload directory '{}': {}",
                config.payload_dir, e
            );
        }
    }

    // ۳. لاگ‌گیری حرفه‌ای و fallback ایمن
    if pool.is_empty() {
        eprintln!(
            "⚠️ No valid '.{}' files found in '{}'! Using fallback mock payload.",
            config.payload_extension, config.payload_dir
        );
        pool.push(format!("Subject: APM Benchmark Fallback\r\n\r\nThis is an auto-generated payload because no files were found in {}.", config.payload_dir));
    } else {
        // چاپ تعداد دقیق پیلودهای بارگذاری شده در رم
        println!(
            "✅ Successfully loaded {} payload(s) from '{}'.",
            pool.len(),
            config.payload_dir
        );
    }

    pool
}
