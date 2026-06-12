// ========================================================================
// 📝 PAYLOAD BUILDER MODULE (src/utils/payload.rs)
// ========================================================================
use rand::Rng;

/// آماده‌سازی پیلودها در حافظه (RAM) قبل از تزریق به شبکه
/// این کار از ایجاد گلوگاه پردازشی (CPU Bottleneck) در زمان ارسال جلوگیری می‌کند.
pub fn build_ready_payloads(
    raw_payloads: &[String],
    base_template: &str,
    sender_email: &str,
    count: usize,
) -> Vec<String> {
    let mut ready_payloads = Vec::with_capacity(count);
    let mut rng = rand::thread_rng();

    // گارد امنیتی: اگر به هر دلیلی لیست پیلودهای خام خالی بود (که البته در لایه fs مدیریت می‌شود)
    if raw_payloads.is_empty() {
        for _ in 0..count {
            ready_payloads.push(format!(
                "Subject: Emergency Fallback\r\n\r\nPayload system failure. Sent from: {}",
                sender_email
            ));
        }
        return ready_payloads;
    }

    // پیش‌تولیدِ پیلودها با بالاترین سرعت ممکن در حافظه
    for _ in 0..count {
        // ۱. انتخاب تصادفی یک پیلود خام از لیست ایمیل‌های لود شده از دیسک
        let raw = &raw_payloads[rng.gen_range(0..raw_payloads.len())];

        // ۲. شخصی‌سازی: جایگذاری ایمیل فرستنده‌ی واقعی (مثل bench15@...) به جای قالب (مثل hr11exkgixwm@...)
        let customized = raw.replace(base_template, sender_email);

        // ۳. ایمن‌سازی نقطه (Dot-stuffing):
        // در پروتکل SMTP، توالی "\r\n.\r\n" به معنای پایان پیام است.
        // اگر خود کاربر در متن ایمیل خطی بنویسد که فقط یک نقطه دارد، سرور اتصال را قطع می‌کند.
        // بر اساس RFC 5321، ما باید هر نقطه‌ای که اول خط می‌آید را به دو نقطه ("..") تبدیل کنیم.
        let safe_payload = customized.replace("\r\n.", "\r\n..");

        ready_payloads.push(safe_payload);
    }

    ready_payloads
}
