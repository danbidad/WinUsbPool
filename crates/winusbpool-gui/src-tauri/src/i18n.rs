use std::{
    borrow::Cow,
    env,
    sync::atomic::{AtomicU8, Ordering},
};

use windows::Win32::Globalization::GetUserDefaultLocaleName;

const KO: u8 = 0;
const EN: u8 = 1;
static LANG: AtomicU8 = AtomicU8::new(KO);
const LOCALE_NAME_MAX_LENGTH: usize = 85;

pub fn set_language(language: &str) {
    LANG.store(if language == "en" { EN } else { KO }, Ordering::Relaxed);
}

pub fn is_ko() -> bool {
    LANG.load(Ordering::Relaxed) == KO
}

pub fn t<'a>(ko: &'a str, en: &'a str) -> Cow<'a, str> {
    Cow::Borrowed(if is_ko() { ko } else { en })
}

pub fn resolved_language(language: &str) -> &'static str {
    match language {
        "ko" => "ko",
        "en" => "en",
        _ => {
            let mut name = [0_u16; LOCALE_NAME_MAX_LENGTH];
            // The API writes at most the supplied buffer length, including the terminator.
            let len = unsafe { GetUserDefaultLocaleName(&mut name) };
            let locale = (len > 1)
                .then(|| String::from_utf16_lossy(&name[..len as usize - 1]))
                .or_else(|| {
                    ["LC_ALL", "LANG"]
                        .into_iter()
                        .find_map(|key| env::var(key).ok().filter(|value| !value.trim().is_empty()))
                });
            if locale.is_none_or(|locale| locale.to_ascii_lowercase().starts_with("ko")) {
                "ko"
            } else {
                "en"
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn switches_translation() {
        // The mount diagnostic test sets its language in a separate subprocess.
        // Other tests accept either translation or compare language-independent text.
        let original = if is_ko() { "ko" } else { "en" };
        set_language("ko");
        let korean = t("열기", "Open");
        set_language("en");
        let english = t("열기", "Open");
        set_language(original);
        assert_eq!(korean, "열기");
        assert_eq!(english, "Open");
    }
}
