use std::{
    borrow::Cow,
    collections::HashMap,
    env,
    sync::{
        atomic::{AtomicU8, Ordering},
        OnceLock,
    },
};

use windows::Win32::Globalization::GetUserDefaultLocaleName;

const EN: u8 = 0;
const KO: u8 = 1;
const JA: u8 = 2;
const ZH_CN: u8 = 3;
const ES: u8 = 4;
const DE: u8 = 5;
const FR: u8 = 6;

static LANG: AtomicU8 = AtomicU8::new(EN);
const LOCALE_NAME_MAX_LENGTH: usize = 85;

fn lang_from_code(code: &str) -> u8 {
    match code {
        "ko" => KO,
        "ja" => JA,
        "zh-CN" => ZH_CN,
        "es" => ES,
        "de" => DE,
        "fr" => FR,
        _ => EN,
    }
}

fn code_from_lang(lang: u8) -> &'static str {
    match lang {
        KO => "ko",
        JA => "ja",
        ZH_CN => "zh-CN",
        ES => "es",
        DE => "de",
        FR => "fr",
        _ => "en",
    }
}

pub fn is_supported_language(language: &str) -> bool {
    matches!(
        language,
        "auto" | "en" | "ko" | "ja" | "zh-CN" | "es" | "de" | "fr"
    )
}

pub fn set_language(language: &str) {
    LANG.store(lang_from_code(language), Ordering::Relaxed);
}

pub fn current_language() -> &'static str {
    code_from_lang(LANG.load(Ordering::Relaxed))
}

pub fn is_ko() -> bool {
    LANG.load(Ordering::Relaxed) == KO
}

fn parse_dict(raw: &str) -> HashMap<String, String> {
    serde_json::from_str(raw).unwrap_or_default()
}

fn dictionary(lang: u8) -> Option<&'static HashMap<String, String>> {
    static JA_DICT: OnceLock<HashMap<String, String>> = OnceLock::new();
    static ZH_CN_DICT: OnceLock<HashMap<String, String>> = OnceLock::new();
    static ES_DICT: OnceLock<HashMap<String, String>> = OnceLock::new();
    static DE_DICT: OnceLock<HashMap<String, String>> = OnceLock::new();
    static FR_DICT: OnceLock<HashMap<String, String>> = OnceLock::new();

    match lang {
        JA => Some(JA_DICT.get_or_init(|| parse_dict(include_str!("../../locales/ja.json")))),
        ZH_CN => {
            Some(ZH_CN_DICT.get_or_init(|| parse_dict(include_str!("../../locales/zh-CN.json"))))
        }
        ES => Some(ES_DICT.get_or_init(|| parse_dict(include_str!("../../locales/es.json")))),
        DE => Some(DE_DICT.get_or_init(|| parse_dict(include_str!("../../locales/de.json")))),
        FR => Some(FR_DICT.get_or_init(|| parse_dict(include_str!("../../locales/fr.json")))),
        _ => None,
    }
}

pub fn t_for<'a>(language: &str, ko: &'a str, en: &'a str) -> Cow<'a, str> {
    let lang = lang_from_code(language);
    match lang {
        KO => Cow::Borrowed(ko),
        EN => Cow::Borrowed(en),
        _ => dictionary(lang)
            .and_then(|dict| dict.get(en))
            .map(|value| Cow::Borrowed(value.as_str()))
            .unwrap_or(Cow::Borrowed(en)),
    }
}

pub fn t<'a>(ko: &'a str, en: &'a str) -> Cow<'a, str> {
    t_for(current_language(), ko, en)
}

pub fn resolve_locale_name(locale: &str) -> &'static str {
    let normalized = locale.trim().to_ascii_lowercase().replace('_', "-");
    let primary = normalized.split(['-', '.']).next().unwrap_or("");
    match primary {
        "ko" => "ko",
        "ja" => "ja",
        "zh" => "zh-CN",
        "es" => "es",
        "de" => "de",
        "fr" => "fr",
        _ => "en",
    }
}

pub fn resolved_language(language: &str) -> &'static str {
    match language {
        "en" => "en",
        "ko" => "ko",
        "ja" => "ja",
        "zh-CN" => "zh-CN",
        "es" => "es",
        "de" => "de",
        "fr" => "fr",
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
            locale.as_deref().map(resolve_locale_name).unwrap_or("en")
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
        let original = current_language();
        set_language("ko");
        let korean = t("열기", "Open");
        set_language("en");
        let english = t("열기", "Open");
        set_language("ja");
        let missing = t("없는 키", "__missing_i18n_key__");
        set_language(original);
        assert_eq!(korean, "열기");
        assert_eq!(english, "Open");
        assert_eq!(missing, "__missing_i18n_key__");
    }

    #[test]
    fn resolves_major_locales_and_defaults_to_english() {
        assert_eq!(resolve_locale_name("ko-KR"), "ko");
        assert_eq!(resolve_locale_name("ja-JP"), "ja");
        assert_eq!(resolve_locale_name("zh-CN"), "zh-CN");
        assert_eq!(resolve_locale_name("zh_Hans_CN.UTF-8"), "zh-CN");
        assert_eq!(resolve_locale_name("es-ES"), "es");
        assert_eq!(resolve_locale_name("de-DE"), "de");
        assert_eq!(resolve_locale_name("fr-FR"), "fr");
        assert_eq!(resolve_locale_name("en-US"), "en");
        assert_eq!(resolve_locale_name("pt-BR"), "en");
        assert_eq!(resolve_locale_name(""), "en");
    }
}
