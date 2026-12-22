use std::ptr;

use windows_sys::Win32::Foundation::UNICODE_STRING;

#[link(name = "ntdll")]
unsafe extern "system" {
    fn RtlIsNameInExpression(
        expression: *const UNICODE_STRING,
        name: *const UNICODE_STRING,
        ignore_case: u8,
        upcase_table: *const u16,
    ) -> u8;
    fn RtlUpcaseUnicodeChar(c: u16) -> u16;
}

pub(super) enum CompiledDosPattern {
    MatchAll,
    TooLong,
    Expression(Vec<u16>),
}

impl CompiledDosPattern {
    pub(super) fn new(pattern: &str) -> Self {
        if matches!(pattern, "*" | "*.*") {
            return Self::MatchAll;
        }
        if pattern.len() > u16::MAX as usize / 2 {
            return Self::TooLong;
        }
        // The native matcher implements DOS_STAR (<), DOS_QM (>) and DOS_DOT (").
        // It expects an uppercased expression when IgnoreCase is true.
        let expression = pattern
            .encode_utf16()
            .map(|c| unsafe { RtlUpcaseUnicodeChar(c) })
            .collect();
        Self::Expression(expression)
    }

    pub(super) fn matches(&self, name: &str, scratch: &mut Vec<u16>) -> bool {
        fn unicode_string(wide: &[u16]) -> UNICODE_STRING {
            let length = (wide.len() * 2) as u16;
            UNICODE_STRING {
                Length: length,
                MaximumLength: length,
                Buffer: wide.as_ptr().cast_mut(),
            }
        }

        let expression = match self {
            Self::MatchAll => return true,
            Self::TooLong => return false,
            Self::Expression(expression) => expression,
        };
        if name.len() > u16::MAX as usize / 2 {
            return false;
        }
        scratch.clear();
        scratch.extend(name.encode_utf16());
        // The native matcher reads both buffers and does not retain their pointers.
        unsafe {
            RtlIsNameInExpression(
                &unicode_string(expression),
                &unicode_string(scratch),
                1,
                ptr::null(),
            ) != 0
        }
    }
}

#[cfg(test)]
pub(super) fn matches_dos_pattern(pattern: &str, name: &str) -> bool {
    CompiledDosPattern::new(pattern).matches(name, &mut Vec::new())
}
