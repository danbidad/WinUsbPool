pub fn valid_until(year: u64, month: u64, day: u64) -> (u64, u64, u64) {
    let month_offset = month - 1 + 6;
    let year = year + month_offset / 12;
    let month = month_offset % 12 + 1;
    let last_day = match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    (year, month, day.min(last_day))
}

#[cfg(test)]
mod tests {
    use super::valid_until;

    #[test]
    fn advances_six_calendar_months_and_clamps_to_the_target_month() {
        assert_eq!(valid_until(2026, 12, 6), (2027, 6, 6));
        assert_eq!(valid_until(2026, 8, 31), (2027, 2, 28));
        assert_eq!(valid_until(2023, 8, 31), (2024, 2, 29));
        assert_eq!(valid_until(2026, 1, 31), (2026, 7, 31));
        assert_eq!(valid_until(2026, 12, 31), (2027, 6, 30));
        assert_eq!(valid_until(2099, 8, 31), (2100, 2, 28));
        assert_eq!(valid_until(2399, 8, 31), (2400, 2, 29));
    }
}
