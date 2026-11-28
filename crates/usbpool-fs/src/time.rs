const UNIX_EPOCH_FILETIME: u64 = 116_444_736_000_000_000;

pub(crate) fn to_filetime(unix_ns: i64) -> u64 {
    UNIX_EPOCH_FILETIME.saturating_add_signed(unix_ns.div_euclid(100))
}

pub(crate) fn from_filetime(filetime: u64) -> Option<i64> {
    if matches!(filetime, 0 | u64::MAX) {
        return None;
    }
    let ns = (i128::from(filetime) - i128::from(UNIX_EPOCH_FILETIME)) * 100;
    Some(ns.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_epochs_and_preserves_sentinels() {
        assert_eq!(to_filetime(0), UNIX_EPOCH_FILETIME);
        assert_eq!(to_filetime(-1), UNIX_EPOCH_FILETIME - 1);
        assert_eq!(from_filetime(UNIX_EPOCH_FILETIME + 123), Some(12_300));
        assert_eq!(from_filetime(UNIX_EPOCH_FILETIME - 123), Some(-12_300));
        assert_eq!(from_filetime(1), Some(i64::MIN));
        assert_eq!(from_filetime(u64::MAX - 1), Some(i64::MAX));
        assert_eq!(from_filetime(0), None);
        assert_eq!(from_filetime(u64::MAX), None);
    }
}
