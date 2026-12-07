#[cfg(test)]
mod tests {
    use super::super::{local_storage_warnings, BusKind};

    const GIB: u64 = 1024 * 1024 * 1024;

    fn contains_warning(warnings: &[String], phrase: &str) -> bool {
        warnings.iter().any(|warning| warning.contains(phrase))
    }

    #[test]
    fn reports_hdd_when_seek_penalty_is_present() {
        let warnings = local_storage_warnings(Some(true), BusKind::Sata, false, 4 * GIB);
        assert!(contains_warning(&warnings, "HDD"));
    }

    #[test]
    fn reports_usb_and_removable_media() {
        let usb = local_storage_warnings(None, BusKind::Usb, false, 4 * GIB);
        assert!(contains_warning(&usb, "USB"));

        let removable = local_storage_warnings(None, BusKind::Sata, true, 4 * GIB);
        assert!(contains_warning(&removable, "removable"));
    }

    #[test]
    fn reports_less_than_one_gib_free_but_not_the_exact_threshold() {
        let below_threshold = local_storage_warnings(None, BusKind::Sata, false, GIB - 1);
        assert!(contains_warning(&below_threshold, "1 GiB"));

        let at_threshold = local_storage_warnings(None, BusKind::Sata, false, GIB);
        assert!(!contains_warning(&at_threshold, "1 GiB"));
    }

    #[test]
    fn unknown_seek_penalty_does_not_claim_the_drive_is_an_hdd() {
        let warnings = local_storage_warnings(None, BusKind::Sata, false, 4 * GIB);
        assert!(!contains_warning(&warnings, "HDD"));
    }
}
