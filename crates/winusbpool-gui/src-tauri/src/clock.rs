#[cfg(windows)]
pub fn local_datetime() -> (u64, u64, u64, u64, u64, u64) {
    #[repr(C)]
    struct SystemTime {
        year: u16,
        month: u16,
        day_of_week: u16,
        day: u16,
        hour: u16,
        minute: u16,
        second: u16,
        milliseconds: u16,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetLocalTime(time: *mut SystemTime);
    }

    let mut time = std::mem::MaybeUninit::<SystemTime>::uninit();
    // GetLocalTime fills the SYSTEMTIME at the provided address.
    let time = unsafe {
        GetLocalTime(time.as_mut_ptr());
        time.assume_init()
    };
    (
        time.year.into(),
        time.month.into(),
        time.day.into(),
        time.hour.into(),
        time.minute.into(),
        time.second.into(),
    )
}

#[cfg(not(windows))]
pub fn local_datetime() -> (u64, u64, u64, u64, u64, u64) {
    use std::time::{SystemTime, UNIX_EPOCH};

    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is before the Unix epoch")
        .as_secs();
    let time = seconds % 86_400;

    // Convert Unix days to a Gregorian date using 400-year eras starting in March.
    let days = seconds / 86_400 + 719_468;
    let era = days / 146_097;
    let day_of_era = days % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let month = (march_month + 2) % 12 + 1;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let year = 400 * era + year_of_era + u64::from(month <= 2);

    (year, month, day, time / 3_600, time / 60 % 60, time % 60)
}

pub fn format_ymd(year: u64, month: u64, day: u64) -> String {
    format!("{year:04}-{month:02}-{day:02}")
}
