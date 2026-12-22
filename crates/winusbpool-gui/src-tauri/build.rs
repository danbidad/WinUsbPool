mod build_date;
#[path = "src/clock.rs"]
mod clock;

fn main() {
    for path in [
        "build.rs",
        "build_date.rs",
        "src",
        "tauri.conf.json",
        "../ui/dist",
        "../../usbpool-app/src",
        "../../usbpool-core/src",
        "../../usbpool-fs/src",
        "../../usbpool-win/src",
    ] {
        if std::path::Path::new(path).exists() {
            println!("cargo:rerun-if-changed={path}");
        }
    }
    let (year, month, day, hour, minute, second) = clock::local_datetime();
    let date = clock::format_ymd(year, month, day);
    println!("cargo:rustc-env=WINUSBPOOL_BUILD_TIME={date} {hour:02}:{minute:02}:{second:02}");
    let (year, month, day) = build_date::valid_until(year, month, day);
    let valid_until = clock::format_ymd(year, month, day);
    println!("cargo:rustc-env=WINUSBPOOL_VALID_UNTIL={valid_until}");

    #[cfg(windows)]
    winfsp::build::winfsp_link_delayload();
    tauri_build::build();
}
