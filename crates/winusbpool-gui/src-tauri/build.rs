fn main() {
    #[cfg(windows)]
    winfsp::build::winfsp_link_delayload();
    tauri_build::build();
}
