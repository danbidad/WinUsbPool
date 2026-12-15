fn main() {
    #[cfg(windows)]
    winfsp::build::winfsp_link_delayload();
    // Debug builds construct Clap's full command tree on the main thread.
    #[cfg(all(windows, target_env = "msvc"))]
    println!("cargo:rustc-link-arg-bin=usbpool=/STACK:4194304");
}
