#[allow(unused_imports)]
pub use usbpool_app::settings::{
    default_cache_mb, default_ram_cache_mb, default_usb_speed_limit_percent, AppConfig as GuiConfig,
    HubSettings, ManagedVolumeRecord, MountMode, RegisteredPool, CONFIG_FILE, MIB,
};

#[cfg(test)]
mod tests;
