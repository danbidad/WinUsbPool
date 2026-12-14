//! Best-effort USB disk ancestry and negotiated hub-port speed.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    mem,
    ptr::{null, null_mut},
};

use serde::{Deserialize, Serialize};
use windows_sys::{
    core::GUID,
    Win32::{
        Foundation::GENERIC_WRITE,
        System::{
            Ioctl::{FILE_DEVICE_UNKNOWN, GUID_DEVINTERFACE_DISK},
            Registry::{REG_DWORD, REG_SZ},
            IO::DeviceIoControl,
        },
    },
};

use crate::{
    volumes::{device_disk_number, open_device, BusKind, VolumeInfo},
    win::{from_wide, Handle},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum UsbLinkSpeed {
    #[default]
    Unknown,
    LowSpeed,
    FullSpeed,
    HighSpeed,
    SuperSpeed,
    SuperSpeedPlus,
}

impl UsbLinkSpeed {
    pub const fn is_usb3(self) -> bool {
        matches!(self, Self::SuperSpeed | Self::SuperSpeedPlus)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsbTopologyInfo {
    pub hub_id: Option<String>,
    #[serde(default)]
    pub hub_name: Option<String>,
    #[serde(default)]
    pub hub_is_root: bool,
    pub port_number: Option<u32>,
    pub link_speed: UsbLinkSpeed,
    pub speed_warning: Option<String>,
}

/// Identify the root hub built into a USB host controller.
pub fn is_root_hub_instance_id(instance_id: &str) -> bool {
    const PREFIX: &str = "USB\\ROOT_HUB";
    instance_id
        .trim()
        .get(..PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(PREFIX))
}

pub fn usb_speed_warning(speed: UsbLinkSpeed, supports_usb3: bool) -> Option<String> {
    (supports_usb3 && speed == UsbLinkSpeed::HighSpeed)
        .then(|| "This USB 3.x device is connected at USB 2.0 HighSpeed (480 Mb/s).".into())
}

fn hub_groups<'a>(
    volumes: &'a [VolumeInfo],
    mut hub_id: impl FnMut(&'a VolumeInfo) -> Option<&'a str>,
) -> BTreeMap<String, Vec<&'a VolumeInfo>> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for volume in volumes {
        if let Some(hub) = hub_id(volume) {
            groups
                .entry(hub.to_ascii_uppercase())
                .or_default()
                .push(volume);
        }
    }
    groups
}

fn detected_usb_hub_id(volume: &VolumeInfo) -> Option<&str> {
    if volume.bus_type != BusKind::Usb {
        return None;
    }
    volume.usb_hub_id.as_deref().filter(|hub| !hub.is_empty())
}

/// Map volume GUIDs to group IDs assigned in hub instance ID order.
pub fn analyze_usb_hub_groups(volumes: &[VolumeInfo]) -> HashMap<String, u32> {
    analyze_usb_hub_groups_by(volumes, detected_usb_hub_id)
}

pub(crate) fn analyze_usb_hub_groups_by<'a>(
    volumes: &'a [VolumeInfo],
    hub_id: impl FnMut(&'a VolumeInfo) -> Option<&'a str>,
) -> HashMap<String, u32> {
    hub_groups(volumes, hub_id)
        .into_values()
        .zip(1..)
        .flat_map(|(volumes, group)| {
            volumes
                .into_iter()
                .map(move |volume| (volume.volume_guid.clone(), group))
        })
        .collect()
}

/// Return a warning for each volume on a hub shared by multiple USB disks.
pub fn detect_shared_hub_warnings(volumes: &[VolumeInfo]) -> Vec<(String, String)> {
    let mut warnings = Vec::new();
    for (hub, volumes) in hub_groups(volumes, detected_usb_hub_id) {
        let disks = volumes
            .iter()
            .map(|volume| volume.disk_number.ok_or(volume.volume_guid.as_str()))
            .collect::<HashSet<_>>();
        if disks.len() > 1 {
            let message = format!(
                "{} USB disks share hub {hub} and its bandwidth.",
                disks.len()
            );
            warnings.extend(
                volumes
                    .into_iter()
                    .map(|volume| (volume.volume_guid.clone(), message.clone())),
            );
        }
    }
    warnings
}

/// Query the physical disk numbered by IOCTL_STORAGE_GET_DEVICE_NUMBER.
pub fn inspect_usb_topology(disk_number: u32) -> Option<UsbTopologyInfo> {
    let _quiet = crate::win::QuietVolumes::new().ok()?;
    UsbTopologyProbe::default().inspect(disk_number)
}

type DevInst = u32;

#[derive(Default)]
pub(crate) struct UsbTopologyProbe {
    devices: Option<DeviceInventory>,
    results: HashMap<u32, Option<UsbTopologyInfo>>,
}

impl UsbTopologyProbe {
    pub(crate) fn inspect(&mut self, disk_number: u32) -> Option<UsbTopologyInfo> {
        if disk_number == u32::MAX {
            return None;
        }
        self.results
            .entry(disk_number)
            .or_insert_with(|| {
                self.devices
                    .get_or_insert_with(DeviceInventory::read)
                    .inspect(disk_number)
            })
            .clone()
    }
}

struct DeviceInventory {
    disks: HashMap<u32, DevInst>,
    hubs: HashMap<DevInst, Hub>,
}

struct Hub {
    instance_id: String,
    name: Option<String>,
    interface: Vec<u16>,
}

impl DeviceInventory {
    fn read() -> Self {
        let disks = present_interfaces(&GUID_DEVINTERFACE_DISK)
            .into_iter()
            .filter_map(|path| {
                let handle = open_device(&path, 0)?;
                let number = device_disk_number(&handle)?;
                let (instance, _) = interface_instance(&path)?;
                Some((number, instance))
            })
            .collect();
        let hubs = present_interfaces(&GUID_DEVINTERFACE_USB_HUB)
            .into_iter()
            .filter_map(|interface| {
                let (devinst, instance_id) = interface_instance(&interface)?;
                Some((
                    devinst,
                    Hub {
                        instance_id,
                        name: hub_name(devinst),
                        interface,
                    },
                ))
            })
            .collect();
        Self { disks, hubs }
    }

    fn inspect(&self, disk_number: u32) -> Option<UsbTopologyInfo> {
        let mut child = *self.disks.get(&disk_number)?;
        // Walk through USBSTOR, UASP/SCSI and composite functions to the nearest hub.
        let mut seen = HashSet::new();
        while seen.insert(child) {
            let mut parent = 0;
            if unsafe { CM_Get_Parent(&mut parent, child, 0) } != CR_SUCCESS {
                return None;
            }
            if let Some(hub) = self.hubs.get(&parent) {
                let mut info = UsbTopologyInfo {
                    hub_id: Some(hub.instance_id.clone()),
                    hub_name: hub.name.clone(),
                    hub_is_root: is_root_hub_instance_id(&hub.instance_id),
                    port_number: usb_port_number(child),
                    ..Default::default()
                };
                if let Some((speed, supports_usb3)) = info
                    .port_number
                    .and_then(|port| probe_port(&open_device(&hub.interface, GENERIC_WRITE)?, port))
                {
                    info.link_speed = speed;
                    info.speed_warning = usb_speed_warning(speed, supports_usb3);
                }
                return Some(info);
            }
            child = parent;
        }
        None
    }
}

const CR_SUCCESS: u32 = 0;
const CR_BUFFER_SMALL: u32 = 0x1a;
const GUID_DEVINTERFACE_USB_HUB: GUID = GUID::from_u128(0xf18a0e88_c30c_11d0_8815_00a0c906bed8);

#[repr(C)]
struct DevPropKey {
    format: GUID,
    id: u32,
}

const DEVICE_INSTANCE_ID: DevPropKey = DevPropKey {
    format: GUID::from_u128(0x78c34fc8_104a_4aca_9ea4_524d52996e57),
    id: 256,
};

// Narrow cfgmgr32.h bindings for resolving active interfaces and their device tree.
// The rest of the Windows calls use the crate's existing windows-sys features.
#[link(name = "cfgmgr32")]
extern "system" {
    fn CM_Get_Device_Interface_List_SizeW(
        length: *mut u32,
        class: *const GUID,
        instance: *const u16,
        flags: u32,
    ) -> u32;
    fn CM_Get_Device_Interface_ListW(
        class: *const GUID,
        instance: *const u16,
        buffer: *mut u16,
        length: u32,
        flags: u32,
    ) -> u32;
    fn CM_Get_Device_Interface_PropertyW(
        interface: *const u16,
        key: *const DevPropKey,
        data_type: *mut u32,
        buffer: *mut u8,
        length: *mut u32,
        flags: u32,
    ) -> u32;
    fn CM_Locate_DevNodeW(instance: *mut DevInst, id: *mut u16, flags: u32) -> u32;
    fn CM_Get_Parent(parent: *mut DevInst, child: DevInst, flags: u32) -> u32;
    fn CM_Get_DevNode_Registry_PropertyW(
        instance: DevInst,
        property: u32,
        data_type: *mut u32,
        buffer: *mut u8,
        length: *mut u32,
        flags: u32,
    ) -> u32;
}

fn present_interfaces(class: &GUID) -> Vec<Vec<u16>> {
    const PRESENT: u32 = 0;
    // An arriving device may enlarge the list between the size and data calls.
    for _ in 0..2 {
        let mut length = 0;
        if unsafe { CM_Get_Device_Interface_List_SizeW(&mut length, class, null(), PRESENT) }
            != CR_SUCCESS
            || length == 0
        {
            return Vec::new();
        }
        let mut buffer = vec![0; length as usize];
        match unsafe {
            CM_Get_Device_Interface_ListW(class, null(), buffer.as_mut_ptr(), length, PRESENT)
        } {
            CR_SUCCESS => {
                return buffer
                    .split(|&ch| ch == 0)
                    .take_while(|path| !path.is_empty())
                    .map(|path| path.iter().copied().chain([0]).collect())
                    .collect();
            }
            CR_BUFFER_SMALL => {}
            _ => break,
        }
    }
    Vec::new()
}

fn interface_instance(path: &[u16]) -> Option<(DevInst, String)> {
    const MAX_DEVICE_ID_LEN: usize = 200;
    const DEVPROP_TYPE_STRING: u32 = 0x12;
    let mut id = [0u16; MAX_DEVICE_ID_LEN];
    let mut length = mem::size_of_val(&id) as u32;
    let mut data_type = 0;
    let status = unsafe {
        CM_Get_Device_Interface_PropertyW(
            path.as_ptr(),
            &DEVICE_INSTANCE_ID,
            &mut data_type,
            id.as_mut_ptr().cast(),
            &mut length,
            0,
        )
    };
    if status != CR_SUCCESS || data_type != DEVPROP_TYPE_STRING || id[0] == 0 || !id.contains(&0) {
        return None;
    }
    let mut instance = 0;
    if unsafe { CM_Locate_DevNodeW(&mut instance, id.as_mut_ptr(), 0) } != CR_SUCCESS {
        return None;
    }
    Some((instance, from_wide(&id).to_string_lossy().into_owned()))
}

fn hub_name(instance: DevInst) -> Option<String> {
    const CM_DRP_FRIENDLYNAME: u32 = 0x0d;
    const CM_DRP_DEVICEDESC: u32 = 0x01;
    device_registry_string(instance, CM_DRP_FRIENDLYNAME)
        .or_else(|| device_registry_string(instance, CM_DRP_DEVICEDESC))
}

fn device_registry_string(instance: DevInst, property: u32) -> Option<String> {
    let mut length = 0;
    let mut data_type = 0;
    let status = unsafe {
        CM_Get_DevNode_Registry_PropertyW(
            instance, property, &mut data_type, null_mut(), &mut length, 0,
        )
    };
    if !matches!(status, CR_SUCCESS | CR_BUFFER_SMALL) || length == 0 || length % 2 != 0 {
        return None;
    }
    let mut buffer = vec![0u16; (length / 2) as usize];
    let status = unsafe {
        CM_Get_DevNode_Registry_PropertyW(
            instance, property, &mut data_type, buffer.as_mut_ptr().cast(), &mut length, 0,
        )
    };
    if status != CR_SUCCESS || data_type != REG_SZ || length % 2 != 0 {
        return None;
    }
    let name = from_wide(buffer.get(..(length / 2) as usize)?);
    let name = name.to_string_lossy();
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_owned())
}

fn usb_port_number(instance: DevInst) -> Option<u32> {
    // The USB bus reports the one-based hub port as the child's device address.
    const CM_DRP_ADDRESS: u32 = 0x1d;
    let mut port = 0u32;
    let mut length = mem::size_of_val(&port) as u32;
    let mut data_type = 0;
    let status = unsafe {
        CM_Get_DevNode_Registry_PropertyW(
            instance,
            CM_DRP_ADDRESS,
            &mut data_type,
            (&mut port as *mut u32).cast(),
            &mut length,
            0,
        )
    };
    (status == CR_SUCCESS && data_type == REG_DWORD && length == 4 && (1..=255).contains(&port))
        .then_some(port)
}

// usbioctl.h uses FILE_DEVICE_USB (FILE_DEVICE_UNKNOWN), METHOD_BUFFERED,
// FILE_ANY_ACCESS. Its connection record and pipe entries are byte-packed.
const IOCTL_USB_GET_NODE_CONNECTION_INFORMATION_EX: u32 = (FILE_DEVICE_UNKNOWN << 16) | (274 << 2);
const IOCTL_USB_GET_NODE_CONNECTION_INFORMATION_EX_V2: u32 =
    (FILE_DEVICE_UNKNOWN << 16) | (279 << 2);

#[repr(C, packed)]
struct Connection {
    port: u32,
    device_descriptor: [u8; 18],
    configuration: u8,
    speed: u8,
    is_hub: u8,
    address: u16,
    pipes: u32,
    status: u32,
}

fn hub_query<T>(hub: &Handle, code: u32, buffer: &mut T) -> Option<usize> {
    let raw = (buffer as *mut T).cast();
    let length = mem::size_of::<T>() as u32;
    let mut returned = 0;
    let status = unsafe {
        DeviceIoControl(
            hub.0,
            code,
            raw,
            length,
            raw,
            length,
            &mut returned,
            null_mut(),
        )
    };
    (status != 0 && returned <= length).then_some(returned as usize)
}

fn probe_port(hub: &Handle, port: u32) -> Option<(UsbLinkSpeed, bool)> {
    const CONNECTION_SIZE: usize = mem::size_of::<Connection>();
    const CONNECTED: u32 = 1;
    // USB permits 15 endpoints in each direction. Each USB_PIPE_INFO is 11 bytes.
    let mut buffer = [0u8; CONNECTION_SIZE + 30 * 11];
    buffer[..4].copy_from_slice(&port.to_le_bytes());
    let bytes = hub_query(
        hub,
        IOCTL_USB_GET_NODE_CONNECTION_INFORMATION_EX,
        &mut buffer,
    )?;
    if bytes < CONNECTION_SIZE {
        return None;
    }
    let connection = unsafe { buffer.as_ptr().cast::<Connection>().read_unaligned() };
    if connection.status != CONNECTED || connection.port != port || connection.is_hub != 0 {
        return None;
    }

    // V2 reports SuperSpeed operation and capability in independent flag bits.
    const USB300: u32 = 1 << 2;
    const OPERATING_SUPER: u32 = 1;
    const CAPABLE_SUPER: u32 = (1 << 1) | (1 << 3);
    const OPERATING_SUPER_PLUS: u32 = 1 << 2;
    let mut v2 = [port, 16, USB300, 0];
    let flags = hub_query(
        hub,
        IOCTL_USB_GET_NODE_CONNECTION_INFORMATION_EX_V2,
        &mut v2,
    )
    .filter(|&bytes| bytes == mem::size_of_val(&v2))
    .map_or(0, |_| v2[3]);
    let speed = if flags & OPERATING_SUPER_PLUS != 0 {
        UsbLinkSpeed::SuperSpeedPlus
    } else if flags & OPERATING_SUPER != 0 {
        UsbLinkSpeed::SuperSpeed
    } else {
        match connection.speed {
            0 => UsbLinkSpeed::LowSpeed,
            1 => UsbLinkSpeed::FullSpeed,
            2 => UsbLinkSpeed::HighSpeed,
            3 => UsbLinkSpeed::SuperSpeed,
            _ => UsbLinkSpeed::Unknown,
        }
    };
    let bcd_usb = u16::from_le_bytes([
        connection.device_descriptor[2],
        connection.device_descriptor[3],
    ]);
    Some((speed, flags & CAPABLE_SUPER != 0 || bcd_usb >= 0x0300))
}

#[cfg(test)]
mod tests {
    use super::{is_root_hub_instance_id, UsbLinkSpeed};

    #[test]
    fn root_hub_instance_ids_match_trimmed_ascii_prefix() {
        assert!(is_root_hub_instance_id(r"USB\ROOT_HUB"));
        assert!(is_root_hub_instance_id(r"  usb\root_hub30\4&abc  "));
        assert!(!is_root_hub_instance_id(r"USB\VID_1234&PID_5678\0123"));
        assert!(!is_root_hub_instance_id(r"PCI\USB\ROOT_HUB"));
        assert!(!is_root_hub_instance_id(" "));
        assert!(!is_root_hub_instance_id("usb\\root_hüb"));
    }

    #[test]
    fn is_usb3_matches_only_super_speed_variants() {
        // The requested USB link classification contract treats only SuperSpeed and
        // SuperSpeedPlus as USB 3.x; every other declared state must remain non-USB3.
        for (speed, expected) in [
            (UsbLinkSpeed::Unknown, false),
            (UsbLinkSpeed::LowSpeed, false),
            (UsbLinkSpeed::FullSpeed, false),
            (UsbLinkSpeed::HighSpeed, false),
            (UsbLinkSpeed::SuperSpeed, true),
            (UsbLinkSpeed::SuperSpeedPlus, true),
        ] {
            assert_eq!(speed.is_usb3(), expected, "{speed:?}");
        }
    }
}
