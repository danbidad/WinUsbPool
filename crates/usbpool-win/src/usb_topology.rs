//! Best-effort USB disk ancestry and negotiated hub-port speed.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs::{self, OpenOptions},
    io::Write,
    mem,
    path::PathBuf,
    ptr::null_mut,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use usbpool_core::device_id::windows::{
    interface_instance, present_interfaces, usb_ancestry, GUID_DEVINTERFACE_USB_HUB,
};
use windows_sys::Win32::{
    Devices::{
        DeviceAndDriverInstallation::{CM_Get_DevNode_PropertyW, CM_Get_Parent},
        Properties::{DEVPKEY_Device_ContainerId, DEVPROP_TYPE_GUID},
        Usb::{IOCTL_USB_GET_PORT_CONNECTOR_PROPERTIES, USB_PORT_CONNECTOR_PROPERTIES},
    },
    Foundation::GENERIC_WRITE,
    System::{
        Ioctl::{FILE_DEVICE_UNKNOWN, GUID_DEVINTERFACE_DISK},
        Registry::{REG_DWORD, REG_SZ},
        IO::DeviceIoControl,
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

pub fn normalize_hub_id(hub_id: &str) -> String {
    hub_id.trim().to_ascii_uppercase()
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct CompanionHubEvidence {
    pub hub_id: String,
    pub companion_hub_id: String,
    pub companion_symlink: String,
    pub port: u32,
    pub companion_port: u32,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct CompanionHubSuggestion {
    pub hub_id: String,
    pub candidate_hub_id: String,
    pub container_id: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct CompanionHubDiagnostics {
    /// Each verified hub ID maps to the lexicographically first ID in its group.
    pub aliases: BTreeMap<String, String>,
    pub evidence: Vec<CompanionHubEvidence>,
    pub suggestions: Vec<CompanionHubSuggestion>,
}

/// Discover companion port mappings and suggestions for currently present hubs.
pub fn inspect_companion_hubs() -> CompanionHubDiagnostics {
    let Ok(_quiet) = crate::win::QuietVolumes::new() else {
        return CompanionHubDiagnostics::default();
    };
    let hubs = present_hubs();
    let locations = hubs
        .keys()
        .filter_map(|&node| {
            let mut parent = 0;
            if unsafe { CM_Get_Parent(&mut parent, node, 0) } != CR_SUCCESS
                || !hubs.contains_key(&parent)
            {
                return None;
            }
            Some((node, (parent, usb_port_number(node)?)))
        })
        .collect::<HashMap<_, _>>();
    let diagnostics = companion_hub_diagnostics(
        &hubs,
        &locations,
        |parent, port| {
            open_device(&hubs[&parent].interface, GENERIC_WRITE)
                .map(|handle| {
                    (0..=u16::MAX)
                        .map_while(|index| query_companion_port(&handle, port, index))
                        .collect()
                })
                .unwrap_or_default()
        },
        container_id,
    );
    log_companion_evidence(&diagnostics.evidence);
    diagnostics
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
    aliases: &BTreeMap<String, String>,
    mut hub_id: impl FnMut(&'a VolumeInfo) -> Option<&'a str>,
) -> BTreeMap<String, Vec<&'a VolumeInfo>> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for volume in volumes {
        if let Some(hub) = hub_id(volume).filter(|hub| !hub.trim().is_empty()) {
            let id = normalize_hub_id(hub);
            groups
                .entry(aliases.get(&id).cloned().unwrap_or(id))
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
    analyze_usb_hub_groups_by(
        volumes,
        &volume_companion_aliases(volumes),
        detected_usb_hub_id,
    )
}

fn volume_companion_aliases(volumes: &[VolumeInfo]) -> BTreeMap<String, String> {
    if volumes
        .iter()
        .any(|volume| volume.usb_hub_is_external && detected_usb_hub_id(volume).is_some())
    {
        inspect_companion_hubs().aliases
    } else {
        BTreeMap::new()
    }
}

pub(crate) fn analyze_usb_hub_groups_by<'a>(
    volumes: &'a [VolumeInfo],
    aliases: &BTreeMap<String, String>,
    hub_id: impl FnMut(&'a VolumeInfo) -> Option<&'a str>,
) -> HashMap<String, u32> {
    hub_groups(volumes, aliases, hub_id)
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
    for (hub, volumes) in hub_groups(
        volumes,
        &volume_companion_aliases(volumes),
        detected_usb_hub_id,
    ) {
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

fn present_hubs() -> HashMap<DevInst, Hub> {
    present_interfaces(&GUID_DEVINTERFACE_USB_HUB)
        .into_iter()
        .filter_map(|interface| {
            let (devinst, instance_id) = interface_instance(&interface)?;
            Some((
                devinst,
                Hub {
                    instance_id: normalize_hub_id(&instance_id),
                    name: hub_name(devinst),
                    interface,
                },
            ))
        })
        .collect()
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
        let hubs = present_hubs();
        Self { disks, hubs }
    }

    fn inspect(&self, disk_number: u32) -> Option<UsbTopologyInfo> {
        let disk = *self.disks.get(&disk_number)?;
        let (child, parent) = usb_ancestry(disk, |parent| self.hubs.contains_key(&parent))??;
        let hub = &self.hubs[&parent];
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
        Some(info)
    }
}

const CR_SUCCESS: u32 = 0;
const CR_BUFFER_SMALL: u32 = 0x1a;

fn container_id(node: DevInst) -> Option<uuid::Uuid> {
    let mut bytes = [0u8; 16];
    let mut length = bytes.len() as u32;
    let mut kind = 0;
    let status = unsafe {
        CM_Get_DevNode_PropertyW(
            node,
            &DEVPKEY_Device_ContainerId,
            &mut kind,
            bytes.as_mut_ptr(),
            &mut length,
            0,
        )
    };
    let id = uuid::Uuid::from_bytes_le(bytes);
    (status == CR_SUCCESS && kind == DEVPROP_TYPE_GUID && length == 16 && !id.is_nil())
        .then_some(id)
}

fn interface_key(link: &str) -> String {
    let link = link.trim();
    normalize_hub_id(
        link.strip_prefix(r"\\?\")
            .or_else(|| link.strip_prefix(r"\??\"))
            .unwrap_or(link),
    )
}

fn vid_pid(id: &str) -> Option<(&str, &str)> {
    let hardware = id.strip_prefix("USB\\")?.split('\\').next()?;
    let vid = hardware
        .split('&')
        .find_map(|part| part.strip_prefix("VID_"))?;
    let pid = hardware
        .split('&')
        .find_map(|part| part.strip_prefix("PID_"))?;
    Some((vid, pid))
}

fn companion_hub_diagnostics(
    hubs: &HashMap<DevInst, Hub>,
    locations: &HashMap<DevInst, (DevInst, u32)>,
    mut query: impl FnMut(DevInst, u32) -> Vec<(String, u32)>,
    mut container: impl FnMut(DevInst) -> Option<uuid::Uuid>,
) -> CompanionHubDiagnostics {
    let interfaces: HashMap<_, _> = hubs
        .iter()
        .map(|(&node, hub)| {
            let path = from_wide(&hub.interface);
            (interface_key(&path.to_string_lossy()), node)
        })
        .collect();
    let mut result = CompanionHubDiagnostics::default();
    for (&node, &(parent, port)) in locations {
        for (symlink, companion_port) in query(parent, port) {
            let Some(&companion_parent) = interfaces.get(&interface_key(&symlink)) else {
                continue;
            };
            if companion_parent == parent || companion_port == 0 {
                continue;
            }
            // The returned link names the parent of the companion, so also
            // require a currently enumerated child hub on the exact port.
            let mut children = locations.iter().filter_map(|(&child, &location)| {
                (location == (companion_parent, companion_port)).then_some(child)
            });
            let Some(other) = children.next().filter(|_| children.next().is_none()) else {
                continue;
            };
            let first = &hubs[&node].instance_id;
            let second = &hubs[&other].instance_id;
            if first == second {
                continue;
            }
            result.evidence.push(CompanionHubEvidence {
                hub_id: first.clone(),
                companion_hub_id: second.clone(),
                companion_symlink: symlink,
                port,
                companion_port,
            });
            let first_key = result.aliases.get(first).unwrap_or(first);
            let second_key = result.aliases.get(second).unwrap_or(second);
            let canonical = first_key.min(second_key).clone();
            let replaced = first_key.max(second_key).clone();
            for value in result
                .aliases
                .values_mut()
                .filter(|value| **value == replaced)
            {
                value.clone_from(&canonical);
            }
            result.aliases.insert(first.clone(), canonical.clone());
            result.aliases.insert(second.clone(), canonical);
        }
    }
    result.evidence.sort();
    result.evidence.dedup();

    let mut containers = BTreeMap::<_, Vec<&str>>::new();
    for (&node, hub) in hubs {
        if let Some(id) = container(node).filter(|_| vid_pid(&hub.instance_id).is_some()) {
            containers.entry(id).or_default().push(&hub.instance_id);
        }
    }
    for (container_id, mut ids) in containers {
        ids.sort_unstable();
        for (index, &first) in ids.iter().enumerate() {
            for &second in &ids[index + 1..] {
                let first_key = result.aliases.get(first).map_or(first, String::as_str);
                let second_key = result.aliases.get(second).map_or(second, String::as_str);
                if first_key != second_key && vid_pid(first) != vid_pid(second) {
                    result.suggestions.push(CompanionHubSuggestion {
                        hub_id: first.into(),
                        candidate_hub_id: second.into(),
                        container_id: container_id.to_string(),
                    });
                }
            }
        }
    }
    result
}

fn log_companion_evidence(evidence: &[CompanionHubEvidence]) {
    static LOGGED: Mutex<BTreeSet<CompanionHubEvidence>> = Mutex::new(BTreeSet::new());
    let current: BTreeSet<_> = evidence.iter().cloned().collect();
    let Ok(mut logged) = LOGGED.lock() else {
        return;
    };
    logged.retain(|item| current.contains(item));
    for item in current.difference(&logged).cloned().collect::<Vec<_>>() {
        let Some(directory) = std::env::var_os("LOCALAPPDATA")
            .filter(|path| !path.is_empty())
            .map(|path| PathBuf::from(path).join(usbpool_core::config::APP_DATA_DIR))
        else {
            return;
        };
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let entry = format!(
            "[unix {}.{:03}] usb_companion_hub: {:?} + {:?}, symlink {:?}, port {} -> {}\n",
            elapsed.as_secs(),
            elapsed.subsec_millis(),
            item.hub_id,
            item.companion_hub_id,
            item.companion_symlink,
            item.port,
            item.companion_port,
        );
        if fs::create_dir_all(&directory)
            .and_then(|()| {
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(directory.join("gui.log"))
            })
            .and_then(|mut file| file.write_all(entry.as_bytes()))
            .is_ok()
        {
            logged.insert(item);
        }
    }
}

fn query_companion_port(hub: &Handle, port: u32, index: u16) -> Option<(String, u32)> {
    type Properties = USB_PORT_CONNECTOR_PROPERTIES;
    const NAME_OFFSET: usize = mem::offset_of!(Properties, CompanionHubSymbolicLinkName);
    let mut header = Properties {
        ConnectionIndex: port,
        CompanionIndex: index,
        ..Default::default()
    };
    hub_query(hub, IOCTL_USB_GET_PORT_CONNECTOR_PROPERTIES, &mut header)?;
    let length = header.ActualLength as usize;
    if !(mem::size_of::<Properties>()..=64 * 1024).contains(&length) {
        return None;
    }
    let mut words = vec![0u32; length.div_ceil(4)];
    let raw = words.as_mut_ptr().cast::<u8>();
    unsafe {
        raw.cast::<Properties>().write(Properties {
            ConnectionIndex: port,
            CompanionIndex: index,
            ..Default::default()
        })
    };
    let returned = hub_query_buffer(
        hub,
        IOCTL_USB_GET_PORT_CONNECTOR_PROPERTIES,
        raw,
        length as u32,
    )?;
    if returned < NAME_OFFSET + 2 {
        return None;
    }
    let header = unsafe { raw.cast::<Properties>().read() };
    let actual = header.ActualLength as usize;
    if actual > returned
        || actual < NAME_OFFSET + 2
        || (actual - NAME_OFFSET) % 2 != 0
        || header.ConnectionIndex != port
        || header.CompanionPortNumber == 0
    {
        return None;
    }
    let name = unsafe {
        std::slice::from_raw_parts(
            raw.add(NAME_OFFSET).cast::<u16>(),
            (actual - NAME_OFFSET) / 2,
        )
    };
    let end = name.iter().position(|&unit| unit == 0)?;
    let link = String::from_utf16(&name[..end]).ok()?;
    (!link.trim().is_empty()).then_some((link, u32::from(header.CompanionPortNumber)))
}

// Narrow cfgmgr32.h binding for hub names and USB port numbers.
#[link(name = "cfgmgr32")]
extern "system" {
    fn CM_Get_DevNode_Registry_PropertyW(
        instance: DevInst,
        property: u32,
        data_type: *mut u32,
        buffer: *mut u8,
        length: *mut u32,
        flags: u32,
    ) -> u32;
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
            instance,
            property,
            &mut data_type,
            null_mut(),
            &mut length,
            0,
        )
    };
    if !matches!(status, CR_SUCCESS | CR_BUFFER_SMALL) || length == 0 || length % 2 != 0 {
        return None;
    }
    let mut buffer = vec![0u16; (length / 2) as usize];
    let status = unsafe {
        CM_Get_DevNode_Registry_PropertyW(
            instance,
            property,
            &mut data_type,
            buffer.as_mut_ptr().cast(),
            &mut length,
            0,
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
    hub_query_buffer(hub, code, raw, length)
}

fn hub_query_buffer(hub: &Handle, code: u32, raw: *mut u8, length: u32) -> Option<usize> {
    let mut returned = 0;
    let status = unsafe {
        DeviceIoControl(
            hub.0,
            code,
            raw.cast(),
            length,
            raw.cast(),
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
    use super::*;

    fn hub(instance_id: &str, path: &str) -> Hub {
        Hub {
            instance_id: normalize_hub_id(instance_id),
            name: None,
            interface: path.encode_utf16().chain([0]).collect(),
        }
    }

    #[test]
    fn companion_merge_requires_exact_present_interface_and_port() {
        let hubs = HashMap::from([
            (1, hub(r"USB\ROOT_HUB30\1", r"\\?\root-a")),
            (2, hub(r"USB\ROOT_HUB20\2", r"\\?\root-b")),
            (3, hub(r" usb\vid_1000&pid_2000\a ", "hub-a")),
            (4, hub(r"USB\VID_1001&PID_2001\B", "hub-b")),
        ]);
        let locations = HashMap::from([(3, (1, 1)), (4, (2, 7))]);
        let shared_container = |_| Some(uuid::Uuid::from_u128(1));
        for (link, port) in [("root-b-extra", 7), ("root-b", 8), ("", 7)] {
            let result = companion_hub_diagnostics(
                &hubs,
                &locations,
                |parent, _| {
                    if parent == 1 {
                        vec![(link.into(), port)]
                    } else {
                        vec![]
                    }
                },
                shared_container,
            );
            assert!(result.aliases.is_empty());
            assert!(result.evidence.is_empty());
            assert_eq!(result.suggestions.len(), 1);
        }
        let result = companion_hub_diagnostics(
            &hubs,
            &locations,
            |parent, _| {
                if parent == 1 {
                    vec![("ROOT-B".into(), 7)]
                } else {
                    vec![]
                }
            },
            shared_container,
        );
        assert_eq!(result.aliases[&hubs[&4].instance_id], hubs[&3].instance_id);
        assert!(result.suggestions.is_empty());
        assert_eq!(
            result.evidence,
            [CompanionHubEvidence {
                hub_id: hubs[&3].instance_id.clone(),
                companion_hub_id: hubs[&4].instance_id.clone(),
                companion_symlink: "ROOT-B".into(),
                port: 1,
                companion_port: 7,
            }]
        );
    }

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
