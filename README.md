# WinUsbPool

**여러 USB 저장장치를 하나의 Windows 드라이브로 묶는 Rust + WinFsp 기반 스토리지 풀**

용량과 속도가 서로 다른 USB 메모리와 USB SSD를 함께 사용하고, 탐색기와 응용 프로그램에서는 하나의 드라이브로 접근할 수 있습니다. USB 한 개로 시작하려면 RAID 0을 선택하세요.

> [!WARNING]
> **풀은 백업이 아닙니다.** 중요한 데이터는 별도 디스크나 클라우드에 백업하세요. GUI에서 USB를 포맷하거나 풀을 초기화할 때는 대상 장치와 기존 파일의 백업을 먼저 확인하세요.

## v6 저장 구조

| 위치 | 파일 | 역할 |
|---|---|---|
| USB 멤버의 풀 디렉터리 | `superblock.bin` | 풀과 멤버의 ID, 구성 및 세대 정보를 보관합니다. |
| USB 멤버의 풀 디렉터리 | `meta_core.db.zst` | 멤버에 저장한 압축 메타데이터 스냅샷입니다. |
| USB 멤버의 `data/` | `s-XXXX.bin` | 32 MiB 슬랩의 데이터·패리티를 저장합니다. `XXXX`는 슬랩 ID의 16진수 표기입니다. |
| 로컬 풀 디렉터리 | `crc/m-XXXX/s-YYYY.crc` | 멤버별 클러스터 CRC32C를 로컬 SSD에 보관합니다. `XXXX`는 멤버 ID, `YYYY`는 슬랩 ID의 16진수 표기입니다. |
| 로컬 풀 디렉터리 | `meta_core.db` | 파일·디렉터리, 슬랩 배치, 할당 상태를 관리하는 SQLite DB입니다. |
| 로컬 풀 디렉터리 | `stage_v6.db` | Write-Back에서 로컬 디스크에 스테이징한 쓰기를 보관합니다. |
| 로컬 풀 디렉터리 | `redo_v6.log` | 중단된 슬랩 쓰기를 재생할 때 사용하는 redo 저널입니다. |

WinFsp를 통해 받은 파일 I/O를 v6 엔진이 16 KiB 클러스터와 256 KiB 스트라이프 단위로 배치합니다. RAID 0은 중복 저장 없이 용량을 합칩니다. RAID 5 풀에서는 작은 파일을 서로 다른 멤버에 두 사본으로 저장하고, 큰 순차 쓰기는 패리티가 있는 스트라이프로 배치합니다. 두 배치 방식은 같은 물리 여유 공간을 사용합니다.

로컬 풀 디렉터리에는 USB 스냅샷에 아직 반영되지 않은 메타데이터와 대기 쓰기가 남을 수 있습니다. 풀을 옮기거나 보관할 때는 안전하게 언마운트한 뒤 로컬 풀 디렉터리와 모든 USB 멤버의 풀 디렉터리를 함께 보관하세요.

## 설치와 요구 사항

- Windows x64와 WinFsp 2.2 런타임이 필요합니다.
- **모든 풀 멤버는 NTFS 볼륨에 있어야 합니다.** CLI는 NTFS 볼륨 안의 전용 폴더를 사용할 수 있습니다.
- RAID 5는 서로 다른 물리 디스크의 멤버가 두 개 이상 필요합니다. RAID 0은 한 개부터 사용할 수 있습니다.
- 메타데이터와 캐시는 USB 멤버와 별도의 로컬 디스크에 두고, 캐시 크기에 맞춰 여유 공간을 확보하세요.

[Releases](https://github.com/danbidad/WinUsbPool/releases)에서 MSI를 내려받아 설치하세요. MSI는 WinFsp 런타임 설치를 포함하며 관리자 승인이 필요합니다. CLI 바이너리만 설치했다면 WinFsp를 별도로 설치하세요. MSI에서 WinFsp 설치를 건너뛰려면 `MSIINSTALLWINFSP=0`을 지정하세요.

## GUI 사용법

1. USB를 연결하고 **새 풀 만들기**에서 풀 이름, 드라이브 문자, RAID 모드와 대상 장치를 선택합니다.
2. 포맷 전에 기존 파일을 백업할지 확인합니다. 마법사는 대상 볼륨을 NTFS로 포맷하고 풀에 사용할 폴더 마운트를 구성합니다.
3. 필요에 따라 캐시 모드, RAM·로컬 캐시 크기와 예약 공간을 조정합니다. 생성 직후 마운트하거나 Windows 시작 시 자동 마운트하도록 설정할 수 있습니다.
4. 기존 v6 풀은 USB를 연결한 뒤 **기존 풀 스캔**에서 등록합니다. 로컬 메타데이터를 잃었다면 USB 스냅샷을 사용해 **메타데이터 재구성**을 실행할 수 있습니다.
5. 대시보드에서 풀 상태, 추정 여유 공간, 멤버별 용량, 캐시와 처리량을 확인합니다. 유지보수나 USB 분리 전에는 **안전 언마운트**를 실행하고 완료될 때까지 기다립니다.

기본 마운트 방식은 로컬 드라이브입니다. 필요한 경우 WinFsp 네트워크 드라이브로 마운트할 수 있습니다. GUI는 앱 프로세스에서 풀을 마운트합니다. 창을 닫는 동작은 설정에 따라 트레이 최소화 또는 앱 종료로 이어집니다.

## CLI 빠른 시작

다음 예시는 서로 다른 두 NTFS 볼륨의 전용 폴더에 RAID 5 풀을 만듭니다. `init`은 디스크를 포맷하지 않고 지정한 디렉터리에 풀을 초기화합니다.

```powershell
usbpool.exe scan
usbpool.exe init --disks E:\USB-A\Pool,F:\USB-B\Pool --name WorkPool --meta D:\WinUsbPool\WorkPool --format-version 6 --stripe-kb 256 --compression none
usbpool.exe mount --disks E:\USB-A\Pool,F:\USB-B\Pool --meta D:\WinUsbPool\WorkPool --drive Z:
# 별도 터미널에서 상태 확인
usbpool.exe info --disks E:\USB-A\Pool,F:\USB-B\Pool --meta D:\WinUsbPool\WorkPool
```

- `--format-version 6`과 `--stripe-kb 256`은 기본값이자 유일하게 허용되는 값입니다. `--compression`은 `none`(기본값), `lz4`, `zstd-fast`, `zstd` 중 하나를 선택하며, `mount`와 `bench`도 같은 값을 받습니다. `init --force`는 v6에서 명시적으로 거부됩니다.
- 초기화할 때 `--mode`를 생략하면 RAID 5가 적용됩니다. 멤버 한 개로 초기화하려면 `--mode raid0`을 지정하세요.
- `init`에서 `--meta`를 생략하면 `%LOCALAPPDATA%\winusbpool\pools\<pool-id>`에 로컬 풀 디렉터리를 만듭니다. `mount`와 `info`에 `--meta`만 지정하면 Windows 볼륨에서 해당 풀의 멤버를 검색합니다.
- 마운트 콘솔에서 Ctrl+C를 한 번 누르면 안전 언마운트를 시작합니다. 대기 쓰기가 USB에 반영될 때까지 기다리세요. 두 번째 Ctrl+C는 빠른 종료를 요청하는 비상 경로입니다.
- `daemon`은 Windows에서 IPC 마운트 요청을 처리하고 마운트된 풀을 관리합니다. 관련 `daemon-*` 명령으로 상태, 언마운트 작업, 종료를 관리할 수 있습니다.

## 오프라인 유지보수

풀이 마운트되어 있으면 먼저 안전하게 언마운트하세요. 명령별 옵션은 `usbpool.exe <명령> --help`로 확인할 수 있습니다.

| 명령 | 용도 |
|---|---|
| `compact` | 사용률이 낮은 슬랩의 유효 데이터를 옮기고 빈 슬랩의 물리 공간을 회수합니다. `--threshold-pct` 기본값은 30입니다. |
| `resync` | 다시 연결한 멤버에 동기화가 필요한 스트라이프 행을 복구합니다. |
| `snapshot-meta` | 대기 쓰기를 반영한 뒤 USB 멤버에 메타데이터 스냅샷을 저장합니다. |
| `replace-member` | RAID 5 풀에서 누락된 멤버의 ID를 유지하며 빈 NTFS 대상에 데이터를 복구합니다. |
| `scrub` | 데이터·패리티·미러를 검사하고 중복 정보로 복구할 수 있는 손상을 수리합니다. 검사만 하려면 `--verify-only`를 지정하세요. |
| `rebuild` | USB 멤버에 보관된 스냅샷으로 로컬 메타데이터를 재구성합니다. `--dry-run`으로 결과를 미리 확인할 수 있습니다. |
| `volume` | Windows 볼륨 조회, 파일 검사, 마운트 경로 관리와 NTFS 포맷을 수행합니다. |
| `protect` | 백엔드 폴더의 Defender·Windows Search 제외 및 NTFS 압축 설정을 확인하거나 적용합니다. |
| `bench` | 풀 또는 마운트된 드라이브의 성능을 측정합니다. |

```powershell
usbpool.exe compact --meta D:\WinUsbPool\WorkPool
usbpool.exe snapshot-meta --meta D:\WinUsbPool\WorkPool
usbpool.exe resync --meta D:\WinUsbPool\WorkPool
usbpool.exe replace-member --meta D:\WinUsbPool\WorkPool --member-id 1 --new-disk G:\USB-C\Pool
```

위 명령은 각각 독립적인 예시입니다. 멤버를 다시 연결했으면 `resync`를, 기존 멤버가 빠져 있고 새 장치가 필요하면 `replace-member`를 사용하세요. 교체할 ID는 0부터 시작하며 `info`로 멤버 상태를 먼저 확인하세요. 교체 후에는 이전 멤버를 분리해 두세요.

파일을 삭제하면 할당에서 해제된 공간을 이후 쓰기에 재사용할 수 있습니다. USB의 물리 사용량은 슬랩이 비워져 제거될 때 줄어듭니다. 부분적으로 사용 중인 슬랩의 물리 공간을 회수하려면 오프라인에서 `compact`를 실행하세요.

RAID 5에서 멤버 하나가 빠진 상태로 읽기 전용 복구 마운트를 하려면 `--degraded`와 `--read-only`를 함께 지정하세요. 모든 멤버가 연결된 풀을 읽기 전용으로 열 때는 `--read-only`만 지정합니다.

```powershell
usbpool.exe mount --meta D:\WinUsbPool\WorkPool --drive Z: --degraded --read-only
```

스냅샷으로 재구성하면 마지막 유효 스냅샷 이후의 변경 사항이 누락될 수 있습니다. 손실 범위와 복구 결과를 확인하세요. `rebuild --allow-partial`을 지정하면 일부 데이터가 복구되지 않아도 종료 코드가 성공일 수 있습니다.

## 캐시와 용량 설정

| 설정 | CLI 초기화 기본값 | 옵션 |
|---|---:|---|
| 쓰기 모드 | Write-Back | `--cache-mode write-back` 또는 `--cache-mode write-through` |
| RAM L1 캐시 | 512 MiB | `--ram-cache-mb` |
| 로컬 L2 캐시 | 4096 MiB | `--cache-mb`. `0`은 로컬 디스크로 쓰기를 넘기는 스필오버를 끕니다. |
| USB 예약 공간 | 15% | `--reserve-pct`. 0–50% 범위입니다. |

Write-Back은 쓰기를 캐시에 받아 USB로 내보냅니다. 전원 차단이나 강제 종료가 발생하면 아직 확정되지 않은 최근 쓰기가 유실될 수 있습니다. 쓰기 반환 전에 USB 반영을 우선하려면 Write-Through를 선택하세요. 지속 쓰기 속도와 안전 언마운트 시간은 USB 성능과 대기 쓰기 양에 따라 달라집니다.

## 문제 해결

| 증상 | 확인할 사항 |
|---|---|
| 마운트 실패 | WinFsp 설치, 드라이브 문자 충돌, 멤버 연결과 NTFS 여부, 로컬 메타데이터 경로를 확인합니다. |
| 풀이 검색되지 않음 | `scan`을 실행하고, 전용 폴더에 풀을 만들었다면 `--extra-dirs`로 해당 폴더를 지정합니다. |
| 멤버 누락 또는 I/O 오류 | 장치를 다시 연결하고 `info`로 상태를 확인합니다. 복구가 필요하면 증상에 맞춰 `resync`, `replace-member` 또는 `scrub`을 사용합니다. |
| 로컬 메타데이터 유실 | 멤버를 연결하고 GUI **메타데이터 재구성** 또는 CLI `rebuild`로 스냅샷을 찾습니다. |
| 쓰기가 느려짐 | 로컬 캐시 여유 공간과 대기 쓰기, USB 포트·허브·컨트롤러의 공유 대역폭을 확인합니다. |

풀 사용 중에는 백엔드 파일을 직접 편집·이동·삭제하거나 멤버 볼륨을 포맷하지 마세요. 파일 백업은 마운트된 드라이브에서 사용자 파일을 복사하고, 풀 자체는 안전 언마운트 뒤 보관하세요. 같은 풀을 여러 프로세스나 PC에서 동시에 쓰기 마운트하면 데이터가 손상될 수 있습니다.

GUI 바이너리에는 빌드일 기준 6개월의 사용 기한이 포함됩니다. 기한이 지나면 주요 작업이 제한됩니다. **업데이트** 창에서 GitHub Releases의 최신 서명 버전을 확인할 수 있습니다.

## 소스에서 빌드

Rust stable, MSVC C++ 빌드 도구와 WinFsp 개발 파일이 필요합니다. GUI에는 Node.js와 npm이 필요하며, MSI 패키징에는 WiX v3와 WinFsp MSI 리소스가 추가로 필요합니다.

```powershell
cargo build --release -p usbpool-cli
# CLI 결과: target\release\usbpool.exe
cargo test --workspace

cd crates\winusbpool-gui\ui
npm ci
npm run tauri dev
# GUI와 MSI 패키징
npm run tauri build
```

MSI를 빌드할 때는 먼저 CLI 릴리스 바이너리를 빌드하세요. WinFsp 설치 파일과 WiX 템플릿은 [설치 패키징 문서](installer/README.md)에 설명되어 있습니다.

## 프로젝트 구성

| 경로 | 역할 |
|---|---|
| `crates/usbpool-app` | CLI와 GUI의 설정, 풀 열기와 마운트 종료 로직 |
| `crates/usbpool-core` | v6 풀 엔진, 슬랩·캐시·메타데이터·복구 |
| `crates/usbpool-fs` | WinFsp 파일시스템 어댑터 |
| `crates/usbpool-cli` | CLI와 Windows 마운트 데몬 |
| `crates/usbpool-win` | Windows 볼륨, USB 토폴로지, 핫플러그와 관리자 작업 |
| `crates/winusbpool-gui` | Tauri 2 GUI와 TypeScript UI |
| `installer` | MSI 템플릿과 패키징 문서 |

## 라이선스

이 프로젝트는 [MIT License](LICENSE)로 배포됩니다. WinFsp는 해당 프로젝트의 라이선스와 배포 조건을 따릅니다.
