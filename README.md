# WinUsbPool

**여러 개의 USB 저장장치를 하나의 Windows 드라이브로 묶는 Rust + WinFsp 기반 스토리지 풀**

WinUsbPool은 용량과 속도가 서로 다른 USB 메모리·USB SSD를 하나의 풀로 구성하고, 로컬 SSD 캐시와 압축·패킹·자동 티어링을 결합해 실제 사용 성능을 끌어올리는 Windows용 가상 파일시스템입니다. 32 GB, 64 GB, 128 GB처럼 크기가 다른 장치도 함께 사용할 수 있으며, USB 한 개만으로도 풀을 만들 수 있습니다.

> [!WARNING]
> **이 소프트웨어는 아직 초기 버전(0.4.2)입니다. 풀은 백업이 아닙니다.**
> RAID 0 구성에서는 멤버 하나만 분리되거나 손상돼도 풀 전체 데이터를 잃을 수 있습니다. 중요한 데이터는 반드시 별도의 물리 디스크나 클라우드에 백업하세요. GUI의 풀 생성·멤버 추가·포맷 기능은 선택한 USB의 기존 데이터를 삭제할 수 있습니다.

## 주요 특징

- **이종 USB 용량 합산** — 멤버별 예약 공간을 제외한 사용 가능 용량을 하나의 드라이브로 제공합니다. 특정 멤버의 용량에 맞춰 전체 용량이 잘리지 않습니다.
- **RAID 0 / RAID 5** — 기본은 성능과 용량 중심의 RAID 0이며, CLI에서는 XOR 패리티 기반 RAID 5를 선택할 수 있습니다. RAID 5도 백업을 대체하지 않습니다.
- **로컬 SSD 하이브리드 캐시** — RAM L1 캐시와 로컬 디스크 L2 캐시가 쓰기를 먼저 받고, 백그라운드에서 USB로 내보냅니다.
- **작은 파일 최적화** — 작은 파일은 꼬리 조각과 압축 팩(`.pak`)으로 묶어 USB의 랜덤 쓰기와 파일 수 폭증을 줄입니다.
- **자동 Hot/Cold 티어링** — 자주 수정되는 파일이나 데이터베이스류 파일을 SSD로 승격하고, 오래 사용하지 않으면 다시 USB로 내립니다.
- **로컬 디스크 / 네트워크 드라이브 마운트** — 기본은 로컬 드라이브 문자 마운트입니다. 네트워크 드라이브 모드를 선택하면 WinFsp 네트워크 볼륨으로 노출되어 Defender 실시간 검사로 인한 쓰기 지연을 줄일 수 있습니다.
- **USB 수명 보호** — 기본 15% Over-Provisioning 예약(CLI 기준), Zstd/LZ4 압축, 순차 Append 중심 기록, 쓰기 유예, USB 속도 제한·쿨다운을 지원합니다.
- **동적 멤버 관리** — 풀이 오프라인일 때 USB 추가, 데이터 대피 후 제거, 용량 재분배를 수행할 수 있습니다.
- **복구·검증 도구** — 멤버에 보관되는 메타데이터 백업/저널(v2 헤더·푸터 검증)로 `rebuild`, 중복본·패리티·로컬 캐시(`--include-local-cache`) 기반 `scrub`, 쓰기를 차단하는 읽기 전용 마운트(`--read-only`, `--degraded`)와 종료 백업 필수 옵션(`--require-usb-backup`)을 제공합니다.
- **GUI와 CLI** — Windows 트레이 GUI에서 풀 생성·마운트·상태 확인·유지보수를 할 수 있고, 같은 기능을 상당 부분 CLI로 자동화할 수 있습니다.
- **유저 모드 파일시스템** — 별도 커널 드라이버를 직접 개발하지 않고 [WinFsp](https://winfsp.dev/) 위에서 동작합니다. 드라이브로 마운트되지만 실제 데이터는 각 USB의 파일과 로컬 메타데이터로 저장됩니다. 블록 장치 수준의 하드웨어 RAID가 아니라 파일 단위로 조각을 배치하는 소프트웨어 풀입니다.

## 동작 구조

```text
                 Windows 탐색기 / 응용 프로그램
                            │
                       Z: 같은 드라이브
                            │
                     WinFsp + WinUsbPool
                            │
              ┌─────────────┴─────────────┐
              │                           │
        로컬 SSD 메타/캐시               USB 멤버들
        meta.db, tails/, stage/         pool.json
                                        data/.../*.shd
                                        packs/.../*.pak
                                        meta_backups/
```

- **멤버 매니페스트**: 각 멤버의 `pool.json`에 풀 ID, 멤버 ID, RAID 모드, 캐시·압축 설정 등이 기록됩니다.
- **데이터 조각**: 큰 파일은 스트라이프 단위로 나뉘어 `data/<xx>/<file-id>.shd`에 저장됩니다.
- **작은 파일 팩**: 함께 묶인 작은 파일은 `packs/<xx>/<pack-id>.pak`에 순차 저장됩니다.
- **로컬 메타데이터**: 기본 위치는 `%LOCALAPPDATA%\winusbpool\pools\<pool-id>`이며, SQLite `meta.db`, 꼬리 조각(`tails/`), Write-Back 스테이지(`stage/`)가 놓입니다. GUI에서는 이 위치를 풀 저장소로 관리합니다.
- **메타데이터 사본**: 각 멤버의 `meta_backups/`에 스냅숏과 델타 저널이 저장되어 로컬 메타데이터를 잃었을 때 재구성에 사용됩니다.

> **로컬 메타데이터와 캐시도 풀의 일부입니다.** USB만 남기고 로컬 풀 저장소를 지우면 일부 데이터가 복구되지 않을 수 있습니다. 특히 SSD에만 아직 내려가지 않은 Hot/스테이지 데이터는 USB 백업만으로 복원할 수 없습니다.

## 요구 사항

### 실행

- Windows x64 및 WinFsp 2.2 런타임
- 풀의 메타데이터와 캐시를 둘 로컬 디스크 여유 공간
- USB 멤버는 풀 전용으로 사용할 수 있는 장치 또는 폴더

MSI 설치 관리자는 WinFsp 2.2 MSI를 함께 설치합니다. WinFsp 설치를 포함하므로 설치 시 관리자 승인이 필요합니다. WinFsp 없이 미리 설치된 CLI 바이너리를 배포하는 경우에는 WinFsp를 별도로 설치해야 합니다.

### 소스 빌드

- Rust stable toolchain (Edition 2021)
- MSVC C++ 빌드 도구
- WinFsp 2.2 런타임 및 빌드에 필요한 WinFsp 개발 파일
- GUI/MSI 빌드: Node.js, npm, Tauri 2 CLI
- MSI 빌드: WiX v3와 `installer/resources/winfsp-2.2.26323.msi`

## 설치와 GUI 사용법

### 1. 설치

[Releases](https://github.com/danbidad/WinUsbPool/releases)에서 MSI를 내려받아 설치합니다. 아직 릴리스가 게시되지 않았다면 아래 [소스에서 빌드](#소스에서-빌드) 절차를 사용하세요. 설치 후 WinUsbPool을 실행하고 트레이 아이콘에서 창을 열 수 있습니다.

### 2. 풀 만들기

1. 풀로 사용할 USB를 모두 연결합니다. **기존 파일은 먼저 다른 곳에 백업하세요.**
2. **새 풀 만들기**에서 이름과 드라이브 문자를 정하고 USB를 선택합니다.
3. 기존 파일 백업 옵션을 확인합니다. GUI 마법사는 선택한 볼륨을 exFAT로 포맷하고 풀 전용 폴더 마운트를 구성합니다.
4. 고급 옵션에서 예약률, 압축, 캐시 모드, RAM/로컬 캐시 크기, USB 속도 제한, 자동 티어링을 조정합니다.
5. 작업 내용을 확인하고 풀을 만듭니다. 생성 직후 마운트와 Windows 시작 시 자동 마운트도 선택할 수 있습니다.

> GUI 풀 생성 마법사의 **풀 구성**에서 RAID 0 또는 RAID 5를 선택할 수 있습니다. RAID 5에는 서로 다른 물리 디스크의 USB 볼륨이 최소 2개 필요합니다.

### 3. 기존 풀 연결

다른 PC에서 사용하던 풀이라면 USB를 모두 연결한 뒤 **기존 풀 스캔**을 실행합니다. 로컬 메타데이터가 함께 남아 있으면 등록해서 바로 사용할 수 있습니다. 메타데이터가 없거나 손상됐다면 **메타데이터 재구성**을 실행해 멤버의 백업과 데이터 조각에서 복구를 시도합니다.

### 4. 평소 사용과 종료

- 마운트된 드라이브는 일반 드라이브처럼 탐색기와 응용 프로그램에서 사용합니다.
- USB를 임의로 뽑기 전에 반드시 풀을 **언마운트**하세요. 정상 언마운트는 대기 중인 일반 파일 데이터를 USB로 내보냅니다. Hot 티어까지 모두 내리려면 CLI의 `--drain-hot-on-unmount`가 필요할 수 있습니다.
- 창을 닫는 동작은 설정에 따라 트레이 최소화 또는 종료가 될 수 있습니다. 종료 전 마운트 상태와 대기 쓰기를 확인하세요.
- 대시보드에서 용량, RAM/L2 캐시, 압축 절감량, 대기 쓰기, 처리량을 확인할 수 있습니다.

## CLI 빠른 시작

아래 예에서는 각 USB에 이미 만든 전용 폴더를 멤버로 사용합니다. CLI `init`은 GUI와 달리 볼륨을 포맷하지 않고 지정한 폴더 아래에 `pool.json`, `data/`, `packs/`, `meta_backups/`를 생성합니다. 기존 파일이 있는 폴더와 섞지 말고 전용 폴더를 사용하세요.

```powershell
# 연결된 풀 검색
usbpool.exe scan

# RAID 0 풀 초기화 (폴더는 미리 만들어 두거나 init이 만들도록 할 수 있음)
usbpool.exe init `
  --disks E:\USB-A\Pool,F:\USB-B\Pool `
  --name WorkPool `
  --meta D:\WinUsbPool\WorkPool

# Z: 드라이브로 마운트
usbpool.exe mount `
  --disks E:\USB-A\Pool,F:\USB-B\Pool `
  --meta D:\WinUsbPool\WorkPool `
  --drive Z:

# 상태와 용량 확인
usbpool.exe info --disks E:\USB-A\Pool,F:\USB-B\Pool --meta D:\WinUsbPool\WorkPool
```

`--meta`를 생략하면 `%LOCALAPPDATA%\winusbpool\pools\<pool-id>`가 사용됩니다. `--disks`를 생략하고 `--meta`를 지정하면, 로컬 메타데이터의 멤버 정보를 기준으로 Windows 볼륨에서 멤버를 찾습니다. 일부 유지보수 명령은 `--extra-dirs`로 검색 폴더를 추가할 수 있습니다.

마운트 중에는 콘솔에 `Press Ctrl+C to unmount.`가 표시됩니다. **Ctrl+C 한 번**으로 정상 언마운트를 시작하고, 대기 데이터 기록이 끝날 때까지 기다리세요. 두 번째 Ctrl+C는 더 빠른 종료를 요청하는 비상 경로입니다.

### 자주 쓰는 명령

| 명령 | 용도 |
|---|---|
| `scan` | Windows 볼륨과 추가 폴더에서 기존 풀 검색 |
| `info` | 풀 설정, 멤버 상태, 캐시·용량·압축 정보 출력 |
| `mount` | 드라이브 문자로 마운트 |
| `add-member` | 오프라인 풀에 새 멤버 등록 |
| `remove-member` | 데이터를 다른 멤버로 대피시킨 후 멤버 제거 |
| `rebalance` | 오프라인 풀의 데이터를 멤버들에 재분배 |
| `scrub` | 스트라이프·팩·패리티 검사 및 복구 가능한 손상 복구 |
| `rebuild` | 멤버 백업과 복구 프레임에서 로컬 메타데이터 재구성 |
| `volume` | Windows 볼륨 조회, 데이터 검사, 폴더/드라이브 문자 마운트, exFAT 포맷 |
| `protect` | Defender·Windows Search 제외 및 NTFS 압축 상태 확인/적용 |
| `bench` | 풀 모드나 마운트된 드라이브의 성능 측정 |
| `daemon`, `daemon-*` | GUI가 사용하는 마운트 데몬 실행·상태 확인·중지 |

각 명령의 정확한 옵션은 `usbpool.exe <명령> --help`로 확인하세요.

### 멤버 관리 예시

멤버 추가·제거·재분배는 **풀이 오프라인일 때** 수행합니다.

```powershell
# 새 USB의 전용 폴더를 추가
usbpool.exe add-member --meta D:\WinUsbPool\WorkPool --new-disk G:\USB-C\Pool

# 멤버 ID 또는 경로로 제거 (제거 대상 데이터는 다른 멤버로 대피)
usbpool.exe remove-member --meta D:\WinUsbPool\WorkPool --remove 2

# 추가/제거 후 데이터 재분배
usbpool.exe rebalance --meta D:\WinUsbPool\WorkPool

# 무결성 검사와 복구
usbpool.exe scrub --meta D:\WinUsbPool\WorkPool
```

멤버가 빠진 상태에서 데이터를 읽어야 한다면 읽기 전용 복구 모드(`degraded`)를 사용할 수 있습니다. 모든 멤버가 연결된 상태에서도 원본을 건드리지 않고 안전하게 읽으려면 `--read-only`를 사용하세요.

```powershell
# 멤버 누락 시 읽기 전용 복구 마운트
usbpool.exe mount --meta D:\WinUsbPool\WorkPool --drive Z: --degraded

# 모든 멤버가 연결된 상태에서 원본 보존용 읽기 전용 마운트
usbpool.exe mount --meta D:\WinUsbPool\WorkPool --drive Z: --read-only

# 정상 언마운트 시 USB 메타데이터 백업 실패를 오류로 처리
usbpool.exe mount --meta D:\WinUsbPool\WorkPool --drive Z: --require-usb-backup

# USB 멤버 외에 로컬 SSD stage/tail 캐시까지 함께 검사
usbpool.exe scrub --meta D:\WinUsbPool\WorkPool --include-local-cache
```

이 모드는 누락된 멤버의 데이터까지 복구해 주지 않습니다. 읽을 수 있는 데이터를 대피시키는 용도로 사용하세요.

## 캐시와 수명 보호 설정

| 설정 | CLI 기본값 | 설명 |
|---|---:|---|
| RAM L1 캐시 | 512 MiB | `--ram-cache-mb` |
| 로컬 L2 캐시 | 4096 MiB | `--cache-mb`, `0`이면 RAM-only이며 로컬 스필오버와 자동 티어링 비활성화 |
| 쓰기 캐시 모드 | `write-back` | 빠른 대신 전원 차단·강제 종료 시 유실 위험이 더 큼 |
| 쓰기 유예 | 15초 | 짧은 시간의 반복 쓰기를 모아 USB 기록 횟수 감소 |
| 예약 공간 | 15% | `--reserve-pct`, 0–50% |
| 압축 | Zstd level 3 | `zstd`, `lz4`, `none` |
| USB 3.x 속도 제한 | 100% | 1–100%, 낮출수록 USB 발열·부하를 줄일 수 있음 |
| Hot/Cold 티어링 | 켜짐 | 로컬 L2 캐시가 켜져 있어야 동작 |
| 핫 티어 상한 | 4096 MiB | `--hot-tier-mb`, 핫 파일 최대 크기는 기본 512 MiB |

캐시 크기와 유예 시간은 성능·로컬 디스크 사용량·전원 장애 시 위험 사이의 trade-off입니다. 느린 USB나 발열이 문제라면 속도 제한을 100%보다 낮추고, 쓰기 지연을 감수하더라도 안전성을 높이고 싶다면 `write-through`와 작은 L2 캐시를 검토하세요.

### 탐색기에서 여러 파일 삭제하기

v4 풀에서 쓰기 캐시 모드를 `write-back`으로 설정하면 풀 설정에서 다음 옵션을 선택할 수 있습니다. 설정을 저장한 뒤 다시 마운트하면 탐색기에서 풀의 파일을 삭제할 때 적용됩니다.

| 설정 | 파일별 삭제 처리에서 기다리는 작업 | 주의점 |
|---|---|---|
| 기본 | 로컬 DB 동기화와 USB 복제 완료 후 | 파일별로 USB 응답을 기다립니다. |
| 빠른 일괄 삭제 (v4) | 각 파일의 삭제 기록을 로컬 디스크에 동기화한 후 | USB 복제 전에 로컬 DB까지 잃으면 삭제된 파일이 다시 나타날 수 있습니다. |
| 로컬 동기화도 묶기 (가장 빠름) | 각 파일의 삭제 기록을 로컬 DB에 반영한 후 | 디스크 동기화 전 전원이 끊기면 최근 삭제가 취소될 수 있습니다. |

일괄 삭제는 최대 64건이 모이거나 첫 삭제 후 100ms가 지나면 기록을 복제하기 시작합니다. 로컬 동기화도 묶는 경우 USB에 기록하기 직전에 로컬 디스크부터 동기화합니다. 장치를 분리하기 전에 안전 언마운트가 완료될 때까지 기다리세요.

## 주의사항

### 데이터 손실

- **GUI 포맷·풀 생성·멤버 추가 과정은 선택한 USB의 기존 데이터를 지울 수 있습니다.** 백업 옵션을 사용했다면 백업 경로와 검증 결과를 확인한 뒤 진행하세요.
- **RAID 0에는 중복성이 없습니다.** 멤버 하나의 분실·손상·파일 삭제가 풀 전체에 영향을 줄 수 있습니다.
- **RAID 5는 단일 멤버 장애에 대한 복구 수단을 제공하지만 백업이 아닙니다.** 컨트롤러 오류, 여러 멤버 동시 손상, 잘못된 삭제, 랜섬웨어, 로컬 메타데이터 손실까지 막지는 못합니다.
- Write-Back 캐시가 켜진 상태에서 USB를 뽑거나 전원을 차단하거나 프로세스를 강제 종료하면 최근 쓰기가 사라질 수 있습니다.
- `init --force`, `volume format`, GUI의 데이터 지우기(`clear_exfat_data`) 같은 작업은 기존 풀 데이터를 파괴할 수 있습니다. 명령 대상과 백업을 다시 확인하세요.
- `rebuild --allow-partial`은 일부 손실이 있어도 성공으로 처리합니다. 손실 허용이 의도된 경우에만 사용하세요.

### 메타데이터와 USB 취급

- 풀이 마운트된 동안 멤버 USB를 포맷하거나 `chkdsk`로 임의 수정하거나, 내부 `.shd`/`.pak`/`pool.json` 파일을 직접 편집·이동·삭제하지 마세요.
- 멤버를 물리적으로 제거하기 전에 풀을 언마운트하고, `remove-member`로 데이터를 대피시켜야 합니다.
- 로컬 메타 디렉터리를 옮기거나 삭제하면 같은 풀을 열 수 없게 될 수 있습니다. 풀을 완전히 정리하기 전에는 메타와 L2 캐시가 모두 안전한지 확인하세요.
- 메타 디렉터리는 멤버 USB 위가 아니라 로컬 드라이브에 있어야 합니다. 같은 풀을 여러 PC나 여러 프로세스에서 동시에 쓰기 마운트하지 마세요.
- 다른 PC로 옮길 때는 USB 멤버와 로컬 메타데이터·캐시를 함께 옮기고, 원본 위치의 캐시가 더 최신인지 확인해야 합니다.
- 가능하면 풀 생성 직후와 중요한 작업 후에 **로컬 메타 디렉터리와 각 멤버의 `meta_backups`를 함께 백업**하세요.

### 보안

- 기본 **payload masking은 암호화가 아닙니다.** 현재 매니페스트에 마스킹 키가 함께 기록되므로 USB를 분실했을 때의 기밀성을 보장하지 않습니다. 민감한 데이터는 별도의 검증된 암호화 수단으로 보호하세요.
- `protect apply`는 백엔드 폴더를 Defender와 Windows Search 검사/색인에서 제외하고 NTFS 압축을 해제합니다. 제외 경로는 보안 검사 범위에서 빠지므로 필요한 경로에만 적용하세요.
- MSI의 WinFsp 자동 설치를 건너뛰려면 `msiexec /i WinUsbPool_0.4.2_x64_en-US.msi MSIINSTALLWINFSP=0`을 사용할 수 있습니다. 이 경우 WinFsp를 직접 설치해야 합니다.

### GUI 사용 기한

- 현재 GUI 바이너리는 **빌드일 기준 6개월의 사용 기한**이 빌드 시 포함됩니다. 기한이 지나면 업데이트 창을 여는 것 외의 주요 작업이 제한됩니다.
- GUI의 **업데이트** 창에서 GitHub Releases의 최신 서명 버전을 확인·설치할 수 있습니다. 기한은 소스 코드의 `crates/winusbpool-gui/src-tauri/build_date.rs`와 빌드 스크립트로 관리됩니다.

### 성능과 호환성

- 실제 속도는 USB 장치, 포트, 허브, 케이블, 컨트롤러, 캐시 설정에 따라 크게 달라집니다. 여러 USB를 같은 허브나 같은 USB 2.0 대역폭에 물리면 병렬 효과가 제한됩니다.
- 처음 쓰기는 SSD 캐시 속도처럼 느껴질 수 있지만, 캐시가 찬 뒤의 지속 쓰기와 언마운트 시 드레인 시간은 USB 성능에 좌우됩니다.
- 압축 효과는 파일 종류에 따라 다릅니다. 이미 압축된 사진·동영상·압축 파일은 추가 절감 효과가 작을 수 있습니다.
- WinFsp 기반 가상 드라이브이므로 NTFS의 모든 의미론을 제공하지는 않습니다. ACL, 재분석 지점, 하드 링크, 특수 스트림 등을 요구하는 응용 프로그램은 실제 워크로드로 먼저 검증하세요.
- 데이터베이스·가상머신 이미지처럼 지속적으로 랜덤 쓰기가 발생하는 데이터는 워크로드에 맞게 캐시와 Hot 티어를 조정하고, 전원 장애 대비책을 따로 마련하세요.

## 문제 해결

| 증상 | 확인할 사항 |
|---|---|
| 마운트할 수 없음 | WinFsp 설치 여부, 드라이브 문자 충돌, 모든 멤버 연결 상태, 로컬 메타 경로 |
| 풀이 사라짐 | `scan` 실행, 메타 디렉터리 존재 여부, 다른 풀 이름과 중복 여부 |
| 멤버 누락 경고 | 물리 USB를 다시 연결하고 `info`로 상태 확인. 복구 목적이면 `--degraded` 읽기 전용 마운트 사용 |
| 로컬 메타데이터 손상/유실 | 모든 멤버를 연결한 뒤 GUI **메타데이터 재구성** 또는 CLI `rebuild` 실행 |
| 데이터 오류 경고 | 오프라인 상태에서 `scrub` 실행. RAID 0의 단일 사본 손상은 복구되지 않을 수 있음 |
| 쓰기 속도가 급격히 저하 | L2 캐시 여유 공간, USB 속도 제한·쿨다운, 같은 허브 사용 여부, 백그라운드 드레인 상태 확인 |
| Explorer/백신이 백엔드와 간섭 | GUI 보호 상태 확인 또는 `protect status` / `protect apply` 사용 |

재구성이나 스크럽 전에 현재 메타 디렉터리를 별도로 복사해 두면 추가 복구 시도에 도움이 됩니다.

## 소스에서 빌드

```powershell
# CLI
cargo build --release -p usbpool-cli
# 결과: target\release\usbpool.exe

# 테스트
cargo test --workspace

# GUI 개발 실행
cd crates\winusbpool-gui\ui
npm ci
npm run tauri dev

# GUI + MSI 빌드
npm run tauri build
```

MSI 빌드는 `target\release\usbpool.exe`가 있어야 하며, 전체 패키징에는 WinFsp MSI 리소스와 커스텀 WiX 템플릿이 필요합니다. 자세한 내용은 [installer/README.md](installer/README.md)를 참고하세요.

## 프로젝트 구성

| 경로 | 역할 |
|---|---|
| `crates/usbpool-core` | 풀 엔진, 레이아웃, 캐시, 압축·패킹, 메타데이터, RAID 5 패리티, 복구·리빌드·스크럽 |
| `crates/usbpool-fs` | WinFsp 파일시스템 어댑터 |
| `crates/usbpool-cli` | `usbpool.exe` CLI와 마운트 데몬 |
| `crates/usbpool-win` | Windows 볼륨, USB 토폴로지, 핫플러그, 보호 설정, 관리자 작업 |
| `crates/winusbpool-gui` | Tauri 2 트레이 GUI와 TypeScript UI |
| `installer` | WiX MSI 템플릿과 패키징 문서 |

## 라이선스

이 프로젝트는 [MIT License](LICENSE)로 배포됩니다. WinFsp는 별도 프로젝트이며 해당 라이선스와 배포 조건을 따릅니다.

**다시 한 번 강조합니다. 풀을 구성하기 전에 데이터를 백업하고, 마운트된 상태에서 USB를 뽑지 마세요.**

