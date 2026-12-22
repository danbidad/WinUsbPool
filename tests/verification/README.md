# WinUsbPool 검증 스위트

Windows PowerShell 5.1에서 저장소 루트 기준으로 실행합니다. 로컬 시험은 WinFsp, Rust, UI 의존성 설치, 여유가 있는 로컬 SSD 작업 공간을 사용합니다. Phase 3은 대화형 데스크톱에서 실행합니다. 관리자 실행 시 임시 VHD를 오프라인으로 전환하고, 비관리자 실행 시 자동으로 임시 로컬 폴더 멤버에 `icacls` 쓰기 거부를 적용한 뒤 ACL을 복구합니다. Phase 4 실제 실행에는 관리자 권한이 필요하므로 별도 관리자 세션에서 실행하세요. 창과 포커스 감시 중에는 다른 앱으로 전환하지 마세요.

~~~powershell
powershell -NoProfile -ExecutionPolicy Bypass -File tests/verification/guard-selftest.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File tests/verification/run-suite.ps1 -Profile standard -DryRun
powershell -NoProfile -ExecutionPolicy Bypass -File tests/verification/run-suite.ps1 -Profile standard
~~~

| 프로필 | 단계 | 목적 |
| --- | --- | --- |
| quick | 0, 1 | 빌드·단위 테스트와 로컬 엔진 회귀 |
| standard | 0, 1, 2, 3 | 로컬 엔진, 데몬, WinFsp, 트레이 회귀 |
| full-usb | 0, 1, 2, 3, 4 | 표준 검증과 WUP 실장치 검증 |

'0,1,2,3'처럼 단계 목록을 넘기면 프로필 단계 선택을 덮어씁니다. 'WUP1,WUP2,…'처럼 쉼표로 나뉜 문자열 또는 PowerShell 배열로 허용 레이블을 지정할 수 있습니다. -SkipBuild는 Phase 0의 UI/릴리스 빌드와 Phase 2/4의 예제 벤치마크 빌드를 건너뜁니다. cargo check, 테스트 명령, 이미 있는 릴리스 바이너리를 사용하는 시나리오는 계속 실행합니다. -DryRun은 계획만 출력하고 Phase 4가 선택된 경우 장치를 읽기 전용으로 재확인합니다. 표준 Dry-run에는 CLI 바이너리가 필요하지 않습니다.

~~~powershell
.\tests\verification\run-suite.ps1 -Phases 2,3 -SkipBuild
.\tests\verification\run-suite.ps1 -Phases 4 -AllowWupLabels WUP1,WUP2,WUP3,WUP4,WUP5,WUP6,WUP7,WUP8 -ConfirmDestructive -DryRun
~~~

Phase 4 requires all eight WUP labels and explicit destructive confirmation. The default guard denies whole-disk operations and only permits pool work on Disk 5 Partition 2 (WUP8).

- **4A** migrates eligible single-partition WUP1-7 volumes to NTFS with 16 KiB allocation units. It checks user data twice, verifies an external pool backup, and checks the resulting filesystem geometry.
- **WUP8 migration** requires the additional -AllowOneTimeWup8NtfsMigration switch and skips a volume already using NTFS with 16 KiB allocation units. It revalidates the WUP8 GUID against Windows and the CLI, then checks the Disk 5 partition layout and full SHA-256 file trees of Ventoy and VTOYEFI before and after the format. File scans exclude System Volume Information.
- **4B** checks GUI remount, slab repair, offline metadata rebuild, degraded writes and resync, and member replacement.
- **4C** applies 3072 MiB per member and checks initial K=7 and newly allocated K=6 slabs with WUP8 omitted. It derives the 30%, 60%, and 90% targets from the effective mounted capacity and checks at least 95% space recovery and retained SHA-256 hashes after compaction. It also checks crash recovery, cross-metadata fencing, and write-through and live benchmarks.
- **4D** restores an eight-member v6.1 UPOOL and starts its operational tray process.

Phase 4는 기존 GUI 설정을 결과 폴더에 보존합니다. 각 재구성에서 기존 .usbpool은 같은 볼륨의 고유 이름으로 이동합니다. 종료 시 기존 설정을 바탕으로 새 UPOOL 등록을 적용하고 독립 트레이 프로세스를 시작합니다. UPOOL 메타데이터는 기존 등록의 메타데이터 상위 폴더에 새로 생성됩니다. 보호 볼륨 비교나 장치 가드가 실패하면 복구 작업도 중단될 수 있습니다. 이 경우 결과의 보존 경로와 설정 백업을 확인하세요.

## 결과 판정

실행 결과는 tests/verification/results/<YYYYMMDD-HHMMSS>/의 report.json과 report.md에 기록됩니다. 단계 폴더에는 명령 출력, GUI 진단, SHA-256 목록, 벤치마크 로그 등 해당 단계의 증거가 남습니다.

| Bucket | 판정 근거 | 대조 |
| --- | --- | --- |
| A | 신규 Disk 51, exFAT 141, Ntfs 50/55/98/130/137/140, 오류 1110, USBHUB3/USBXHCI 경고·오류 또는 비정상 볼륨 | 영향 멤버 한 개를 식별할 수 있는 RAID5 케이스에서는 생존 멤버로 SHA-256을 확인합니다. |
| B | 신규 스토리지 이벤트나 상태 이상 없이 종료·언마운트 시한 초과 | 실장치 케이스에서는 새 로컬 메타데이터로 재구성한 뒤 SHA-256을 확인합니다. |
| C | SHA-256 불일치, 패닉, 교착, 창 노출, 포커스 변경, 멤버 진단 누락 또는 잔존 프로세스 | 해당 단계가 실패합니다. |
