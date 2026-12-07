# WinUsbPool MSI 패키징

`tauri build`가 WiX v3로 **단일 MSI**를 만든다. MSI 안에는 다음이 들어간다.

- `winusbpool.exe` (Tauri GUI)
- `usbpool.exe` (CLI, `externalBin`으로 번들)
- `winfsp-2.2.26323.msi` (Binary 테이블에 내장, 설치 중 사일런트 실행)

## 빌드

```powershell
cd crates\winusbpool-gui\ui
npm run tauri build
# 결과: target\release\bundle\msi\WinUsbPool_0.1.0_x64_en-US.msi
```

사전 조건:

- `installer\resources\winfsp-2.2.26323.msi` — WinFsp 2.2 MSI (SHA256
  `36ce01f9eedbbe6842b7fb4bedc79d7d4f71983e8aceb6877b46a07b331c7e19`).
  저장소에 커밋하지 않는다(`.gitignore` 참고). 없으면
  `https://github.com/winfsp/winfsp/releases/download/v2.2/winfsp-2.2.26323.msi`에서 받는다.
- CLI 바이너리: `cargo build --release -p usbpool-cli` 결과가 `target\release\usbpool.exe`로
  있어야 한다(`externalBin` 패턴이 `usbpool-<triple>.exe`를 찾지만,
  `usbpool.exe`가 있으면 번들러가 이를 사용한다).

## 설치 동작

- per-machine 설치(`InstallScope="perMachine"`, Program Files). 관리자 권한 필요.
- 시퀀스 6599(`InstallFinalize` 직전)에서 내장 WinFsp MSI를 `msiexec /qn /norestart`로
  사일런트 설치한다. 이미 설치돼 있어도 WinFsp는 인플레이스 업그레이드를 지원하므로
  안전하게 재실행된다(드라이버가 winfsp Rust crate의 winfsp-2.1 ABI와 맞게 유지됨).
- 설치를 건너뛰려면: `msiexec /i WinUsbPool_0.1.0_x64_en-US.msi MSIINSTALLWINFSP=0`
- MajorUpgrade: 같은 UpgradeCode로 업그레이드, 다운그레이드는 거부.
- GUI의 WinFsp 미설치 감지는 런타임 `check_winfsp()`가 담당한다.

## 커스텀 WiX 템플릿

`installer\winusbpool-msi.wxs` — tauri-bundler 기본 템플릿(tauri-cli 2.13.0)에
WinFsp 설치 관련 요소를 추가한 것. `tauri.conf.json`의
`bundle.windows.wix.template`으로 지정된다.

**tauri-cli를 올릴 때는 이 템플릿을 해당 버전의 upstream
`crates/tauri-bundler/src/bundle/windows/msi/main.wxs`와 다시 동기화해야 한다.**
템플릿 변수는 bundler가 채운다. 주의점:

- 상대 경로(`SourceFile="..\..\..\..\installer\resources\..."`)는 WiX가
  `target\release\wix\<arch>\` 기준으로 해석한다.
- `{{#each}}`/`{{#if}}` 빈 목록 처리가 upstream과 동일해야 스키마 오류가 나지 않는다.
