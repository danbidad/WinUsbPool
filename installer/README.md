# WinUsbPool MSI 패키징

`tauri build`가 WiX v3로 **단일 MSI**를 만든다. MSI 안에는 다음이 들어간다.

- `winusbpool.exe` (Tauri GUI)
- `usbpool.exe` (CLI, `externalBin`으로 번들)
- `winfsp-2.2.26323.msi` (Binary 테이블에 내장, 설치 중 사일런트 실행)

## 빌드

```powershell
cd crates\winusbpool-gui\ui
$env:TAURI_SIGNING_PRIVATE_KEY = 'C:\secure\winusbpool-updater.key'
try {
    npm run tauri build
    # 결과: target\release\bundle\msi\WinUsbPool_0.3.0_x64_en-US.msi
    # 서명: target\release\bundle\msi\WinUsbPool_0.3.0_x64_en-US.msi.sig
} finally {
    Remove-Item Env:TAURI_SIGNING_PRIVATE_KEY, Env:TAURI_SIGNING_PRIVATE_KEY_PASSWORD -ErrorAction SilentlyContinue
}
```

사전 조건:

- `installer\resources\winfsp-2.2.26323.msi` — WinFsp 2.2 MSI (SHA256
  `36ce01f9eedbbe6842b7fb4bedc79d7d4f71983e8aceb6877b46a07b331c7e19`).
  저장소에 커밋하지 않는다(`.gitignore` 참고). 없으면
  `https://github.com/winfsp/winfsp/releases/download/v2.2/winfsp-2.2.26323.msi`에서 받는다.
- CLI 바이너리: `cargo build --release -p usbpool-cli` 결과가 `target\release\usbpool.exe`로
  있어야 한다(`externalBin` 패턴이 `usbpool-<triple>.exe`를 찾지만,
  `usbpool.exe`가 있으면 번들러가 이를 사용한다).
- 업데이터 서명 키는 `tauri.conf.json`의 `plugins.updater.pubkey`와 짝이 맞아야 한다.
  `TAURI_SIGNING_PRIVATE_KEY`에 저장소 밖 키 파일의 경로나 CI 비밀값에 보관한 키 내용을
  지정한다. 키에 암호가 있으면 빌드 전에 `TAURI_SIGNING_PRIVATE_KEY_PASSWORD`도 지정한다.
  키는 번들에 서명할 때 필요하다. `cargo test`와 `npm run build`에는 필요하지 않다.

## GitHub Releases 배포

`bundle.createUpdaterArtifacts: true` 설정으로 Tauri가 MSI와 minisign 서명
(`.msi.sig`)을 함께 생성한다. 새 버전을 빌드한 뒤 같은 GitHub 릴리스에
`.msi`, `.msi.sig`, `latest.json`을 올리고 최신 릴리스로 게시한다.
앱은 [GitHub의 최신 릴리스에서 latest.json](https://github.com/danbidad/WinUsbPool/releases/latest/download/latest.json)을
받는다. 새 버전이 있으면 MSI를 다운로드하고 공개 키로 서명을 검증한 뒤,
마운트된 풀을 안전하게 언마운트하고 설치 프로그램을 실행한다.

```json
{
  "version": "0.3.0",
  "notes": "업데이트 릴리스 노트",
  "pub_date": "2026-12-09T00:00:00Z",
  "platforms": {
    "windows-x86_64": {
      "url": "https://github.com/danbidad/WinUsbPool/releases/download/v0.3.0/WinUsbPool_0.3.0_x64_en-US.msi",
      "signature": "<WinUsbPool_0.3.0_x64_en-US.msi.sig 파일 내용 전체>"
    }
  }
}
```

`version`에는 빌드한 앱의 버전을, `pub_date`에는 RFC 3339 형식의 게시 시각을 적는다.
`url`에는 실제 MSI 릴리스 자산의 HTTPS 주소를, `signature`에는 같은 MSI의
`.msi.sig` 파일 내용 전체를 JSON 문자열로 넣는다.
설정과 게시 형식은 [Tauri Updater 문서](https://v2.tauri.app/plugin/updater/)를 참고한다.

## 설치 동작

- per-machine 설치(`InstallScope="perMachine"`, Program Files). 관리자 권한 필요.
- 시퀀스 6599(`InstallFinalize` 직전)에서 내장 WinFsp MSI를 `msiexec /qn /norestart`로
  사일런트 설치한다. 이미 설치돼 있어도 WinFsp는 인플레이스 업그레이드를 지원하므로
  안전하게 재실행된다(드라이버가 winfsp Rust crate의 winfsp-2.1 ABI와 맞게 유지됨).
- 설치를 건너뛰려면: `msiexec /i WinUsbPool_0.3.0_x64_en-US.msi MSIINSTALLWINFSP=0`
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
