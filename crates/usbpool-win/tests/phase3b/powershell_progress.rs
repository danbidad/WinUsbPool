use std::time::Duration;

use super::{powershell_streaming_with_timeout, powershell_with_timeout};
use crate::WinError;
use tempfile::tempdir;

#[test]
fn powershell_streams_step_lines_before_completion_and_preserves_other_stdout() {
    let temp = tempdir().unwrap();
    let completion_marker = temp.path().join("completed");
    let envs = [(
        "USBPOOL_PROGRESS_TEST_MARKER",
        completion_marker.as_os_str(),
    )];
    let script = "Write-Output 'before'; Write-Output 'STEP:starting'; Write-Output 'middle'; Start-Sleep -Milliseconds 2500; [System.IO.File]::WriteAllText($env:USBPOOL_PROGRESS_TEST_MARKER, 'finished'); Write-Output 'after'";
    let mut steps = Vec::new();

    let stdout =
        powershell_streaming_with_timeout(script, &envs, Duration::from_secs(10), &mut |step| {
            assert_eq!(step, "starting");
            assert!(
                !completion_marker.exists(),
                "progress should be delivered while PowerShell is still running"
            );
            steps.push(step.to_owned());
        })
        .unwrap();

    assert_eq!(steps, ["starting"]);
    assert!(completion_marker.exists());
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        ["before", "middle", "after"]
    );
}

#[test]
fn powershell_timeout_is_reported_as_command_failed() {
    let result = powershell_with_timeout(
        "Start-Sleep -Seconds 10; Write-Output 'too late'",
        &[],
        Duration::from_millis(800),
    );

    assert!(matches!(
        result,
        Err(WinError::CommandFailed(message)) if message.contains("timed out")
    ));
}
