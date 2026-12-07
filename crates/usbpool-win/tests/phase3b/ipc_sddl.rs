use super::*;

#[test]
fn elevated_pipe_sddl_uses_builtin_administrators_and_system() {
    // Elevated service access belongs to Administrators and SYSTEM, regardless of the user SID.
    assert_eq!(
        pipe_sddl(true, "S-1-5-21-1001"),
        "D:P(A;;GA;;;BA)(A;;GA;;;SY)"
    );
}

#[test]
fn non_elevated_pipe_sddl_uses_the_owner_sid_and_system() {
    // Non-elevated IPC stays limited to the current user and SYSTEM rather than a broad owner ACE.
    assert_eq!(
        pipe_sddl(false, "S-1-5-21-1001"),
        "D:P(A;;GA;;;S-1-5-21-1001)(A;;GA;;;SY)"
    );
}
