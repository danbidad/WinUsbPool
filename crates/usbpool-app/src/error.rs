use std::collections::BTreeMap;

use usbpool_core::{PoolEngine, PoolError, PoolFaultInfo};

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error(transparent)]
    Pool(#[from] PoolError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Message(String),
}

pub type Result<T> = std::result::Result<T, AppError>;

fn member_label(
    id: u32,
    members: &BTreeMap<u32, String>,
    fallback_label: &impl Fn(u32) -> String,
) -> String {
    members
        .get(&id)
        .cloned()
        .unwrap_or_else(|| fallback_label(id))
}

pub fn format_pool_error(
    error: &PoolError,
    members: &BTreeMap<u32, String>,
    fallback_label: impl Fn(u32) -> String,
) -> String {
    let labels: Vec<_> = error
        .member_ids()
        .into_iter()
        .map(|id| member_label(id, members, &fallback_label))
        .collect();
    if labels.is_empty() {
        error.to_string()
    } else {
        format!("{} · {error}", labels.join(", "))
    }
}

pub fn format_pool_fault(
    fault: Option<&PoolFaultInfo>,
    fallback_error: Option<&PoolError>,
    fallback_text: &str,
    members: &BTreeMap<u32, String>,
    fallback_label: impl Fn(u32) -> String,
) -> String {
    match fault {
        Some(PoolFaultInfo {
            member_id: Some(id),
            reason,
        }) => {
            let label = member_label(*id, members, &fallback_label);
            format!("{label} · {reason}")
        }
        Some(fault) => fault.reason.clone(),
        None => fallback_error.map_or_else(
            || fallback_text.to_owned(),
            |error| format_pool_error(error, members, fallback_label),
        ),
    }
}

pub fn describe_engine_error(
    error: &PoolError,
    engine: &PoolEngine,
    members: &BTreeMap<u32, String>,
    fallback_label: impl Fn(u32) -> String,
) -> String {
    describe_error(error, engine.last_fault().as_ref(), members, fallback_label)
}

fn describe_error(
    error: &PoolError,
    fault: Option<&PoolFaultInfo>,
    members: &BTreeMap<u32, String>,
    fallback_label: impl Fn(u32) -> String,
) -> String {
    let message = error.to_string();
    let ids = error.member_ids();
    let fault = fault.filter(|fault| {
        fault.reason != "pool faulted"
            && (!message.contains(&fault.reason)
                || fault.member_id.is_some_and(|id| !ids.contains(&id)))
    });
    if fault.is_some_and(|fault| fault.reason == message) {
        return format_pool_fault(fault, Some(error), &message, members, fallback_label);
    }
    let formatted = format_pool_error(error, members, &fallback_label);
    match fault {
        Some(fault) => {
            let cause = format_pool_fault(Some(fault), None, "", members, fallback_label);
            format!("{formatted} / {cause}")
        }
        None => formatted,
    }
}

pub fn describe_engine_message(
    message: &str,
    engine: &PoolEngine,
    members: &BTreeMap<u32, String>,
    fallback_label: impl Fn(u32) -> String,
) -> String {
    describe_message(
        message,
        engine.last_fault().as_ref(),
        members,
        fallback_label,
    )
}

fn describe_message(
    message: &str,
    fault: Option<&PoolFaultInfo>,
    members: &BTreeMap<u32, String>,
    fallback_label: impl Fn(u32) -> String,
) -> String {
    let fault = fault.filter(|fault| {
        fault.reason != "pool faulted"
            && (fault.member_id.is_some() || !message.contains(&fault.reason))
    });
    match fault {
        Some(fault) => {
            let cause = format_pool_fault(Some(fault), None, "", members, fallback_label);
            if fault.reason == message {
                cause
            } else {
                format!("{message} / {cause}")
            }
        }
        None => message.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use usbpool_core::MemberOp;

    fn fallback(id: u32) -> String {
        format!("USB member #{id}")
    }

    fn io_error() -> PoolError {
        PoolError::MemberIo {
            member_id: 7,
            op: MemberOp::Write,
            disconnected: false,
            source: std::io::Error::other("write failed"),
        }
    }

    #[test]
    fn uses_structured_ids_for_direct_and_nested_errors() {
        let labels = BTreeMap::from([(7, "Archive (#7)".into())]);
        let cases = [
            (io_error(), "Archive (#7)"),
            (
                PoolError::MissingMembers {
                    member_ids: vec![7, 2, 7],
                },
                "USB member #2, Archive (#7)",
            ),
            (
                PoolError::DuplicateMember {
                    member_id: 7,
                    paths: vec![],
                },
                "Archive (#7)",
            ),
            (
                PoolError::NotCommitted(Box::new(io_error())),
                "Archive (#7)",
            ),
            (
                PoolError::OutcomeUnknown {
                    tx_id: "00000000-0000-0000-0000-000000000000".parse().unwrap(),
                    source: Box::new(PoolError::NotCommitted(Box::new(io_error()))),
                },
                "Archive (#7)",
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(
                format_pool_error(&error, &labels, fallback),
                format!("{expected} · {error}")
            );
        }
        let error = PoolError::InvalidPoolState("member 7 failed".into());
        assert_eq!(
            format_pool_error(&error, &labels, fallback),
            error.to_string()
        );
    }

    #[test]
    fn formats_faults_and_uses_fallbacks() {
        let labels = BTreeMap::from([(7, "Archive (#7)".into())]);
        let mut fault = PoolFaultInfo {
            member_id: Some(7),
            reason: "member 2 failed".into(),
        };
        let error = io_error();
        assert_eq!(
            format_pool_fault(Some(&fault), Some(&error), "fallback", &labels, fallback),
            "Archive (#7) · member 2 failed"
        );
        fault.member_id = None;
        assert_eq!(
            format_pool_fault(Some(&fault), None, "fallback", &labels, fallback),
            fault.reason
        );
        assert_eq!(
            format_pool_fault(None, Some(&error), "fallback", &labels, fallback),
            format!("Archive (#7) · {error}")
        );
        assert_eq!(
            format_pool_fault(None, None, "fallback", &labels, fallback),
            "fallback"
        );
    }

    #[test]
    fn adds_only_new_fault_information() {
        let labels = BTreeMap::from([(7, "Archive (#7)".into())]);
        let error = io_error();
        let mut fault = PoolFaultInfo {
            member_id: Some(7),
            reason: "write failed".into(),
        };
        let formatted = format_pool_error(&error, &labels, fallback);
        assert_eq!(
            describe_error(&error, Some(&fault), &labels, fallback),
            formatted
        );
        fault.member_id = Some(2);
        assert_eq!(
            describe_error(&error, Some(&fault), &labels, fallback),
            format!("{formatted} / USB member #2 · write failed")
        );
        assert_eq!(
            describe_message("write failed", Some(&fault), &labels, fallback),
            "USB member #2 · write failed"
        );
        assert_eq!(
            describe_message("mount failed", Some(&fault), &labels, fallback),
            "mount failed / USB member #2 · write failed"
        );
        fault.member_id = None;
        assert_eq!(
            describe_message("mount: write failed", Some(&fault), &labels, fallback),
            "mount: write failed"
        );
    }
}
