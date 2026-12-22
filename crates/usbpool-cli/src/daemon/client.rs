use std::io;

use usbpool_win::ipc::{
    DaemonJobInfo, DaemonRequest, DaemonResponse, IpcClient, ListJobsPageRequest,
};

use crate::Result;

pub(crate) fn client(pipe: &str, request: DaemonRequest) -> Result<()> {
    let client = IpcClient::new(pipe)?;
    let send = |request: &DaemonRequest| {
        client.request(request).map_err(|error| {
        let detail = if error.kind() == io::ErrorKind::PermissionDenied {
            "access denied (if the daemon is running as Administrator, run this command as Administrator)".into()
        } else {
            error.to_string()
        };
        io::Error::new(
            error.kind(),
            format!("connect or send request to {pipe}: {detail}"),
        )
    })
    };
    let mut request = request;
    loop {
        let response = send(&request)?;
        match (request, response) {
            (DaemonRequest::Ping, DaemonResponse::Pong { pid }) => println!("Pong (PID {pid})"),
            (DaemonRequest::ListMounts, DaemonResponse::Mounts { mounts }) => {
                if mounts.is_empty() {
                    println!("No mounted pools");
                }
                for mount in mounts {
                    println!(
                        "{} {} (degraded: {}, faulted: {})",
                        mount.pool_id, mount.mount_point, mount.degraded, mount.faulted
                    );
                }
            }
            (DaemonRequest::Shutdown { .. }, DaemonResponse::Ok { message }) => {
                println!("{message}")
            }
            (
                DaemonRequest::StartUnmount { .. },
                DaemonResponse::JobAccepted {
                    job,
                    effective_drain,
                    joined_existing,
                },
            ) => {
                print_job(&job);
                if joined_existing {
                    println!("Joined existing job (drain: {effective_drain})");
                }
            }
            (
                DaemonRequest::JobStatus { .. } | DaemonRequest::CancelJob { .. },
                DaemonResponse::Job { job },
            ) => {
                print_job(&job);
            }
            (
                previous @ (DaemonRequest::ListJobs | DaemonRequest::ListJobsPage(_)),
                DaemonResponse::Jobs {
                    jobs,
                    next_after_job_id,
                    has_more,
                },
            ) => {
                for job in &jobs {
                    print_job(job);
                }
                if has_more {
                    let (previous_cursor, limit) = match previous {
                        DaemonRequest::ListJobsPage(ListJobsPageRequest::ListJobs {
                            after_job_id,
                            limit,
                        }) => (after_job_id.unwrap_or(0), limit),
                        _ => (0, None),
                    };
                    let cursor = next_after_job_id
                        .filter(|id| *id > previous_cursor)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "daemon job page cursor did not advance",
                            )
                        })?;
                    request = DaemonRequest::ListJobsPage(ListJobsPageRequest::ListJobs {
                        after_job_id: Some(cursor),
                        limit,
                    });
                    continue;
                }
            }
            (_, DaemonResponse::Error { message }) => return Err(io::Error::other(message).into()),
            (_, response) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected daemon response: {response:?}"),
                )
                .into())
            }
        }
        return Ok(());
    }
}

fn print_job(job: &DaemonJobInfo) {
    print!(
        "{} {} {:?} {:?}",
        job.job_id, job.pool_id, job.kind, job.state
    );
    if let Some(request_id) = &job.request_id {
        print!(" (request {request_id})");
    }
    if !job.message.is_empty() {
        print!(" {}", job.message);
    }
    println!();
}
