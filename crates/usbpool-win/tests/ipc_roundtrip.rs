#![cfg(windows)]

use std::{
    fs::OpenOptions,
    io::{self, BufRead, BufReader, Write},
    ops::ControlFlow,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};

use usbpool_win::ipc::{DaemonMountInfo, DaemonRequest, DaemonResponse, IpcClient, IpcServer};
use uuid::Uuid;

#[test]
fn named_pipe_round_trips_ping_mounts_and_shutdown() {
    let pipe_name = format!(r"\\.\pipe\WinUsbPoolTest-{}", Uuid::new_v4());
    let mut server = IpcServer::bind(&pipe_name).unwrap();
    let cancelled = Arc::new(AtomicBool::new(false));
    let server_cancelled = Arc::clone(&cancelled);
    let server_thread = thread::spawn(move || {
        server.serve(
            || server_cancelled.load(Ordering::Relaxed),
            |request| match request {
                DaemonRequest::Ping => ControlFlow::Continue(DaemonResponse::Pong {
                    pid: std::process::id(),
                }),
                DaemonRequest::ListMounts => ControlFlow::Continue(DaemonResponse::Mounts {
                    mounts: vec![DaemonMountInfo {
                        pool_id: "test-pool".into(),
                        mount_point: r"C:\UsbPoolTest".into(),
                        degraded: true,
                        faulted: false,
                    }],
                }),
                DaemonRequest::Shutdown { drain: true } => ControlFlow::Break(DaemonResponse::Ok {
                    message: "shutdown accepted".into(),
                }),
                _ => ControlFlow::Continue(DaemonResponse::Error {
                    message: "unexpected test request".into(),
                }),
            },
        )
    });

    let client = IpcClient::new(&pipe_name).unwrap();
    let responses = (|| -> io::Result<Vec<DaemonResponse>> {
        Ok(vec![
            client.request(&DaemonRequest::Ping)?,
            client.request(&DaemonRequest::ListMounts)?,
            client.request(&DaemonRequest::Shutdown { drain: true })?,
        ])
    })();

    cancelled.store(true, Ordering::Relaxed);
    let server_result = server_thread.join().expect("IPC server thread panicked");
    assert!(
        server_result.is_ok(),
        "IPC server returned an error: {server_result:?}"
    );

    assert_eq!(
        responses.unwrap(),
        vec![
            DaemonResponse::Pong {
                pid: std::process::id()
            },
            DaemonResponse::Mounts {
                mounts: vec![DaemonMountInfo {
                    pool_id: "test-pool".into(),
                    mount_point: r"C:\UsbPoolTest".into(),
                    degraded: true,
                    faulted: false,
                }]
            },
            DaemonResponse::Ok {
                message: "shutdown accepted".into()
            }
        ]
    );
}

#[test]
fn named_pipe_waits_for_a_delayed_first_request_byte() {
    let pipe_name = format!(r"\\.\pipe\WinUsbPoolTest-{}", Uuid::new_v4());
    let mut server = IpcServer::bind(&pipe_name).unwrap();
    let cancelled = Arc::new(AtomicBool::new(false));
    let server_cancelled = Arc::clone(&cancelled);
    let server_thread = thread::spawn(move || {
        server.serve(
            || server_cancelled.load(Ordering::Relaxed),
            |request| match request {
                DaemonRequest::Ping => ControlFlow::Break(DaemonResponse::Pong {
                    pid: std::process::id(),
                }),
                _ => ControlFlow::Break(DaemonResponse::Error {
                    message: "unexpected test request".into(),
                }),
            },
        )
    });

    let response = (|| -> io::Result<DaemonResponse> {
        let pipe = OpenOptions::new().read(true).write(true).open(&pipe_name)?;
        thread::sleep(Duration::from_millis(75));

        let mut request_line =
            serde_json::to_vec(&DaemonRequest::Ping).map_err(io::Error::other)?;
        request_line.push(b'\n');
        let mut pipe = pipe;
        pipe.write_all(&request_line)?;

        let mut reader = BufReader::new(pipe);
        let mut response_line = Vec::new();
        reader.read_until(b'\n', &mut response_line)?;
        let response = serde_json::from_slice(&response_line).map_err(io::Error::other)?;
        drop(reader);
        Ok(response)
    })();

    cancelled.store(true, Ordering::Relaxed);
    let server_result = server_thread.join().expect("IPC server thread panicked");
    assert!(
        server_result.is_ok(),
        "IPC server returned an error: {server_result:?}"
    );
    assert_eq!(
        response.unwrap(),
        DaemonResponse::Pong {
            pid: std::process::id()
        }
    );
}
