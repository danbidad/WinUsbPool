#![cfg(windows)]

use std::io;
use std::ops::ControlFlow;
use std::sync::{mpsc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use usbpool_win::ipc::{DaemonRequest, DaemonResponse, IpcClient, IpcServer};
use uuid::Uuid;

#[test]
fn response_read_times_out_without_blocking_another_connection() {
    let pipe = format!("WinUsbPoolTimeoutTest-{}", Uuid::new_v4());
    let mut server = IpcServer::bind(&pipe).unwrap();
    let client = IpcClient::new(&pipe).unwrap();
    let timeout = Duration::from_millis(500);
    thread::scope(|scope| {
        let (entered, receive_entered) = mpsc::channel();
        let (release, receive_release) = mpsc::channel();
        let release_gate = Mutex::new(receive_release);
        let (stop, receive_stop) = mpsc::channel::<()>();
        let stop_gate = Mutex::new(receive_stop);
        let server_thread = scope.spawn(move || {
            server.serve_concurrent(
                || {
                    !matches!(
                        stop_gate.lock().unwrap().try_recv(),
                        Err(mpsc::TryRecvError::Empty)
                    )
                },
                |request| match request {
                    DaemonRequest::Unmount { .. } => {
                        entered.send(()).unwrap();
                        let _ = release_gate
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(3));
                        ControlFlow::Continue(DaemonResponse::Ok {
                            message: "unmounted".into(),
                        })
                    }
                    DaemonRequest::Ping => ControlFlow::Continue(DaemonResponse::Pong { pid: 42 }),
                    DaemonRequest::Shutdown { .. } => ControlFlow::Break(DaemonResponse::Ok {
                        message: "stopped".into(),
                    }),
                    request => panic!("unexpected request: {request:?}"),
                },
            )
        });
        let slow_client = &client;
        let slow = scope.spawn(move || {
            slow_client.request_with_timeout(
                &DaemonRequest::Unmount {
                    pool_id: "slow".into(),
                    drain: true,
                },
                Duration::from_millis(250),
            )
        });
        receive_entered
            .recv_timeout(Duration::from_secs(2))
            .unwrap();
        let started = Instant::now();
        assert_eq!(
            client
                .request_with_timeout(&DaemonRequest::Ping, timeout)
                .unwrap(),
            DaemonResponse::Pong { pid: 42 }
        );
        assert!(started.elapsed() < timeout);
        assert_eq!(
            slow.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        release.send(()).unwrap();
        assert!(matches!(
            client
                .request(&DaemonRequest::Shutdown { drain: false })
                .unwrap(),
            DaemonResponse::Ok { .. }
        ));
        server_thread.join().unwrap().unwrap();
        drop(stop);
    });
}
