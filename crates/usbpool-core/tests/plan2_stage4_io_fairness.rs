use std::fs;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc,
};
use std::thread;
use std::time::{Duration, Instant};

use usbpool_core::io::{shard_path, DiskBackend, FsDiskBackend};
use usbpool_core::layout::{DiskReadOp, DiskWriteOp};

#[test]
fn sustained_member_reads_allow_writes_and_flushes_to_finish() {
    const READ_FILE: u64 = 1;
    const WRITE_FILE: u64 = 2;
    const READERS: usize = 12;
    const ROUNDS: u8 = 8;
    const BLOCK: usize = 4096;
    const TIMEOUT: Duration = Duration::from_secs(10);

    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("member0"), dir.path().join("member1")];
    for root in &roots {
        fs::create_dir_all(root.join("data")).unwrap();
    }
    let backend = Arc::new(FsDiskBackend::new_with_retry_delays(&roots, vec![]).unwrap());
    let write_op = DiskWriteOp {
        disk_idx: 0,
        shard_offset: 0,
        buf_offset: 0,
        len: BLOCK,
    };
    backend
        .execute_writes(READ_FILE, &[write_op], &[0x57; BLOCK])
        .unwrap();
    backend.flush_file(READ_FILE).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let (ready, warmed_up) = mpsc::channel();
    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let backend = Arc::clone(&backend);
            let stop = Arc::clone(&stop);
            let ready = ready.clone();
            thread::spawn(move || {
                let op = DiskReadOp {
                    disk_idx: 0,
                    shard_offset: 0,
                    buf_offset: 0,
                    len: BLOCK,
                };
                let mut buf = [0; BLOCK];
                let mut latencies = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let start = Instant::now();
                    backend.execute_reads(READ_FILE, &[op], &mut buf).unwrap();
                    latencies.push(start.elapsed());
                    assert_eq!(buf, [0x57; BLOCK]);
                    if latencies.len() == 1 {
                        ready.send(()).unwrap();
                    }
                }
                latencies
            })
        })
        .collect();
    drop(ready);
    let deadline = Instant::now() + TIMEOUT;
    for _ in 0..READERS {
        if let Err(error) =
            warmed_up.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        {
            stop.store(true, Ordering::Relaxed);
            panic!("read load failed to start: {error}");
        }
    }

    let (finished, result) = mpsc::channel();
    let writer_backend = Arc::clone(&backend);
    let writer = thread::spawn(move || {
        let mut max_write = Duration::ZERO;
        let mut max_flush = Duration::ZERO;
        for byte in 1..=ROUNDS {
            let start = Instant::now();
            writer_backend
                .execute_writes(WRITE_FILE, &[write_op], &[byte; BLOCK])
                .unwrap();
            max_write = max_write.max(start.elapsed());
            let start = Instant::now();
            writer_backend.flush_file(WRITE_FILE).unwrap();
            max_flush = max_flush.max(start.elapsed());
        }
        finished.send((max_write, max_flush)).unwrap();
    });

    let result = result.recv_timeout(TIMEOUT);
    stop.store(true, Ordering::Relaxed);
    let (max_write, max_flush) = result.expect("writes and flushes timed out under read load");
    writer.join().unwrap();
    let mut read_times: Vec<_> = readers
        .into_iter()
        .flat_map(|reader| reader.join().unwrap())
        .collect();
    read_times.sort_unstable();
    let p99 = read_times[(99 * read_times.len()).div_ceil(100) - 1];

    let waits = backend.queue_wait_stats();
    backend.shutdown().unwrap();
    assert_eq!(backend.queue_wait_stats(), waits);
    assert_eq!(waits.len(), 2);
    assert!(waits[0].realtime_max_wait_ns > 0);
    assert!(waits[0].background_max_wait_ns > 0);
    assert!(waits[0].background_yields > 0);
    assert_eq!(waits[1].realtime_max_wait_ns, 0);
    assert_eq!(waits[1].background_yields, 0);
    assert_eq!(
        fs::read(shard_path(&roots[0], WRITE_FILE)).unwrap(),
        [ROUNDS; BLOCK]
    );
    eprintln!(
        "max write {max_write:?}, max flush {max_flush:?}, read p99 {p99:?} ({} reads), member 0 queue waits {:?}",
        read_times.len(),
        waits[0]
    );
}
