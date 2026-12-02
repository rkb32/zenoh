//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Reproduction for eclipse-zenoh/zenoh#2787: a receiver keeps SHM mappings
// of a sender process after that sender exits, so its locked memory (VmLck)
// grows with every sender restart.
//
// Ignored until the fix lands: on current main the test is expected to fail.
#![cfg(all(
    feature = "unstable",
    feature = "shared-memory",
    target_os = "linux"
))]

use std::{
    net::TcpListener,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

use zenoh::{
    bytes::ZBytes,
    shm::{PosixShmProviderBackend, ShmProviderBuilder},
    Config, Session, Wait,
};

const KEY: &str = "test/2787/shm-restart";
const CHILD_ENV: &str = "ZENOH_2787_CHILD_ENDPOINT";
const POOL_BYTES: usize = 2 * 1024 * 1024;
const SAMPLES_PER_GENERATION: usize = 5;
const SAMPLE_LEN: usize = 2048;
const GENERATIONS: usize = 5;
// Allowed growth of locked memory across all restarts after the first one.
// On current main each generation adds about 3.3 MiB, so this fails there.
const MAX_GROWTH_KIB: u64 = 1024;

fn shm_config(mode: &str, endpoint_key: &str, endpoint: &str) -> Config {
    let mut config = Config::default();
    config.insert_json5("mode", &format!("\"{mode}\"")).unwrap();
    config
        .insert_json5(endpoint_key, &format!("[\"{endpoint}\"]"))
        .unwrap();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    config
        .insert_json5("transport/shared_memory/enabled", "true")
        .unwrap();
    config
}

/// Locked memory of this process in kB, from /proc/self/status.
fn vmlck_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with("VmLck:")).unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// Child role: publish SHM samples to the parent, then exit.
fn run_publisher(endpoint: &str) {
    let session: Session = zenoh::open(shm_config("client", "connect/endpoints", endpoint))
        .wait()
        .unwrap();
    let backend = PosixShmProviderBackend::builder(POOL_BYTES).wait().unwrap();
    let provider = ShmProviderBuilder::backend(backend).wait();
    let layout = provider.alloc_layout(SAMPLE_LEN).unwrap();

    let publisher = session.declare_publisher(KEY).wait().unwrap();
    // Give the subscription time to match before publishing.
    thread::sleep(Duration::from_secs(1));

    for _ in 0..SAMPLES_PER_GENERATION {
        let mut buf = layout.alloc().wait().unwrap();
        buf.as_mut().fill(0x5A);
        let payload: ZBytes = buf.into();
        publisher.put(payload).wait().unwrap();
        thread::sleep(Duration::from_millis(10));
    }
    thread::sleep(Duration::from_millis(300));
}

#[test]
#[ignore = "repro for zenoh#2787; fails on current main until the fix lands"]
fn shm_restart_vmlck_stays_flat() {
    // Child process: act as a short-lived publisher and return.
    if let Ok(endpoint) = std::env::var(CHILD_ENV) {
        run_publisher(&endpoint);
        return;
    }

    // Parent process: act as the long-lived receiver.
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let endpoint = format!("tcp/127.0.0.1:{port}");

    let session = zenoh::open(shm_config("router", "listen/endpoints", &endpoint))
        .wait()
        .unwrap();
    let received = Arc::new(AtomicUsize::new(0));
    let counter = received.clone();
    let _subscriber = session
        .declare_subscriber(KEY)
        .callback(move |_sample| {
            counter.fetch_add(1, Ordering::SeqCst);
        })
        .wait()
        .unwrap();

    let exe = std::env::current_exe().unwrap();
    let mut locked_after = Vec::new();

    for generation in 0..GENERATIONS {
        let status = std::process::Command::new(&exe)
            .args([
                "--exact",
                "shm_restart_vmlck_stays_flat",
                "--nocapture",
                "--ignored",
            ])
            .env(CHILD_ENV, &endpoint)
            .status()
            .unwrap();
        assert!(status.success(), "publisher generation {generation} failed");

        // Wait until this generation's samples arrived, then record VmLck.
        let expected = (generation + 1) * SAMPLES_PER_GENERATION;
        let start = Instant::now();
        while received.load(Ordering::SeqCst) < expected
            && start.elapsed() < Duration::from_secs(30)
        {
            thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(
            received.load(Ordering::SeqCst),
            expected,
            "receiver missed samples in generation {generation}"
        );
        locked_after.push(vmlck_kib());
    }

    let first = locked_after[0];
    let last = *locked_after.last().unwrap();
    eprintln!("VmLck kB after each generation: {locked_after:?}");
    assert!(
        last.saturating_sub(first) <= MAX_GROWTH_KIB,
        "locked memory grew from {first} kB to {last} kB across {GENERATIONS} publisher restarts"
    );
}
