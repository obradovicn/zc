// One publisher and 1 to 3 subscribers, each a thread on its own core: the loop of
// bench/bench_threads.cpp, for iceoryx2. Nothing is lost: the publisher waits while
// a subscriber's buffer of 32 samples is full.
//
// ipc::Service belongs to one thread, and ThreadBuilder does not check that. So every
// thread opens the service with a node of its own, as separate processes would.
// The publisher comes first and starts when every subscriber exists: a subscriber
// connects to the publishers it finds when it is created, to later ones only when it
// receives, and until then a full buffer drops samples instead of making send() wait.
//
// Copy to benchmarks/publish-subscribe/src/bin/ of an iceoryx2 v0.10.1 clone, then
//   cargo build --release --bin iceoryx2_threads
//   target/release/iceoryx2_threads [CPUS, default 0,1,2,3] [SAMPLES]
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use iceoryx2::port::backpressure_strategy::BackpressureStrategy;
use iceoryx2::prelude::*;
use iceoryx2_bb_posix::thread::ThreadBuilder;
use std::time::Instant;

const DEPTH: usize = 32;

fn run<S: Service>(subs: usize, cpus: &[usize], samples: u64) -> Result<(), Box<dyn core::error::Error>> {
    let name = ServiceName::new(&format!("threads-{}-{}", std::process::id(), subs))?;
    let node = NodeBuilder::new().create::<S>()?;
    let _service = node
        .service_builder(&name)
        .publish_subscribe::<[u8]>()
        .max_nodes(subs + 2)
        .max_publishers(1)
        .max_subscribers(subs)
        .history_size(0)
        .subscriber_max_buffer_size(DEPTH)
        .subscriber_max_borrowed_samples(1)
        .enable_safe_overflow(false)
        .create()?;

    let (publishing, stop, joined) = (AtomicBool::new(false), AtomicBool::new(false), AtomicUsize::new(0));
    let (taken, sum, nanos) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    let total = samples / 5 + samples;

    let mut threads = Vec::new();
    for c in 0..subs {
        let (name, publishing, stop, joined) = (&name, &publishing, &stop, &joined);
        let (taken, sum) = (&taken, &sum);
        threads.push(ThreadBuilder::new().affinity(&[cpus[c + 1]]).spawn(move || {
            let node = NodeBuilder::new().create::<S>().unwrap();
            let service = node.service_builder(name).publish_subscribe::<[u8]>().open().unwrap();
            while !publishing.load(Ordering::Acquire) {
                core::hint::spin_loop();
            }
            let subscriber = service.subscriber_builder().create().unwrap();
            joined.fetch_add(1, Ordering::Release);
            let (mut n, mut s) = (0u64, 0u64);
            loop {
                let stopping = stop.load(Ordering::Acquire);
                if let Some(sample) = subscriber.receive().unwrap() {
                    s = s.wrapping_add(u64::from_ne_bytes(sample.payload()[..8].try_into().unwrap()));
                    n += 1;
                } else if stopping {
                    break;
                }
            }
            taken.fetch_add(n, Ordering::Relaxed);
            sum.fetch_add(s, Ordering::Relaxed);
        })?);
    }

    let publisher = ThreadBuilder::new().affinity(&[cpus[0]]).spawn(|| {
        let node = NodeBuilder::new().create::<S>().unwrap();
        let service = node.service_builder(&name).publish_subscribe::<[u8]>().open().unwrap();
        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(64)
            .max_loaned_samples(1)
            .backpressure_strategy(BackpressureStrategy::RetryUntilDelivered)
            .create()
            .unwrap();
        publishing.store(true, Ordering::Release);
        while joined.load(Ordering::Acquire) != subs {
            core::hint::spin_loop();
        }
        let mut next = 0u64;
        let mut send = |n: u64| {
            for _ in 0..n {
                let mut sample = unsafe { publisher.loan_slice_uninit(64).unwrap().assume_init() };
                next += 1;
                sample.payload_mut()[..8].copy_from_slice(&next.to_ne_bytes());
                assert_eq!(sample.send().unwrap(), subs);
            }
        };
        send(samples / 5);
        let t0 = Instant::now();
        send(samples);
        nanos.store(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        stop.store(true, Ordering::Release);
        // The samples live in the publisher: it stays until everybody is done.
        while taken.load(Ordering::Relaxed) != total * subs as u64 {
            core::hint::spin_loop();
        }
    })?;
    drop(publisher); // joins
    drop(threads);

    if sum.load(Ordering::Relaxed) != total * (total + 1) / 2 * subs as u64 {
        return Err("samples were lost".into());
    }
    println!(
        "bench=threads impl=iceoryx2 ledger=- subs={} depth={} ns_per_sample={:.1}",
        subs,
        DEPTH,
        nanos.load(Ordering::Relaxed) as f64 / samples as f64
    );
    Ok(())
}

fn main() -> Result<(), Box<dyn core::error::Error>> {
    set_log_level(LogLevel::Error);
    let cpus: Vec<usize> =
        std::env::args().nth(1).unwrap_or("0,1,2,3".into()).split(',').map(|c| c.parse().unwrap()).collect();
    let samples: u64 = std::env::args().nth(2).map(|v| v.parse().unwrap()).unwrap_or(500_000);
    for subs in 1..=3 {
        run::<ipc::Service>(subs, &cpus, samples)?;
    }
    Ok(())
}
