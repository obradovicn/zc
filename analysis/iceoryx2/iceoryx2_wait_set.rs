// A node that reads several topics with iceoryx2: bench/bench_wait_set.cpp for its WaitSet.
//
//   poll  one thread asks every subscriber in a loop, never sleeps
//   set   one thread asleep in WaitSet::wait_and_process()
//
// An iceoryx2 subscriber cannot wake anybody by itself. As in iceoryx2's example
// event_based_communication, every topic has an event service next to it: the publisher calls
// notify() after send(), and the WaitSet waits for the listeners. The poll case needs no notify().
//
// Copy to benchmarks/publish-subscribe/src/bin/ of an iceoryx2 v0.10.1 clone, then
//   cargo build --release --bin iceoryx2_wait_set
//   target/release/iceoryx2_wait_set [CPUS, default 0,1: the publishers' core, the node's core]
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use iceoryx2::port::backpressure_strategy::BackpressureStrategy;
use iceoryx2::prelude::*;
use iceoryx2_bb_posix::thread::ThreadBuilder;
use std::sync::Mutex;

type S = ipc::Service;
type Failure = Box<dyn core::error::Error>;

const DEPTH: usize = 64; // the node may fall this far behind

#[repr(C)]
struct Timespec {
    sec: i64,
    nsec: i64,
}
unsafe extern "C" {
    fn clock_gettime(clock: i32, time: *mut Timespec) -> i32;
}
const MONOTONIC: i32 = 1;
const THREAD_CPU: i32 = 3;

fn now(clock: i32) -> i64 {
    let mut t = Timespec { sec: 0, nsec: 0 };
    unsafe { clock_gettime(clock, &mut t) };
    t.sec * 1_000_000_000 + t.nsec
}

fn percentile(sorted: &[i64], percent: usize) -> f64 {
    sorted[sorted.len() * percent / 100] as f64 / 1e3
}

fn run(set: bool, topics: usize, period_us: i64, samples: usize, cpus: &[usize]) -> Result<(), Failure> {
    let how = if set { "set" } else { "poll" };
    let names: Vec<ServiceName> = (0..topics)
        .map(|t| ServiceName::new(&format!("wait-{}-{}-{}-{}-{}", std::process::id(), how, topics, period_us, t)).unwrap())
        .collect();
    let node = NodeBuilder::new().create::<S>()?;
    let mut services = Vec::new();
    for name in &names {
        let samples = node
            .service_builder(name)
            .publish_subscribe::<[u8]>()
            .max_publishers(1)
            .max_subscribers(1)
            .history_size(0)
            .subscriber_max_buffer_size(DEPTH)
            .subscriber_max_borrowed_samples(1)
            .enable_safe_overflow(false)
            .create()?;
        services.push((samples, node.service_builder(name).event().max_notifiers(1).max_listeners(1).create()?));
    }

    let (publishing, waiting) = (AtomicBool::new(false), AtomicBool::new(false));
    let (stop, done) = (AtomicBool::new(false), AtomicBool::new(false));
    let node_result = Mutex::new((Vec::new(), 0i64)); // latencies, cpu time
    let publisher_result = Mutex::new((Vec::new(), 0i64, 0usize)); // publish times, wall time, dropped

    // Every thread opens the services with a node of its own, see iceoryx2_threads.rs.
    let reader = ThreadBuilder::new().affinity(&[cpus[1]]).spawn(|| {
        let node = NodeBuilder::new().create::<S>().unwrap();
        while !publishing.load(Ordering::Acquire) {
            core::hint::spin_loop();
        }
        let ports: Vec<_> = names
            .iter()
            .map(|name| {
                let samples = node.service_builder(name).publish_subscribe::<[u8]>().open().unwrap();
                let events = node.service_builder(name).event().open().unwrap();
                (samples.subscriber_builder().create().unwrap(), events.listener_builder().create().unwrap())
            })
            .collect();
        let mut latency: Vec<i64> = Vec::with_capacity(samples);
        let mut take_all = |topic: usize| {
            while let Some(sample) = ports[topic].0.receive().unwrap() {
                let received = now(MONOTONIC);
                latency.push(received - i64::from_ne_bytes(sample.payload()[..8].try_into().unwrap()));
            }
        };
        let begin;
        if set {
            // no signal handling: zc has none either
            let waitset =
                WaitSetBuilder::new().signal_handling_mode(SignalHandlingMode::Disabled).create::<S>().unwrap();
            let guards: Vec<_> = ports.iter().map(|p| waitset.attach_notification(&p.1).unwrap()).collect();
            waiting.store(true, Ordering::Release);
            begin = now(THREAD_CPU);
            waitset
                .wait_and_process(|id| {
                    for (topic, guard) in guards.iter().enumerate() {
                        if id.has_event_from(guard) {
                            ports[topic].1.try_wait(|_| {}).unwrap();
                            take_all(topic);
                        }
                    }
                    if stop.load(Ordering::Acquire) { CallbackProgression::Stop } else { CallbackProgression::Continue }
                })
                .unwrap();
        } else {
            waiting.store(true, Ordering::Release);
            begin = now(THREAD_CPU);
            while !stop.load(Ordering::Acquire) {
                for topic in 0..topics {
                    take_all(topic);
                }
            }
        }
        let cpu = now(THREAD_CPU) - begin;
        *node_result.lock().unwrap() = (latency, cpu);
        done.store(true, Ordering::Release);
    })?;

    let writer = ThreadBuilder::new().affinity(&[cpus[0]]).spawn(|| {
        let node = NodeBuilder::new().create::<S>().unwrap();
        let ports: Vec<_> = names
            .iter()
            .map(|name| {
                let samples = node.service_builder(name).publish_subscribe::<[u8]>().open().unwrap();
                let events = node.service_builder(name).event().open().unwrap();
                let publisher = samples
                    .publisher_builder()
                    .initial_max_slice_len(64)
                    .max_loaned_samples(1)
                    .backpressure_strategy(BackpressureStrategy::DiscardData)
                    .create()
                    .unwrap();
                (publisher, events.notifier_builder().create().unwrap())
            })
            .collect();
        publishing.store(true, Ordering::Release);
        while !waiting.load(Ordering::Acquire) {
            core::hint::spin_loop();
        }
        std::thread::sleep(Duration::from_millis(5)); // the node is waiting now

        let mut publish: Vec<i64> = Vec::with_capacity(samples);
        let mut dropped = 0;
        let start = now(MONOTONIC);
        for i in 0..samples {
            while now(MONOTONIC) < start + (i as i64 + 1) * period_us * 1000 {}
            let (publisher, notifier) = &ports[i % topics];
            let mut sample = unsafe { publisher.loan_slice_uninit(64).unwrap().assume_init() };
            let sent = now(MONOTONIC);
            sample.payload_mut()[..8].copy_from_slice(&sent.to_ne_bytes());
            dropped += 1 - sample.send().unwrap();
            if set {
                assert_eq!(notifier.notify().unwrap(), 1);
            }
            publish.push(now(MONOTONIC) - sent);
        }
        std::thread::sleep(Duration::from_millis(5));
        let wall = now(MONOTONIC) - start;
        *publisher_result.lock().unwrap() = (publish, wall, dropped);
        stop.store(true, Ordering::Release);
        while !done.load(Ordering::Acquire) {
            if set {
                ports[0].1.notify().unwrap();
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    })?;
    drop(writer); // joins
    drop(reader);

    let (mut latency, cpu) = core::mem::take(&mut *node_result.lock().unwrap());
    let (mut publish, wall, dropped) = core::mem::take(&mut *publisher_result.lock().unwrap());
    if latency.is_empty() || latency.len() + dropped != samples {
        return Err(format!("{} of {} samples arrived, {} were dropped", latency.len(), samples, dropped).into());
    }
    latency.sort();
    publish.sort();
    println!(
        "bench=wait impl=iceoryx2 how={:<7} topics={} period_us={:<4} latency_p50_us={:5.1} latency_p99_us={:6.1} \
         publish_p50_us={:4.1} cpu_percent={:5.1} dropped={}",
        how,
        topics,
        period_us,
        percentile(&latency, 50),
        percentile(&latency, 99),
        percentile(&publish, 50),
        100.0 * cpu as f64 / wall as f64,
        dropped
    );
    Ok(())
}

// What a call costs that finds an event waiting: no sleep.
fn run_call(topics: usize) -> Result<(), Failure> {
    let node = NodeBuilder::new().create::<S>()?;
    let mut listeners = Vec::new();
    let mut notifiers = Vec::new();
    for t in 0..topics {
        let name = ServiceName::new(&format!("wait-call-{}-{}-{}", std::process::id(), topics, t))?;
        let events = node.service_builder(&name).event().create()?;
        listeners.push(events.listener_builder().create()?);
        notifiers.push(events.notifier_builder().create()?);
    }
    let waitset = WaitSetBuilder::new().signal_handling_mode(SignalHandlingMode::Disabled).create::<S>()?;
    let guards: Vec<_> = listeners.iter().map(|l| waitset.attach_notification(l).unwrap()).collect();
    notifiers[topics - 1].notify()?;

    let (mut best, calls) = (f64::MAX, 20_000);
    for _ in 0..9 {
        let (start, mut seen) = (now(MONOTONIC), 0);
        for _ in 0..calls {
            waitset.wait_and_process_once_with_timeout(
                |id| {
                    seen += id.has_event_from(&guards[topics - 1]) as usize;
                    CallbackProgression::Continue
                },
                Duration::from_secs(1),
            )?;
        }
        best = best.min((now(MONOTONIC) - start) as f64 / calls as f64);
        if seen != calls {
            return Err("the waiting event was not seen".into());
        }
    }
    println!("bench=wait_call impl=iceoryx2 topics={topics} set_ns={best:.1}");
    Ok(())
}

fn main() -> Result<(), Failure> {
    set_log_level(LogLevel::Error);
    let cpus: Vec<usize> =
        std::env::args().nth(1).unwrap_or("0,1".into()).split(',').map(|c| c.parse().unwrap()).collect();
    for topics in [1, 3, 8] {
        for (period_us, samples) in [(10, 20_000), (100, 3_000), (1_000, 400)] {
            for set in [false, true] {
                run(set, topics, period_us, samples, &cpus)?;
            }
        }
    }
    let caller = ThreadBuilder::new().affinity(&[cpus[1]]).spawn(|| {
        for topics in [1, 3, 8, 16] {
            run_call(topics).unwrap();
        }
    })?;
    drop(caller); // joins
    Ok(())
}
