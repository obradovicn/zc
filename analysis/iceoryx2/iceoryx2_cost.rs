// Single-threaded cost of one sample on one core: loan, send, receive, release.
// No second core is involved, so this is the software path alone.
//
// Copy to benchmarks/publish-subscribe/src/bin/ of an iceoryx2 v0.10.1 clone, then
//   cargo build --release --bin iceoryx2_cost
//   taskset -c 9 target/release/iceoryx2_cost [SAMPLES] [REPETITIONS]
// Instructions per sample: run it under valgrind --tool=callgrind for two sample
// counts and divide the difference by twice the difference in samples.
use iceoryx2::prelude::*;
use std::time::Instant;

fn cost<S: Service>(n: u64, reps: u32) -> Result<f64, Box<dyn core::error::Error>> {
    let node = NodeBuilder::new().create::<S>()?;
    let name = ServiceName::new(&format!("st-cost-{}", std::process::id()))?;
    let service = node
        .service_builder(&name)
        .publish_subscribe::<[u8]>()
        .max_publishers(1)
        .max_subscribers(1)
        .history_size(0)
        .subscriber_max_buffer_size(1)
        .enable_safe_overflow(true)
        .create()?;
    let publisher = service.publisher_builder().initial_max_slice_len(64).create()?;
    let subscriber = service.subscriber_builder().create()?;
    let mut taken = 0u64;
    let mut step = || -> Result<(), Box<dyn core::error::Error>> {
        let sample = unsafe { publisher.loan_slice_uninit(64)?.assume_init() };
        sample.send()?;
        if let Some(s) = subscriber.receive()? {
            taken += 1;
            drop(s);
        }
        Ok(())
    };
    for _ in 0..n.min(100_000) {
        step()?;
    }
    let mut best = f64::MAX;
    for _ in 0..reps {
        let t0 = Instant::now();
        for _ in 0..n {
            step()?;
        }
        best = best.min(t0.elapsed().as_nanos() as f64 / n as f64);
    }
    drop(step);
    if taken == 0 {
        return Err("nothing was received".into());
    }
    Ok(best)
}

fn main() -> Result<(), Box<dyn core::error::Error>> {
    set_log_level(LogLevel::Error);
    let n: u64 = std::env::args().nth(1).map(|v| v.parse().unwrap()).unwrap_or(2_000_000);
    let reps: u32 = std::env::args().nth(2).map(|v| v.parse().unwrap()).unwrap_or(5);
    println!("bench=st_cost impl=iceoryx2_ipc n={} ns_per_sample={:.1}", n, cost::<ipc::Service>(n, reps)?);
    Ok(())
}
