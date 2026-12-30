// Two processes that exchange 22 types with iceoryx2: bench/bench_two_processes.cpp, which describes
// what is measured, with the same types, rates, queue lengths and threads.
//
//   poll, exchange, frames   as there
//   set     the reader sleeps in a WaitSet. Every topic has an event service next to it, as in
//           iceoryx2's example event_based_communication: the writer calls notify() after send()
//   event   the reader sleeps on one listener for all its topics; the event id says which topic
//
// The settings are iceoryx2's defaults (a full buffer drops its oldest sample), but for the queue lengths
// and room for one publisher and one subscriber, as zc has. No C or C++ bindings are involved.
//
// Copy to benchmarks/publish-subscribe/src/bin/ of an iceoryx2 v0.10.1 clone, then
//   cargo build --release --bin iceoryx2_two_processes
//   target/release/iceoryx2_two_processes poll|set|event|exchange|frames [CPUS, default 0,1,3,4] [SECONDS]
use core::mem::size_of;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use iceoryx2::port::{listener::Listener, notifier::Notifier, publisher::Publisher, subscriber::Subscriber};
use iceoryx2::prelude::*;
use iceoryx2::service::port_factory::{event, publish_subscribe};
use std::fmt::Write;
use std::rc::Rc;
use std::sync::Mutex;

type S = ipc::Service;

// ---- the types

macro_rules! types {
    ($($name:ident { $($field:ident : $type:ty),* } $pixels:expr;)*) => {
        $(#[repr(C)]
        #[derive(Debug, ZeroCopySend)]
        struct $name { head: Head, $($field: $type),* }
        impl Payload for $name { const PIXELS: usize = $pixels; })*
    };
}
trait Payload: ZeroCopySend + core::fmt::Debug + 'static {
    const PIXELS: usize; // 0: a small type. The pixels start at byte 64.
    const KIND: usize = if Self::PIXELS == 0 { 0 } else if Self::PIXELS == CAMERA { 1 } else { 2 };
    const DEPTH: usize = if Self::PIXELS == 0 { 16 } else { 3 };
}
#[repr(C)]
#[derive(Debug, Clone, Copy, ZeroCopySend)]
struct Head {
    stamp_ns: u64,
    seq: u64,
}
#[repr(C)]
#[derive(Debug, Clone, Copy, ZeroCopySend)]
struct RadarTarget {
    range: f64,
    azimuth: f64,
    speed: f64,
    cross_section: f64,
}
#[repr(C)]
#[derive(Debug, Clone, Copy, ZeroCopySend)]
struct Object {
    position: [f64; 3],
    size: [f64; 3],
    speed: f64,
    heading: f64,
}
#[repr(C)]
#[derive(Debug, Clone, Copy, ZeroCopySend)]
struct TrajectoryPoint {
    x: f64,
    y: f64,
    heading: f64,
    speed: f64,
    time: f64,
}
#[repr(C)]
#[derive(Debug, Clone, Copy, ZeroCopySend)]
struct ModuleStatus {
    id: u64,
    state: u64,
}
const CAMERA: usize = 1920 * 1080 * 3;
const DEPTH_MAP: usize = 1280 * 720 * 2;
const KINDS: [&str; 3] = ["small", "camera", "depth"];
types! {
    // sensors -> planner
    Imu { accel: [f64; 3], gyro: [f64; 3] } 0;
    WheelSpeeds { speed: [f64; 4] } 0;
    SteeringAngle { angle: f64, rate: f64 } 0;
    BrakePressure { bar: [f64; 4] } 0;
    MotorState { current: [f64; 2], rpm: [f64; 2], torque: [f64; 2], temperature: [f64; 4] } 0;
    GnssFix { position: [f64; 3], velocity: [f64; 3], covariance: [f64; 9] } 0;
    Odometry { pose: [f64; 7], twist: [f64; 6], covariance: [f64; 36] } 0;
    RadarTargets { count: u64, target: [RadarTarget; 64] } 0;
    Ultrasonic { distance: [f64; 12] } 0;
    BatteryState { cell_voltage: [f64; 32], current: f64, voltage: f64, charge: f64, temperature: f64 } 0;
    Temperatures { sensor: [f64; 8] } 0;
    DriverInput { throttle: f64, brake: f64, wheel: f64, wheel_speed: f64, buttons: u64, gear: u64 } 0;
    CameraImage { width: u32, height: u32, stride: u64, reserved: [u64; 4], pixels: [u8; CAMERA] } CAMERA;
    DepthImage { width: u32, height: u32, stride: u64, reserved: [u64; 4], pixels: [u8; DEPTH_MAP] } DEPTH_MAP;
    // planner -> sensors
    ObjectList { count: u64, object: [Object; 128] } 0;
    LaneModel { lane: [[f64; 16]; 4] } 0;
    Trajectory { count: u64, point: [TrajectoryPoint; 100] } 0;
    SteeringCommand { angle: f64, rate: f64 } 0;
    BrakeCommand { force: f64, ramp: f64 } 0;
    ThrottleCommand { torque: f64, ramp: f64 } 0;
    OccupancyGrid { origin: [f64; 2], resolution: f64, cell: [[u8; 200]; 200] } 0;
    SystemStatus { module: [ModuleStatus; 32] } 0;
}

// ---- helpers

#[repr(C)]
struct Timespec {
    sec: i64,
    nsec: i64,
}
unsafe extern "C" {
    fn clock_gettime(clock: i32, time: *mut Timespec) -> i32;
    fn clock_nanosleep(clock: i32, flags: i32, time: *const Timespec, left: *mut Timespec) -> i32;
    fn pthread_self() -> usize;
    fn pthread_getcpuclockid(thread: usize, clock: *mut i32) -> i32;
    fn sched_setaffinity(thread: i32, size: usize, set: *const u64) -> i32;
}
const MONOTONIC: i32 = 1;

fn now(clock: i32) -> u64 {
    let mut t = Timespec { sec: 0, nsec: 0 };
    unsafe { clock_gettime(clock, &mut t) };
    t.sec as u64 * 1_000_000_000 + t.nsec as u64
}

fn sleep_until(ns: u64) {
    let t = Timespec { sec: (ns / 1_000_000_000) as i64, nsec: (ns % 1_000_000_000) as i64 };
    while unsafe { clock_nanosleep(MONOTONIC, 1, &t, core::ptr::null_mut()) } == 4 {}
}

fn pin(cpu: usize) {
    let mut set = [0u64; 16];
    set[cpu / 64] = 1 << (cpu % 64);
    assert_eq!(unsafe { sched_setaffinity(0, 128, set.as_ptr()) }, 0, "bad cpus");
}

fn my_clock() -> i32 {
    let mut clock = 0;
    assert_eq!(unsafe { pthread_getcpuclockid(pthread_self(), &mut clock) }, 0);
    clock
}

unsafe fn one_word_per_line(p: *const u8, bytes: usize) -> u64 {
    let (mut sum, mut i) = (0u64, 64);
    while i < bytes {
        sum = sum.wrapping_add(unsafe { p.add(i).cast::<u64>().read() });
        i += 64;
    }
    sum
}

// ---- writing and checking a sample

struct Content {
    pixels: bool,
    frame: Vec<u8>,
    sum: u64,
}
impl Content {
    fn new<T: Payload>(pixels: bool) -> Self {
        let frame: Vec<u8> = (0..T::PIXELS).map(|i| (i * 31) as u8).collect();
        let sum = unsafe { one_word_per_line(frame.as_ptr(), frame.len()) };
        Self { pixels, frame, sum }
    }

    // All but the stamp.
    unsafe fn write<T: Payload>(&self, out: *mut T, seq: u64) {
        let (p, words) = (out.cast::<u8>(), out.cast::<u64>());
        unsafe {
            words.add(1).write(seq);
            if T::PIXELS != 0 {
                p.add(16).cast::<u32>().write(1920);
                p.add(20).cast::<u32>().write(1080);
                p.add(24).cast::<u64>().write(5760);
                if self.pixels {
                    core::ptr::copy_nonoverlapping(self.frame.as_ptr(), p.add(64), T::PIXELS);
                }
                p.add(64).cast::<u64>().write(seq);
            } else {
                for i in 2..size_of::<T>() / 8 {
                    words.add(i).write(seq + i as u64);
                }
            }
        }
    }

    fn good<T: Payload>(&self, sample: &T, seq: u64) -> bool {
        let p = (sample as *const T).cast::<u8>();
        unsafe {
            if T::PIXELS != 0 {
                return p.add(64).cast::<u64>().read() == seq
                    && (!self.pixels || one_word_per_line(p.add(64), T::PIXELS) == self.sum);
            }
            let (to, mut sum) = (size_of::<T>() / 8, 0u64);
            for i in 2..to {
                sum = sum.wrapping_add(p.cast::<u64>().add(i).read());
            }
            let to = to as u64;
            sum == seq * (to - 2) + (to * (to - 1) - 2) / 2
        }
    }
}

// ---- the topics

fn service<T: Payload>(node: &Node<S>, name: &str) -> publish_subscribe::PortFactory<S, T, ()> {
    let name = ServiceName::new(name).unwrap();
    for _ in 0..1000 {
        let service = node
            .service_builder(&name)
            .publish_subscribe::<T>()
            .max_publishers(1)
            .max_subscribers(1)
            .history_size(0)
            .subscriber_max_buffer_size(T::DEPTH)
            .subscriber_max_borrowed_samples(1)
            .open_or_create();
        match service {
            Ok(service) => return service,
            Err(_) => std::thread::sleep(Duration::from_millis(1)), // the other process is creating it
        }
    }
    panic!("cannot open {name}");
}

fn event_service(node: &Node<S>, name: &str) -> event::PortFactory<S> {
    let name = ServiceName::new(name).unwrap();
    for _ in 0..1000 {
        match node.service_builder(&name).event().max_notifiers(1).max_listeners(1).open_or_create() {
            Ok(service) => return service,
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
    }
    panic!("cannot open {name}");
}

struct Wake {
    service: event::PortFactory<S>,
    notifier: Notifier<S>,
}

trait Out {
    fn connected(&self) -> bool;
    fn send(&self, seq: u64, stamp: bool);
}
struct TopicOut<T: Payload> {
    service: publish_subscribe::PortFactory<S, T, ()>,
    publisher: Publisher<S, T, ()>,
    content: Content,
    wake: Option<(Rc<Wake>, EventId)>,
}
impl<T: Payload> Out for TopicOut<T> {
    fn connected(&self) -> bool {
        self.service.dynamic_config().number_of_subscribers() == 1
            && self.wake.as_ref().is_none_or(|(w, _)| w.service.dynamic_config().number_of_listeners() == 1)
    }

    fn send(&self, seq: u64, stamp: bool) {
        let mut sample = self.publisher.loan_uninit().unwrap();
        let p = sample.payload_mut().as_mut_ptr();
        let sample = unsafe {
            self.content.write(p, seq);
            p.cast::<u64>().write(if stamp { now(MONOTONIC) } else { 0 });
            sample.assume_init()
        };
        sample.send().unwrap();
        if let Some((wake, id)) = &self.wake {
            wake.notifier.notify_with_custom_event_id(*id).unwrap();
        }
    }
}

// What a reader has seen between two points in time.
#[derive(Default)]
struct Log {
    from: u64,
    to: u64,
    delays: [Vec<u64>; 3], // ns, one list for each of KINDS
    lost: u64,
    bad: u64,
}

trait In {
    fn take(&mut self, log: Option<&mut Log>) -> usize; // everything that waits
}
struct TopicIn<T: Payload> {
    subscriber: Subscriber<S, T, ()>,
    content: Content,
    last: u64,
}
impl<T: Payload> In for TopicIn<T> {
    fn take(&mut self, mut log: Option<&mut Log>) -> usize {
        let mut n = 0;
        while let Some(sample) = self.subscriber.receive().unwrap() {
            let at = if log.is_some() { now(MONOTONIC) } else { 0 };
            let sample = sample.payload();
            let head = unsafe { (sample as *const T).cast::<Head>().read() };
            let good = self.content.good(sample, head.seq);
            n += 1;
            if let Some(log) = &mut log {
                if head.stamp_ns >= log.from && head.stamp_ns < log.to {
                    log.delays[T::KIND].push(at - head.stamp_ns);
                    log.bad += !good as u64;
                    log.lost += head.seq - self.last - 1;
                }
            } else {
                assert!(good && head.seq == self.last + 1, "a sample was lost or damaged");
            }
            self.last = head.seq;
        }
        n
    }
}

struct Topics {
    node: Node<S>,
    prefix: String,
    how: String,
    out: Vec<(Box<dyn Out>, u64)>, // and the period, ns
    ins: Vec<Box<dyn In>>,
    listeners: Vec<Listener<S>>, // set: one per topic
    shared: Option<Rc<Wake>>,    // event: one for all topics of a direction
}
impl Topics {
    fn new(prefix: &str, how: &str) -> Self {
        let node = NodeBuilder::new().create::<S>().unwrap();
        Self { node, prefix: prefix.into(), how: how.into(), out: vec![], ins: vec![], listeners: vec![], shared: None }
    }

    fn add<T: Payload>(&mut self, sending: bool, name: &str, period_us: u64) {
        let topic = format!("{}/{}", self.prefix, name);
        let service = service::<T>(&self.node, &topic);
        let content = Content::new::<T>(self.how != "exchange");
        if sending {
            let wake = match self.how.as_str() {
                "set" => {
                    let service = event_service(&self.node, &topic);
                    let notifier = service.notifier_builder().create().unwrap();
                    Some((Rc::new(Wake { service, notifier }), EventId::new(0)))
                }
                "event" => Some((self.shared.clone().unwrap(), EventId::new(self.out.len()))),
                _ => None,
            };
            let publisher = service.publisher_builder().max_loaned_samples(1).create().unwrap();
            self.out.push((Box::new(TopicOut { service, publisher, content, wake }), period_us * 1000));
        } else {
            if self.how == "set" {
                self.listeners.push(event_service(&self.node, &topic).listener_builder().create().unwrap());
            }
            let subscriber = service.subscriber_builder().create().unwrap();
            self.ins.push(Box::new(TopicIn::<T> { subscriber, content, last: 0 }));
        }
    }

    fn direction(&mut self, sending: bool, from_sensors: bool) {
        if self.how == "event" {
            let name = format!("{}/wake_{}", self.prefix, if from_sensors { "planner" } else { "sensors" });
            let service = event_service(&self.node, &name);
            if sending {
                let notifier = service.notifier_builder().create().unwrap();
                self.shared = Some(Rc::new(Wake { service, notifier }));
            } else {
                self.listeners.push(service.listener_builder().create().unwrap());
            }
        }
        if from_sensors {
            self.add::<Imu>(sending, "imu", 1000);
            self.add::<WheelSpeeds>(sending, "wheel_speeds", 2000);
            self.add::<SteeringAngle>(sending, "steering_angle", 2000);
            self.add::<BrakePressure>(sending, "brake_pressure", 2000);
            self.add::<MotorState>(sending, "motor_state", 5000);
            self.add::<GnssFix>(sending, "gnss_fix", 100000);
            self.add::<Odometry>(sending, "odometry", 10000);
            self.add::<RadarTargets>(sending, "radar_targets", 50000);
            self.add::<Ultrasonic>(sending, "ultrasonic", 20000);
            self.add::<BatteryState>(sending, "battery_state", 100000);
            self.add::<Temperatures>(sending, "temperatures", 100000);
            self.add::<DriverInput>(sending, "driver_input", 10000);
            self.add::<CameraImage>(sending, "camera_image", 33333);
            self.add::<DepthImage>(sending, "depth_image", 33333);
        } else {
            self.add::<ObjectList>(sending, "object_list", 50000);
            self.add::<LaneModel>(sending, "lane_model", 33333);
            self.add::<Trajectory>(sending, "trajectory", 20000);
            self.add::<SteeringCommand>(sending, "steering_command", 5000);
            self.add::<BrakeCommand>(sending, "brake_command", 5000);
            self.add::<ThrottleCommand>(sending, "throttle_command", 5000);
            self.add::<OccupancyGrid>(sending, "occupancy_grid", 100000);
            self.add::<SystemStatus>(sending, "system_status", 100000);
        }
    }

    fn connected(&self) -> bool {
        self.out.iter().all(|(o, _)| o.connected())
    }
}

struct Args {
    how: String,
    cpus: Vec<usize>,
    seconds: f64,
    prefix: String,
    start: u64,
    sensors: bool,
}

// ---- poll, set, event

fn write_at_rates(a: &Args, to: u64) {
    pin(a.cpus[if a.sensors { 0 } else { 2 }]);
    let mut t = Topics::new(&a.prefix, &a.how);
    t.direction(true, a.sensors);
    while !t.connected() {
        assert!(now(MONOTONIC) < a.start, "not connected in time");
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut due: Vec<(u64, u64)> = // at, seq. Not all at once
        t.out.iter().enumerate().map(|(i, (_, period))| (a.start + (i as u64 * 373_000) % period, 0)).collect();
    loop {
        let next = due.iter().map(|d| d.0).min().unwrap();
        if next >= to + 10_000_000 {
            break;
        }
        sleep_until(next);
        for ((at, seq), (out, period)) in due.iter_mut().zip(&t.out) {
            if *at <= next {
                *seq += 1;
                out.send(*seq, true);
                *at += period;
            }
        }
    }
    sleep_until(to + 110_000_000); // the readers of both processes are done by then
}

fn read_all(a: &Args, log: &mut Log, stop: &AtomicBool) {
    pin(a.cpus[if a.sensors { 1 } else { 3 }]);
    let mut t = Topics::new(&a.prefix, &a.how);
    t.direction(false, !a.sensors);
    let timeout = Duration::from_millis(20);
    match a.how.as_str() {
        "set" => {
            let set = WaitSetBuilder::new().signal_handling_mode(SignalHandlingMode::Disabled).create::<S>().unwrap();
            let guards: Vec<_> = t.listeners.iter().map(|l| set.attach_notification(l).unwrap()).collect();
            while !stop.load(Ordering::Relaxed) {
                set.wait_and_process_once_with_timeout(
                    |id| {
                        if let Some(i) = guards.iter().position(|g| id.has_event_from(g)) {
                            t.listeners[i].try_wait(|_| {}).unwrap();
                            t.ins[i].take(Some(log));
                        }
                        CallbackProgression::Continue
                    },
                    timeout,
                )
                .unwrap();
            }
        }
        "event" => {
            while !stop.load(Ordering::Relaxed) {
                let mut ready = 0u64;
                t.listeners[0].timed_wait(|e| ready |= 1 << e.id.as_value(), timeout).unwrap();
                while ready != 0 {
                    t.ins[ready.trailing_zeros() as usize].take(Some(log));
                    ready &= ready - 1;
                }
            }
        }
        _ => {
            while !stop.load(Ordering::Relaxed) {
                for i in &mut t.ins {
                    i.take(Some(log));
                }
            }
        }
    }
}

fn run_at_rates(a: &Args) {
    let from = a.start + 300_000_000;
    let to = from + (a.seconds * 1e9) as u64;
    let stop = AtomicBool::new(false);
    let clocks = [Mutex::new(0), Mutex::new(0)];
    let mut log = Log { from, to, ..Default::default() };
    log.delays.iter_mut().for_each(|d| d.reserve(100_000));
    let mut cpu = [0.0; 2];
    std::thread::scope(|scope| {
        let (clocks, stop, log) = (&clocks, &stop, &mut log);
        scope.spawn(move || {
            *clocks[0].lock().unwrap() = my_clock();
            write_at_rates(a, to);
        });
        scope.spawn(move || {
            *clocks[1].lock().unwrap() = my_clock();
            read_all(a, log, stop);
        });
        let read = || [now(*clocks[0].lock().unwrap()), now(*clocks[1].lock().unwrap())];
        sleep_until(from);
        let before = read();
        sleep_until(to);
        let after = read();
        for i in 0..2 {
            cpu[i] = 100.0 * (after[i] - before[i]) as f64 / (a.seconds * 1e9);
        }
        sleep_until(to + 60_000_000);
        stop.store(true, Ordering::Relaxed);
    });
    let mut text = format!(
        "bench=rates impl=iceoryx2 how={} process={} writer_cpu_percent={:.3} reader_cpu_percent={:.3} lost={} bad={}\n",
        a.how, if a.sensors { "sensors" } else { "planner" }, cpu[0], cpu[1], log.lost, log.bad
    );
    for (size, delays) in KINDS.iter().zip(&log.delays) {
        write!(text, "bench=delays impl=iceoryx2 how={} size={} ns=", a.how, size).unwrap();
        delays.iter().for_each(|d| write!(text, "{d},").unwrap());
        text.push('\n');
    }
    print!("{text}");
}

// ---- exchange, frames

fn run_exchange(a: &Args) {
    let (warm, rounds) = if a.how == "frames" { (20u64, 200u64) } else { (2000, 40000) };
    pin(a.cpus[if a.sensors { 0 } else { 1 }]);
    let mut t = Topics::new(&a.prefix, &a.how);
    t.direction(true, a.sensors);
    t.direction(false, !a.sensors);
    while !t.connected() {
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut begin = 0;
    for r in 1..=warm + rounds {
        if r == warm + 1 {
            begin = now(MONOTONIC);
        }
        if a.sensors {
            t.out.iter().for_each(|(o, _)| o.send(r, false));
        }
        for i in &mut t.ins {
            while i.take(None) == 0 {}
        }
        if !a.sensors {
            t.out.iter().for_each(|(o, _)| o.send(r, false));
        }
    }
    let ns = (now(MONOTONIC) - begin) as f64 / rounds as f64;
    if a.sensors {
        println!("bench=exchange impl=iceoryx2 how={} round_us={:.3} sample_ns={:.1}", a.how, ns / 1000.0, ns / 22.0);
    }
    std::thread::sleep(Duration::from_millis(20)); // the other process takes our last samples
}

macro_rules! sizes {
    ($($t:ty),*) => { [$(size_of::<$t>().to_string()),*].join(",") };
}

fn main() {
    set_log_level(LogLevel::Error);
    let v: Vec<String> = std::env::args().collect();
    let get = |i: usize, default: &str| v.get(i).cloned().unwrap_or(default.into());
    let mut a = Args {
        how: get(1, ""),
        cpus: get(2, "0,1,3,4").split(',').map(|c| c.parse().unwrap()).collect(),
        seconds: get(3, "2").parse().unwrap(),
        prefix: get(4, &format!("two/{}", std::process::id())),
        start: get(5, "0").parse().unwrap(),
        sensors: v.len() < 5,
    };
    assert!(["poll", "set", "event", "exchange", "frames"].contains(&a.how.as_str()), "poll|set|event|exchange|frames");
    let mut child = None;
    if a.sensors {
        println!(
            "bench=types bytes={}",
            sizes!(
                Imu, WheelSpeeds, SteeringAngle, BrakePressure, MotorState, GnssFix, Odometry, RadarTargets, Ultrasonic,
                BatteryState, Temperatures, DriverInput, CameraImage, DepthImage, ObjectList, LaneModel, Trajectory,
                SteeringCommand, BrakeCommand, ThrottleCommand, OccupancyGrid, SystemStatus
            )
        );
        a.start = now(MONOTONIC) + 2_000_000_000; // time to connect; "set" can take 0.7 s
        child = Some(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([&a.how, &get(2, "0,1,3,4"), &get(3, "2"), &a.prefix, &a.start.to_string()])
                .spawn()
                .unwrap(),
        );
    }
    if ["exchange", "frames"].contains(&a.how.as_str()) {
        run_exchange(&a);
    } else {
        // The planner prints first.
        if let Some(mut c) = child.take() {
            run_at_rates(&a);
            assert!(c.wait().unwrap().success(), "the other process failed");
        } else {
            run_at_rates(&a);
        }
    }
    if let Some(mut c) = child {
        assert!(c.wait().unwrap().success(), "the other process failed");
    }
}
