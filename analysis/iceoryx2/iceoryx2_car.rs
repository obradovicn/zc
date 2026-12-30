// The small self-driving car of bench/bench_car.cpp, which describes it, with iceoryx2 in plain Rust: the same
// 11 processes, topics, types, rates, work, situations, measurements and output.
//
// It uses iceoryx2 as its example event_based_communication does: every topic has an event service next to it,
// the writer calls notify() after send(), and readers sleep in a WaitSet with one listener per topic. Settings
// are the defaults (a full buffer drops its oldest sample) but for the sizes: as many readers per topic as
// there are, and as many samples per reader as zc's kGrant, waiting and in use together.
//
// Copy to benchmarks/publish-subscribe/src/bin/ of an iceoryx2 v0.10.1 clone, then
//   cargo build --release --bin iceoryx2_car
//   target/release/iceoryx2_car normal|busy|nice|hang|crash [SECONDS, default 3]
use core::cell::{Cell, RefCell};
use core::mem::size_of;
use core::time::Duration;
use iceoryx2::port::{listener::Listener, notifier::Notifier, publisher::Publisher, subscriber::Subscriber};
use iceoryx2::prelude::*;
use iceoryx2::service::port_factory::{event, publish_subscribe};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command as Program, Stdio};

type S = ipc::Service;
const US: u64 = 1000;
const MS: u64 = 1000 * US;
const SECOND: u64 = 1000 * MS;

// ---- the types

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, ZeroCopySend)]
struct Head {
    seq: u64,
    sent_ns: u64,
    origin_ns: u64,
    handover_ns: u64,
}

const WIDTH: usize = 1920;
const HEIGHT: usize = 1080;
const SPOT: usize = 32;
const PIXELS: usize = WIDTH * HEIGHT * 3;
const MOST_POINTS: usize = 120000;
const FEWEST_POINTS: usize = 90000;

// Readers, of them with a listener, samples per reader
macro_rules! topics {
    ($($type:ident $name:literal $readers:literal $listeners:literal $each:literal { $($field:ident : $t:ty),* })*) => {
        $(#[repr(C)]
        #[derive(Debug, Clone, Copy, ZeroCopySend)]
        struct $type { head: Head, $($field: $t,)* tail: u64 }
        impl Topic for $type {
            const NAME: &'static str = $name;
            const READERS: usize = $readers;
            const LISTENERS: usize = $listeners;
            const EACH: usize = $each;
            fn head(&self) -> &Head { &self.head }
            fn tail(&self) -> u64 { self.tail }
            unsafe fn finish(p: *mut Self, head: Head) { unsafe { (*p).tail = head.seq; (*p).head = head; } }
        })*
    };
}
trait Topic: ZeroCopySend + core::fmt::Debug + 'static {
    const NAME: &'static str;
    const READERS: usize;
    const LISTENERS: usize;
    const EACH: usize;
    fn head(&self) -> &Head;
    fn tail(&self) -> u64;
    unsafe fn finish(p: *mut Self, head: Head);
}
#[repr(C)]
#[derive(Debug, Clone, Copy, ZeroCopySend)]
struct Point {
    x: f32,
    y: f32,
    z: f32,
    intensity: f32,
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
topics! {
    Image "image" 3 2 4 { width: u32, height: u32, stride: u64, pixels: [u8; PIXELS] }
    Points "points" 2 2 4 { count: u64, point: [Point; MOST_POINTS] }
    Imu "imu" 2 2 32 { accel: [f64; 3], gyro: [f64; 3] }
    Wheels "wheels" 2 2 32 { speed: [f64; 4] }
    Radar "radar" 2 1 8 { count: u64, target: [RadarTarget; 64] }
    Gnss "gnss" 2 2 8 { position: [f64; 3], covariance: [f64; 9] }
    Objects "objects" 3 2 8 { image: u64, count: u64, object: [Object; 128] }
    Obstacles "obstacles" 2 2 4 { count: u64, point: [Point; MOST_POINTS] }
    Pose "pose" 3 1 32 { position: [f64; 3], orientation: [f64; 4], velocity: [f64; 6], covariance: [f64; 36] }
    Trajectory "trajectory" 2 1 8 { image: u64, count: u64, point: [TrajectoryPoint; 100] }
    Command "command" 2 2 32 { tick_ns: u64, image: u64, camera_origin_ns: u64, camera_handover_ns: u64, steering: f64, brake: f64, throttle: f64 }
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
    fn clock_getcpuclockid(pid: i32, clock: *mut i32) -> i32;
    fn prctl(option: i32, value: u64) -> i32;
    fn getppid() -> i32;
    fn nice(more: i32) -> i32;
}
const MONOTONIC: i32 = 1;
const THREAD_CPU: i32 = 3;

fn read_clock(clock: i32) -> u64 {
    let mut t = Timespec { sec: 0, nsec: 0 };
    unsafe { clock_gettime(clock, &mut t) };
    t.sec as u64 * SECOND + t.nsec as u64
}
fn now_ns() -> u64 {
    read_clock(MONOTONIC)
}

fn sleep_until(ns: u64) {
    let t = Timespec { sec: (ns / SECOND) as i64, nsec: (ns % SECOND) as i64 };
    while unsafe { clock_nanosleep(MONOTONIC, 1, &t, core::ptr::null_mut()) } == 4 {}
}

// Work: until this thread has used `ns` of processor time since the object was made.
struct Work(u64);
impl Work {
    fn new() -> Self {
        Self(read_clock(THREAD_CPU))
    }
    fn until(&self, ns: u64) {
        while read_clock(THREAD_CPU) - self.0 < ns {}
    }
}

fn read_line() -> String {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    line
}

fn add(cell: &Cell<u64>, n: u64) {
    cell.set(cell.get() + n);
}

// ---- a process of the car and its topics

#[derive(Default)]
struct Node {
    prefix: String,
    who: String,
    born: u64,
    start: Cell<u64>, // the measured time is from..to
    from: Cell<u64>,
    to: Cell<u64>,
    end: Cell<u64>,
    lost: Cell<u64>,
    bad: Cell<u64>,
    samples: Cell<u64>,
    errors: Cell<u64>, // of send() and notify()
    lists: RefCell<BTreeMap<String, Vec<u64>>>,
}
impl Node {
    // Waits until the whole car is ready.
    fn ready(&self, outs: &[&dyn Connected]) {
        while !outs.iter().all(|o| o.connected()) {
            std::thread::sleep(Duration::from_micros(200));
        }
        println!("ready");
        let line = read_line();
        let t: Vec<u64> = line.split_whitespace().map(|t| t.parse().unwrap()).collect();
        if t.len() != 4 {
            std::process::exit(1); // the car did not start
        }
        self.start.set(t[0]);
        self.from.set(t[1]);
        self.to.set(t[2]);
        self.end.set(t[3]);
    }

    fn sleep_to(&self, ns: u64) -> bool {
        if ns >= self.end.get() {
            return false; // the drive is over
        }
        sleep_until(ns);
        true
    }

    fn measured(&self, sent_ns: u64) -> bool {
        sent_ns >= self.from.get() && sent_ns < self.to.get()
    }

    fn log(&self, what: &str, sent_ns: u64, ns: u64) {
        if self.measured(sent_ns) {
            let mut lists = self.lists.borrow_mut();
            if let Some(list) = lists.get_mut(what) {
                list.push(ns);
            } else {
                let mut list = Vec::with_capacity(20000);
                list.push(ns);
                lists.insert(what.into(), list);
            }
        }
    }

    // Calls on(ready), one bit per listener, until the drive is over.
    fn wait_for(&self, listeners: &[&Listener<S>], mut on: impl FnMut(u32)) {
        let set = WaitSetBuilder::new().signal_handling_mode(SignalHandlingMode::Disabled).create::<S>().unwrap();
        let guards: Vec<_> = listeners.iter().map(|l| set.attach_notification(*l).unwrap()).collect();
        loop {
            let mut ready = 0;
            set.wait_and_process_once_with_timeout(
                |id| {
                    if let Some(i) = guards.iter().position(|g| id.has_event_from(g)) {
                        listeners[i].try_wait(|_| {}).unwrap();
                        ready |= 1 << i;
                    }
                    CallbackProgression::Continue
                },
                Duration::from_millis(20),
            )
            .unwrap();
            if ready != 0 {
                on(ready);
            } else if now_ns() >= self.end.get() {
                return;
            }
        }
    }

    // Waits until everybody has stopped, then writes down what it saw.
    fn finish(&self) {
        read_line();
        let mut text = format!(
            "who={} what=counts lost={} bad={} samples={} errors={}\n",
            self.who,
            self.lost.get(),
            self.bad.get(),
            self.samples.get(),
            self.errors.get()
        );
        for (what, list) in self.lists.borrow().iter() {
            write!(text, "who={} what={} ns=", self.who, what).unwrap();
            list.iter().for_each(|ns| write!(text, "{ns},").unwrap());
            text.push('\n');
        }
        std::io::stdout().write_all(text.as_bytes()).unwrap();
    }
}

// The other processes open or create the same services at the same time: try again.
fn retry<T, E: core::fmt::Debug>(what: &str, mut f: impl FnMut() -> Result<T, E>) -> T {
    let until = now_ns() + 5 * SECOND;
    loop {
        match f() {
            Ok(t) => return t,
            Err(e) if now_ns() > until => panic!("{what}: {e:?}"),
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
    }
}

struct Services<T: Topic> {
    samples: publish_subscribe::PortFactory<S, T, ()>,
    events: event::PortFactory<S>,
}
impl<T: Topic> Services<T> {
    fn new(ice: &iceoryx2::node::Node<S>, n: &Node) -> Self {
        let name = ServiceName::new(&format!("{}/{}", n.prefix, T::NAME)).unwrap();
        Self {
            samples: retry(T::NAME, || {
                ice.service_builder(&name)
                    .publish_subscribe::<T>()
                    .max_publishers(1)
                    .max_subscribers(T::READERS)
                    .history_size(0)
                    .subscriber_max_buffer_size(T::EACH - 1)
                    .subscriber_max_borrowed_samples(1)
                    .open_or_create()
            }),
            events: retry(T::NAME, || {
                ice.service_builder(&name).event().max_notifiers(1).max_listeners(T::LISTENERS).open_or_create()
            }),
        }
    }
}

trait Connected {
    fn connected(&self) -> bool;
}
struct Out<'n, T: Topic> {
    node: &'n Node,
    services: Services<T>,
    publisher: Publisher<S, T, ()>,
    notifier: Notifier<S>,
    seq: Cell<u64>,
}
impl<'n, T: Topic> Out<'n, T> {
    fn new(ice: &iceoryx2::node::Node<S>, node: &'n Node) -> Self {
        let services = Services::<T>::new(ice, node);
        let publisher = services.samples.publisher_builder().max_loaned_samples(1).create().unwrap();
        let notifier = services.events.notifier_builder().create().unwrap();
        Self { node, services, publisher, notifier, seq: Cell::new(0) }
    }

    // fill(sample, number) writes all but head and tail.
    fn send(&self, origin_ns: u64, handover_ns: u64, fill: impl FnOnce(*mut T, u64)) {
        let mut loan = self.publisher.loan_uninit().unwrap();
        let p = loan.payload_mut().as_mut_ptr();
        add(&self.seq, 1);
        let seq = self.seq.get();
        fill(p, seq);
        let sample = unsafe {
            T::finish(p, Head { seq, sent_ns: now_ns(), origin_ns, handover_ns });
            loan.assume_init()
        };
        let sent = sample.send().is_ok();
        let told = self.notifier.notify().is_ok();
        if !sent || !told {
            add(&self.node.errors, 1);
        }
    }
}
impl<T: Topic> Connected for Out<'_, T> {
    fn connected(&self) -> bool {
        self.services.samples.dynamic_config().number_of_subscribers() == T::READERS
            && self.services.events.dynamic_config().number_of_listeners() == T::LISTENERS
    }
}

#[derive(PartialEq)]
enum Get {
    AllAndWake,
    Latest,
}
struct In<'n, T: Topic> {
    node: &'n Node,
    get: Get,
    hop: String,
    subscriber: Subscriber<S, T, ()>,
    listener: Option<Listener<S>>,
    last: Cell<u64>,
    first_ns: Cell<u64>, // when the first sample came
    _services: Services<T>,
}
impl<'n, T: Topic> In<'n, T> {
    fn new(ice: &iceoryx2::node::Node<S>, node: &'n Node, get: Get) -> Self {
        let services = Services::<T>::new(ice, node);
        let size = if get == Get::Latest { 1 } else { T::EACH - 1 };
        Self {
            node,
            hop: format!("hop_{}", T::NAME),
            subscriber: retry(T::NAME, || services.samples.subscriber_builder().buffer_size(size).create()),
            listener: (get == Get::AllAndWake).then(|| retry(T::NAME, || services.events.listener_builder().create())),
            get,
            last: Cell::new(0),
            first_ns: Cell::new(0),
            _services: services,
        }
    }

    fn listener(&self) -> &Listener<S> {
        self.listener.as_ref().unwrap()
    }

    // f(sample, hand-over time since the sensor), in place, for everything that waits.
    fn each(&self, mut f: impl FnMut(&T, u64)) {
        while let Some(sample) = self.subscriber.receive().unwrap() {
            let at = now_ns();
            let t: &T = sample.payload();
            let head = t.head();
            let hop = at - head.sent_ns;
            if self.node.measured(head.sent_ns) {
                add(&self.node.samples, 1);
                add(&self.node.bad, (t.tail() != head.seq) as u64);
                if self.get != Get::Latest {
                    self.node.log(&self.hop, head.sent_ns, hop);
                    add(&self.node.lost, if self.last.get() == 0 { 0 } else { head.seq - self.last.get() - 1 });
                }
            }
            if self.last.get() == 0 {
                self.first_ns.set(at);
            }
            self.last.set(head.seq);
            f(t, head.handover_ns + hop);
        }
    }
}

// ---- what the processes do

type Ice = iceoryx2::node::Node<S>;

fn spot_x(image: u64) -> usize {
    image as usize * 37 % (WIDTH - SPOT)
}
fn spot_y(image: u64) -> usize {
    image as usize * 23 % (HEIGHT - SPOT)
}
fn points_in(cloud: u64) -> usize {
    FEWEST_POINTS + cloud as usize * 7919 % (MOST_POINTS - FEWEST_POINTS + 1)
}

fn camera(ice: &Ice, n: &Node) {
    let image = Out::<Image>::new(ice, n);
    let scene: Vec<u8> = (0..PIXELS).map(|i| (i * 31 % 127) as u8).collect(); // in the camera's own memory
    n.ready(&[&image]);
    let mut k = 0;
    while n.sleep_to(n.start.get() + k * SECOND / 30) {
        image.send(now_ns(), 0, |i, seq| unsafe {
            (*i).width = WIDTH as u32;
            (*i).height = HEIGHT as u32;
            (*i).stride = WIDTH as u64 * 3;
            let pixels = (&raw mut (*i).pixels).cast::<u8>();
            core::ptr::copy_nonoverlapping(scene.as_ptr(), pixels, PIXELS);
            for y in 0..SPOT {
                pixels.add((spot_y(seq) + y) * WIDTH * 3 + spot_x(seq) * 3).write_bytes(255, SPOT * 3);
            }
        });
        k += 1;
    }
}

fn lidar(ice: &Ice, n: &Node) {
    let points = Out::<Points>::new(ice, n);
    let scene: Vec<Point> = (0..MOST_POINTS)
        .map(|i| Point { x: (i % 400) as f32, y: (i % 300) as f32, z: (i % 5) as f32 * 0.1, intensity: 1.0 })
        .collect();
    n.ready(&[&points]);
    let mut k = 0;
    while n.sleep_to(n.start.get() + 7 * MS + k * SECOND / 10) {
        points.send(now_ns(), 0, |p, seq| unsafe {
            (*p).count = points_in(seq) as u64;
            core::ptr::copy_nonoverlapping(scene.as_ptr(), (&raw mut (*p).point).cast::<Point>(), points_in(seq));
        });
        k += 1;
    }
}

fn vehicle(ice: &Ice, n: &Node) {
    let imu = Out::<Imu>::new(ice, n);
    let wheels = Out::<Wheels>::new(ice, n);
    let radar = Out::<Radar>::new(ice, n);
    let gnss = Out::<Gnss>::new(ice, n);
    n.ready(&[&imu, &wheels, &radar, &gnss]);
    let periods = [MS, 2 * MS, 50 * MS, 100 * MS];
    let mut at = [0, 1, 2, 3].map(|i| n.start.get() + i * 170 * US); // not all at once
    loop {
        let i = (0..4).min_by_key(|&i| at[i]).unwrap();
        if !n.sleep_to(at[i]) {
            return;
        }
        at[i] += periods[i];
        let t = now_ns();
        match i {
            0 => {
                imu.send(t, 0, |s, k| unsafe {
                    (*s).accel = [k as f64 * 0.001; 3];
                    (*s).gyro = [k as f64 * 0.001; 3];
                });
                n.log("send_imu", t, now_ns() - t);
            }
            1 => wheels.send(t, 0, |s, k| unsafe { (*s).speed = [(k % 30) as f64; 4] }),
            2 => radar.send(t, 0, |s, k| unsafe {
                (*s).count = 64;
                (*s).target = [RadarTarget { range: k as f64, azimuth: 0.1, speed: 2.0, cross_section: 1.0 }; 64];
            }),
            _ => gnss.send(t, 0, |s, k| unsafe {
                (*s).position = [k as f64; 3];
                (*s).covariance = [0.01; 9];
            }),
        }
    }
}

fn detector(ice: &Ice, n: &Node) {
    let objects = Out::<Objects>::new(ice, n);
    let images = In::<Image>::new(ice, n, Get::AllAndWake);
    n.ready(&[&objects]);
    n.wait_for(&[images.listener()], |_| {
        images.each(|i, handover| {
            let work = Work::new();
            let sum: u64 = i.pixels.iter().step_by(64).map(|&p| p as u64).sum(); // looks at all of it
            let (mut x, mut y, mut found) = (0, 0, 0);
            for row in (0..i.height as usize).step_by(4) {
                for col in (0..i.width as usize).step_by(4) {
                    if i.pixels[row * i.stride as usize + col * 3 + 1] == 255 {
                        x += col;
                        y += row;
                        found += 1;
                    }
                }
            }
            let near = |total: usize, corner| found != 0 && (corner..corner + SPOT).contains(&(total / found));
            if sum == 0 || !near(x, spot_x(i.head.seq)) || !near(y, spot_y(i.head.seq)) {
                add(&n.bad, 1);
            }
            work.until(5 * MS);
            objects.send(i.head.origin_ns, handover, |o, _| unsafe {
                (*o).image = i.head.seq;
                (*o).count = 128;
                (*o).object = [Object { position: [x as f64, y as f64, 0.0], size: [4.0, 2.0, 1.5], speed: 10.0, heading: 0.0 }; 128];
            });
        })
    });
}

fn ground_filter(ice: &Ice, n: &Node) {
    let obstacles = Out::<Obstacles>::new(ice, n);
    let points = In::<Points>::new(ice, n, Get::AllAndWake);
    n.ready(&[&obstacles]);
    n.wait_for(&[points.listener()], |_| {
        points.each(|p, handover| {
            let work = Work::new();
            obstacles.send(p.head.origin_ns, handover, |o, _| unsafe {
                let to = (&raw mut (*o).point).cast::<Point>(); // from shared memory to shared memory
                let mut count = 0;
                for point in &p.point[..p.count as usize] {
                    if point.z > 0.25 {
                        to.add(count).write(*point);
                        count += 1;
                    }
                }
                (*o).count = count as u64;
                work.until(2 * MS);
            });
        })
    });
}

fn localization(ice: &Ice, n: &Node) {
    let pose = Out::<Pose>::new(ice, n);
    let imu = In::<Imu>::new(ice, n, Get::AllAndWake);
    let wheels = In::<Wheels>::new(ice, n, Get::AllAndWake);
    let gnss = In::<Gnss>::new(ice, n, Get::AllAndWake);
    let (mut speed, mut x) = (0.0, 0.0);
    n.ready(&[&pose]);
    n.wait_for(&[gnss.listener(), wheels.listener(), imu.listener()], |ready| {
        if ready & 1 != 0 {
            gnss.each(|g, _| x = 0.9 * x + 0.1 * g.position[0]);
        }
        if ready & 2 != 0 {
            wheels.each(|w, _| speed = w.speed[0]);
        }
        if ready & 4 != 0 {
            imu.each(|i, handover| {
                let work = Work::new();
                x += speed * 0.001 + i.accel[0] * 1e-6;
                work.until(20 * US);
                pose.send(i.head.origin_ns, handover, |p, _| unsafe {
                    (*p).position = [x; 3];
                    (*p).orientation = [0.5; 4];
                    (*p).velocity = [speed; 6];
                    (*p).covariance = [0.01; 36];
                });
            });
        }
    });
}

fn planner(ice: &Ice, n: &Node) {
    let trajectory = Out::<Trajectory>::new(ice, n);
    let objects = In::<Objects>::new(ice, n, Get::AllAndWake);
    let obstacles = In::<Obstacles>::new(ice, n, Get::AllAndWake);
    let pose = In::<Pose>::new(ice, n, Get::Latest);
    let radar = In::<Radar>::new(ice, n, Get::Latest);
    let (mut image, mut origin, mut spent, mut x) = (0, 0, 0, 0.0);
    n.ready(&[&trajectory]);
    let mut plan = |work: Work, image: u64, origin: u64, spent: u64| {
        pose.each(|p, _| x = p.position[0]);
        radar.each(|r, _| x += r.target[0].speed * 1e-6);
        work.until(MS);
        trajectory.send(origin, spent, |t, _| unsafe {
            (*t).image = image;
            (*t).count = 100;
            for i in 0..100 {
                (*t).point[i] = TrajectoryPoint { x: x + i as f64, y: 0.0, heading: 0.0, speed: 10.0, time: i as f64 * 0.1 };
            }
        });
    };
    n.wait_for(&[objects.listener(), obstacles.listener()], |ready| {
        if ready & 1 != 0 {
            objects.each(|o, handover| {
                let work = Work::new();
                (image, origin, spent) = (o.image, o.head.origin_ns, handover);
                plan(work, image, origin, spent);
            });
        }
        if ready & 2 != 0 {
            obstacles.each(|o, _| {
                let work = Work::new();
                let points = points_in(o.head.seq);
                add(&n.bad, (o.count as usize != points / 5 * 2 + (points % 5 == 4) as usize) as u64); // two of five lie above the ground
                plan(work, image, origin, spent);
            });
        }
    });
}

fn controller(ice: &Ice, n: &Node) {
    let command = Out::<Command>::new(ice, n);
    let pose = In::<Pose>::new(ice, n, Get::Latest);
    let trajectory = In::<Trajectory>::new(ice, n, Get::Latest);
    let mut next: Command = unsafe { core::mem::zeroed() };
    let (mut origin, mut spent) = (0, 0);
    n.ready(&[&command]);
    for k in 0.. {
        let tick = n.start.get() + 250 * US + k * MS; // a quarter of a millisecond after the imu
        if !n.sleep_to(tick) {
            return;
        }
        let work = Work::new();
        trajectory.each(|t, _| {
            next.image = t.image; // until here; the wait for the tick does not count
            next.camera_origin_ns = t.head.origin_ns;
            next.camera_handover_ns = t.head.handover_ns;
            next.steering = t.point[0].heading;
        });
        pose.each(|p, _| {
            (origin, spent) = (p.head.origin_ns, p.head.handover_ns);
            next.throttle = p.velocity[0];
        });
        if origin == 0 {
            continue; // no pose yet
        }
        next.tick_ns = tick;
        work.until(20 * US);
        command.send(origin, spent, |c, _| unsafe { c.write(next) });
    }
}

fn actuator(ice: &Ice, n: &Node) {
    let commands = In::<Command>::new(ice, n, Get::AllAndWake);
    let mut image = 0;
    n.ready(&[]);
    n.wait_for(&[commands.listener()], |_| {
        commands.each(|c, handover| {
            let (sent, hop) = (c.head.sent_ns, handover - c.head.handover_ns);
            let at = sent + hop;
            n.log("imu_to_motor", sent, at - c.head.origin_ns);
            n.log("imu_handover", sent, handover);
            n.log("after_tick", sent, at - c.tick_ns);
            if c.image != image {
                image = c.image;
                n.log("camera_to_motor", sent, at - c.camera_origin_ns);
                n.log("camera_handover", sent, c.camera_handover_ns + hop);
            }
        })
    });
}

trait Recorded {
    fn wake(&self) -> &Listener<S>;
    fn save(&self, file: &RefCell<(Vec<u8>, usize)>);
    fn first_ns(&self) -> u64;
}
impl<T: Topic> Recorded for In<'_, T> {
    fn wake(&self) -> &Listener<S> {
        self.listener()
    }
    fn save(&self, file: &RefCell<(Vec<u8>, usize)>) {
        self.each(|t, _| put(file, t));
    }
    fn first_ns(&self) -> u64 {
        self.first_ns.get()
    }
}

fn recorder(ice: &Ice, n: &Node, hangs: bool) {
    let file = RefCell::new((vec![1u8; 64 << 20], 0)); // the last 64 MB
    let topics: [Box<dyn Recorded + '_>; 11] = [
        Box::new(In::<Imu>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Wheels>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Pose>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Command>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Radar>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Gnss>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Objects>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Trajectory>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Points>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Obstacles>::new(ice, n, Get::AllAndWake)),
        Box::new(In::<Image>::new(ice, n, Get::AllAndWake)),
    ];
    n.ready(&[]);
    let mut next_hang = n.from.get() + 200 * MS;
    n.wait_for(&topics.each_ref().map(|t| t.wake()), |ready| {
        for (i, t) in topics.iter().enumerate() {
            if ready >> i & 1 != 0 {
                t.save(&file);
            }
        }
        if hangs && now_ns() >= next_hang {
            sleep_until(next_hang + 300 * MS);
            next_hang += SECOND;
        }
    });
    if n.born > n.from.get() && topics.iter().all(|t| t.first_ns() != 0) {
        n.log("complete", n.from.get(), topics.iter().map(|t| t.first_ns()).max().unwrap() - n.born);
    }
}
fn put<T>(file: &RefCell<(Vec<u8>, usize)>, sample: &T) {
    let (file, end) = &mut *file.borrow_mut();
    if *end + size_of::<T>() > file.len() {
        *end = 0;
    }
    unsafe { core::ptr::copy_nonoverlapping((sample as *const T).cast::<u8>(), file.as_mut_ptr().add(*end), size_of::<T>()) };
    *end += size_of::<T>();
}

fn viewer(ice: &Ice, n: &Node) {
    let images = In::<Image>::new(ice, n, Get::Latest);
    let objects = In::<Objects>::new(ice, n, Get::Latest);
    n.ready(&[]);
    let mut k = 0;
    while n.sleep_to(n.start.get() + 20 * MS + k * SECOND / 10) {
        images.each(|i, _| {
            let spot = i.pixels[(spot_y(i.head.seq) + 5) * i.stride as usize + (spot_x(i.head.seq) + 5) * 3];
            let sum: u64 = i.pixels.iter().step_by(512).map(|&p| p as u64).sum();
            add(&n.bad, (spot != 255 || sum == 0) as u64);
        });
        objects.each(|_, _| {});
        k += 1;
    }
}

// ---- starting the processes

const ROLES: [&str; 11] = [
    "camera", "lidar", "vehicle", "detector", "ground_filter", "localization", "planner", "controller", "actuator",
    "recorder", "viewer",
];

fn run(role: &str, prefix: &str, hangs: bool) {
    if role.ends_with("loop") {
        assert!(role != "nice loop" || unsafe { nice(19) } == 19);
        loop {
            core::hint::black_box(0);
        }
    }
    let n = Node { prefix: prefix.into(), who: role.into(), born: now_ns(), ..Default::default() };
    let ice = NodeBuilder::new().create::<S>().unwrap();
    match role {
        "camera" => camera(&ice, &n),
        "lidar" => lidar(&ice, &n),
        "vehicle" => vehicle(&ice, &n),
        "detector" => detector(&ice, &n),
        "ground_filter" => ground_filter(&ice, &n),
        "localization" => localization(&ice, &n),
        "planner" => planner(&ice, &n),
        "controller" => controller(&ice, &n),
        "actuator" => actuator(&ice, &n),
        "recorder" => recorder(&ice, &n, hangs),
        "viewer" => viewer(&ice, &n),
        _ => unreachable!(),
    }
    n.finish();
}

struct Process {
    role: String,
    child: Child,
    out: BufReader<std::process::ChildStdout>,
}
impl Process {
    fn new(role: &str, prefix: &str, hangs: bool) -> Self {
        let parent = std::process::id() as i32;
        let mut program = Program::new(std::env::current_exe().unwrap());
        program.args(["process", role, prefix, if hangs { "hangs" } else { "" }]);
        program.stdin(Stdio::piped()).stdout(Stdio::piped());
        unsafe {
            program.pre_exec(move || {
                prctl(1, 9); // PR_SET_PDEATHSIG, SIGKILL: nothing stays behind
                if getppid() == parent { Ok(()) } else { Err(std::io::ErrorKind::Other.into()) }
            })
        };
        let mut child = program.spawn().unwrap();
        let out = BufReader::new(child.stdout.take().unwrap());
        Self { role: role.into(), child, out }
    }

    fn tell(&mut self, line: &str) {
        self.child.stdin.as_mut().unwrap().write_all(line.as_bytes()).unwrap();
    }

    fn cpu_ns(&self) -> u64 {
        let mut clock = 0;
        if unsafe { clock_getcpuclockid(self.child.id() as i32, &mut clock) } == 0 { read_clock(clock) } else { 0 }
    }

    // Its share of the shared memory it uses: memory of two processes counts half for each.
    fn shared_kb(&self) -> u64 {
        let text = std::fs::read_to_string(format!("/proc/{}/smaps_rollup", self.child.id())).unwrap_or_default();
        text.lines().find_map(|l| l.strip_prefix("Pss_Shmem:")?.split_whitespace().next()?.parse().ok()).unwrap_or(0)
    }
}

fn main() {
    set_log_level(LogLevel::Error);
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).is_some_and(|a| a == "process") {
        return run(&args[2], &args[3], args[4] == "hangs");
    }
    let how = args.get(1).cloned().unwrap_or_default();
    let seconds: f64 = args.get(2).map_or(3.0, |s| s.parse().unwrap());
    assert!(["normal", "busy", "nice", "hang", "crash"].contains(&how.as_str()) && seconds >= 2.0, "normal|busy|nice|hang|crash [SECONDS, at least 2]");

    let prefix = format!("car/p{}", std::process::id());
    let label = format!("impl=iceoryx2 case={how} ");
    let begin = now_ns();
    let mut car: Vec<Process> = ROLES.iter().map(|r| Process::new(r, &prefix, how == "hang")).collect();
    for p in &mut car {
        let mut line = String::new();
        p.out.read_line(&mut line).unwrap();
        assert!(line == "ready\n", "{} is not ready", p.role);
    }
    let mut text = format!("{label}who=car what=setup ns={},\n", now_ns() - begin);

    let processors = std::thread::available_parallelism().unwrap().get();
    let (loops, kind) = match how.as_str() {
        "busy" => (processors, "endless loop"),
        "nice" => (processors, "nice loop"),
        _ => (0, ""),
    };
    let mut others: Vec<Process> = (0..loops).map(|_| Process::new(kind, &prefix, false)).collect();

    let start = now_ns() + 50 * MS;
    let from = start + 300 * MS;
    let to = from + (seconds * 1e9) as u64;
    let end = to + 100 * MS;
    let when = format!("{start} {from} {to} {end}\n");
    car.iter_mut().for_each(|p| p.tell(&when));

    sleep_until(from);
    let cpu: Vec<u64> = car.iter().map(|p| p.cpu_ns()).collect();
    if how == "crash" {
        sleep_until(from + SECOND);
        let recorder = car.iter_mut().find(|p| p.role == "recorder").unwrap();
        recorder.child.kill().unwrap();
        recorder.child.wait().unwrap();
        *recorder = Process::new("recorder", &prefix, false);
        recorder.tell(&when);
    }
    sleep_until(to);
    for (p, before) in car.iter().zip(cpu) {
        let used = p.cpu_ns().wrapping_sub(before);
        if how != "crash" {
            writeln!(text, "{label}who={} what=cpu percent={:.6}", p.role, 100.0 * used as f64 / (seconds * 1e9)).unwrap();
        }
    }
    let kb: u64 = car.iter().map(|p| p.shared_kb()).sum();
    writeln!(text, "{label}who=car what=shared_memory kb={kb}").unwrap();
    for p in &mut others {
        p.child.kill().unwrap();
        p.child.wait().unwrap();
    }

    sleep_until(end + 50 * MS);
    car.iter_mut().for_each(|p| p.tell("stop\n"));
    for p in &mut car {
        let mut out = String::new();
        p.out.read_to_string(&mut out).unwrap();
        out.lines().filter(|l| *l != "ready").for_each(|l| writeln!(text, "{label}{l}").unwrap());
        assert!(p.child.wait().unwrap().success(), "{} failed", p.role);
    }
    print!("{text}");
}
