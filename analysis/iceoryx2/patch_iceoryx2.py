#!/usr/bin/env python3
"""Experimental patches to iceoryx2 v0.10.1, for measuring where its latency goes.

  probe    prints the address of every shared word of a connection (init only)
  reclaim  send() no longer collects returned samples; loan() still does
  layout   every word written by one side gets its own cache line:
           queue write/read positions padded apart, slot arrays and the
           used-chunk list aligned to and rounded up to whole lines

usage: patch_iceoryx2.py ROOT probe [reclaim] [layout]

Apply to a throwaway clone (git clone --depth 1 --branch v0.10.1), then
cargo build --release --bin benchmark-publish-subscribe; undo with git checkout -- .
"""
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
IQ = root / "iceoryx2-bb/lock-free/src/spsc/index_queue.rs"
SQ = root / "iceoryx2-bb/lock-free/src/spsc/safely_overflowing_index_queue.rs"
UL = root / "iceoryx2-cal/src/zero_copy_connection/used_chunk_list.rs"
SND = root / "iceoryx2/src/port/details/sender.rs"


def sub(path, old, new, count=1):
    s = path.read_text()
    n = s.count(old)
    assert n == count, f"{path.name}: expected {count}, found {n}: {old[:70]!r}"
    path.write_text(s.replace(old, new))


INIT_END = "            self.is_memory_initialized.store(true, Ordering::Relaxed);\n            Ok(())"


def probe():
    for path, label, slots in ((IQ, "completion queue", "self.capacity"),
                               (SQ, "submission queue", "(self.capacity + 1)")):
        sub(path, INIT_END,
            f'''            iceoryx2_log::error!("LAYOUT {label}: write_position={{:#x}} read_position={{:#x}} slots={{:#x}} bytes={{}}",
                &self.write_position as *const _ as usize, &self.read_position as *const _ as usize,
                self.data_ptr.as_ptr() as usize, 8 * {slots});
''' + INIT_END)
    sub(UL, "            self.is_memory_initialized.store(true, Ordering::Relaxed);\n\n            Ok(())",
        '''            iceoryx2_log::error!("LAYOUT used chunk list: flags={:#x} bytes={}",
                self.data_ptr.as_ptr() as usize, self.capacity);
            self.is_memory_initialized.store(true, Ordering::Relaxed);

            Ok(())''')


def reclaim():
    sub(SND, """    ) -> Result<usize, SendError> {
        self.retrieve_returned_chunks();

        let mut number_of_recipients = 0;
        let mut delivery_error = None;""", """    ) -> Result<usize, SendError> {
        let mut number_of_recipients = 0;
        let mut delivery_error = None;""")


LINE = '''    /// One cache line per position: producer and consumer never share one.
    #[repr(C, align(64))]
    #[derive(Debug)]
    pub struct Line(AtomicU64);

    impl core::ops::Deref for Line {
        type Target = AtomicU64;
        fn deref(&self) -> &AtomicU64 {
            &self.0
        }
    }

'''


def lines(nbytes):  # bytes rounded up to whole cache lines
    return f"(({nbytes}) + 63) / 64 * 64"


def layout():
    for path, struct in ((IQ, "    #[repr(C)]\n    #[derive(Debug)]\n    pub struct IndexQueue<"),
                         (SQ, "    #[derive(Debug)]\n    #[repr(C)]\n    pub struct SafelyOverflowingIndexQueue<")):
        sub(path, struct, LINE + struct)
        sub(path, "        write_position: AtomicU64,\n        read_position: AtomicU64,",
            "        write_position: Line,\n        read_position: Line,")
        n = path.read_text().count("write_position: AtomicU64::new(0),")
        sub(path, "write_position: AtomicU64::new(0),", "write_position: Line(AtomicU64::new(0)),", n)
        sub(path, "read_position: AtomicU64::new(0),", "read_position: Line(AtomicU64::new(0)),", n)
    sub(IQ, """                    core::mem::size_of::<u64>() * self.capacity,
                    core::mem::align_of::<u64>())),""", f"""                    {lines("core::mem::size_of::<u64>() * self.capacity")},
                    64)),""")
    sub(IQ, "            unaligned_mem_size::<UnsafeCell<u64>>(capacity)\n",
        f"            unaligned_mem_size::<UnsafeCell<u64>>(0) + {lines('core::mem::size_of::<u64>() * capacity')} + 63\n")
    sub(SQ, """                    core::mem::size_of::<u64>() * (self.capacity + 1),
                    core::mem::align_of::<u64>())),""", f"""                    {lines("core::mem::size_of::<u64>() * (self.capacity + 1)")},
                    64)),""")
    sub(SQ, "            unaligned_mem_size::<UnsafeCell<u64>>(capacity + 1)\n",
        f"            unaligned_mem_size::<UnsafeCell<u64>>(0) + {lines('core::mem::size_of::<u64>() * (capacity + 1)')} + 63\n")
    sub(UL, """                        core::mem::size_of::<AtomicBool>() * self.capacity,
                        core::mem::align_of::<AtomicBool>())""", f"""                        {lines("core::mem::size_of::<AtomicBool>() * self.capacity")},
                        64)""")
    sub(UL, "            unaligned_mem_size::<AtomicBool>(capacity)\n",
        f"            unaligned_mem_size::<AtomicBool>(0) + {lines('core::mem::size_of::<AtomicBool>() * capacity')} + 63\n")


for name in sys.argv[2:]:
    {"probe": probe, "reclaim": reclaim, "layout": layout}[name]()
    print("applied", name)
