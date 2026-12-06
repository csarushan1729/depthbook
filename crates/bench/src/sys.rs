//! Small OS helpers with no dependencies: CPU name, pinning to one core, and
//! resident memory. Linux uses libc (which std already links); Windows uses
//! kernel32; anything else degrades gracefully.

/// CPU brand string from `cpuid` (works on every x86-64 OS).
// `__cpuid` became a safe fn in recent Rust; `unsafe` keeps older compilers happy.
#[allow(unused_unsafe)]
pub fn cpu_name() -> String {
    #[cfg(target_arch = "x86_64")]
    {
        use core::arch::x86_64::__cpuid;
        // SAFETY: cpuid is always available on x86-64.
        let max_ext = unsafe { __cpuid(0x8000_0000) }.eax;
        if max_ext >= 0x8000_0004 {
            let mut bytes = Vec::with_capacity(48);
            for leaf in 0x8000_0002u32..=0x8000_0004 {
                let r = unsafe { __cpuid(leaf) };
                for v in [r.eax, r.ebx, r.ecx, r.edx] {
                    bytes.extend_from_slice(&v.to_le_bytes());
                }
            }
            let s = String::from_utf8_lossy(&bytes);
            return s.trim_matches(char::from(0)).trim().to_string();
        }
    }
    "unknown CPU".into()
}

/// Pin the calling thread to logical CPU `cpu`. Returns false if unsupported or
/// refused. Hybrid laptop CPUs (Intel 12th gen+) mix fast and slow cores, and the
/// OS may migrate a benchmark between them mid-run; pinning removes that noise.
pub fn pin_to_cpu(cpu: usize) -> bool {
    imp::pin(cpu)
}

/// Resident memory of this process in bytes (Linux RSS, Windows working set).
pub fn resident_bytes() -> Option<u64> {
    imp::resident()
}

#[cfg(target_os = "linux")]
mod imp {
    extern "C" {
        fn sched_setaffinity(pid: i32, cpusetsize: usize, mask: *const u64) -> i32;
    }
    pub fn pin(cpu: usize) -> bool {
        if cpu >= 1024 {
            return false;
        }
        let mut mask = [0u64; 16]; // cpu_set_t: 1024 bits
        mask[cpu / 64] |= 1 << (cpu % 64);
        // SAFETY: pointer and size describe a valid 128-byte cpu_set_t.
        unsafe { sched_setaffinity(0, std::mem::size_of_val(&mask), mask.as_ptr()) == 0 }
    }
    pub fn resident() -> Option<u64> {
        let s = std::fs::read_to_string("/proc/self/statm").ok()?;
        let pages: u64 = s.split_whitespace().nth(1)?.parse().ok()?;
        Some(pages * 4096)
    }
}

#[cfg(any(windows, winapi_check))]
mod win {
    use std::ffi::c_void;
    #[repr(C)]
    #[derive(Default)]
    #[allow(non_snake_case)]
    pub struct ProcessMemoryCounters {
        pub cb: u32,
        pub PageFaultCount: u32,
        pub PeakWorkingSetSize: usize,
        pub WorkingSetSize: usize,
        pub QuotaPeakPagedPoolUsage: usize,
        pub QuotaPagedPoolUsage: usize,
        pub QuotaPeakNonPagedPoolUsage: usize,
        pub QuotaNonPagedPoolUsage: usize,
        pub PagefileUsage: usize,
        pub PeakPagefileUsage: usize,
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentThread() -> *mut c_void;
        fn GetCurrentProcess() -> *mut c_void;
        fn SetThreadAffinityMask(thread: *mut c_void, mask: usize) -> usize;
        fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }
    pub fn pin(cpu: usize) -> bool {
        if cpu >= usize::BITS as usize {
            return false;
        }
        // SAFETY: pseudo-handle for the current thread; mask is a plain integer.
        unsafe { SetThreadAffinityMask(GetCurrentThread(), 1usize << cpu) != 0 }
    }
    pub fn resident() -> Option<u64> {
        let mut c = ProcessMemoryCounters {
            cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
            ..Default::default()
        };
        // SAFETY: `c` is a correctly sized, writable PROCESS_MEMORY_COUNTERS.
        let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb) };
        (ok != 0).then_some(c.WorkingSetSize as u64)
    }
}

#[cfg(windows)]
use win as imp;

#[cfg(not(any(target_os = "linux", windows)))]
mod imp {
    pub fn pin(_cpu: usize) -> bool {
        false
    }
    pub fn resident() -> Option<u64> {
        None
    }
}
