//! 当前进程资源快照。CPU 为进程全部线程；内存不是 Rust 存活堆大小。
#[derive(Clone, Copy)]
pub struct Snapshot {
    pub cpu_seconds: f64,
    pub working_set_bytes: usize,
    pub peak_working_set_bytes: usize,
}

/// 系统累计 idle/total 100ns ticks；kernel 包含 idle，不能重复相加。
#[cfg(windows)]
pub fn system_cpu() -> (u64, u64) {
    #[repr(C)]
    #[derive(Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetSystemTimes(idle: *mut FileTime, kernel: *mut FileTime, user: *mut FileTime) -> i32;
    }
    let (mut idle, mut kernel, mut user) = (
        FileTime::default(),
        FileTime::default(),
        FileTime::default(),
    );
    // SAFETY: 输出结构按 Win32 ABI 布局，三个指针均有效且可写。
    unsafe {
        assert_ne!(
            GetSystemTimes(&mut idle, &mut kernel, &mut user),
            0,
            "GetSystemTimes failed: {}",
            std::io::Error::last_os_error()
        );
    }
    let ticks = |t: FileTime| ((t.high as u64) << 32) | t.low as u64;
    (ticks(idle), ticks(kernel) + ticks(user))
}

#[cfg(not(windows))]
pub fn system_cpu() -> (u64, u64) {
    panic!("system resource measurement currently requires Windows");
}

#[cfg(windows)]
pub fn snapshot() -> Snapshot {
    use std::ffi::c_void;
    #[repr(C)]
    #[derive(Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }
    #[repr(C)]
    #[derive(Default)]
    struct Memory {
        cb: u32,
        page_faults: u32,
        peak_working_set: usize,
        working_set: usize,
        peak_paged: usize,
        paged: usize,
        peak_nonpaged: usize,
        nonpaged: usize,
        pagefile: usize,
        peak_pagefile: usize,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn GetProcessTimes(
            handle: *mut c_void,
            creation: *mut FileTime,
            exit: *mut FileTime,
            kernel: *mut FileTime,
            user: *mut FileTime,
        ) -> i32;
    }
    #[link(name = "psapi")]
    unsafe extern "system" {
        fn GetProcessMemoryInfo(handle: *mut c_void, counters: *mut Memory, size: u32) -> i32;
    }
    let (mut created, mut exited, mut kernel, mut user) = (
        FileTime::default(),
        FileTime::default(),
        FileTime::default(),
        FileTime::default(),
    );
    let mut memory = Memory {
        cb: std::mem::size_of::<Memory>() as u32,
        ..Memory::default()
    };
    // SAFETY: 当前进程伪句柄有效，结构体按 Win32 C ABI 布局且输出指针可写。
    unsafe {
        let handle = GetCurrentProcess();
        assert_ne!(
            GetProcessTimes(handle, &mut created, &mut exited, &mut kernel, &mut user),
            0,
            "GetProcessTimes failed: {}",
            std::io::Error::last_os_error()
        );
        assert_ne!(
            GetProcessMemoryInfo(handle, &mut memory, memory.cb),
            0,
            "GetProcessMemoryInfo failed: {}",
            std::io::Error::last_os_error()
        );
    }
    let ticks = |t: FileTime| ((t.high as u64) << 32) | t.low as u64;
    Snapshot {
        cpu_seconds: (ticks(kernel) + ticks(user)) as f64 / 10_000_000.0,
        working_set_bytes: memory.working_set,
        peak_working_set_bytes: memory.peak_working_set,
    }
}

#[cfg(not(windows))]
pub fn snapshot() -> Snapshot {
    // 不把不支持的资源数据伪装成零。当前采集器明确限定 Windows。
    panic!("isolated process resource measurement currently requires Windows");
}
