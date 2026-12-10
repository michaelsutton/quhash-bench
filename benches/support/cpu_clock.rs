use std::{io, time::Duration};

#[cfg(windows)]
pub const NAME: &str = "GetProcessTimes (user + kernel)";
#[cfg(windows)]
pub const UNITS_NS: u64 = 100;

#[cfg(windows)]
pub fn now() -> io::Result<Duration> {
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::Threading::{GetCurrentProcess, GetProcessTimes},
    };

    let mut created = FILETIME::default();
    let mut exited = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // The pseudo handle denotes this process and the four outputs are disjoint.
    let result = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut created,
            &mut exited,
            &mut kernel,
            &mut user,
        )
    };
    if result == 0 {
        return Err(io::Error::last_os_error());
    }
    let ticks = |t: FILETIME| ((t.dwHighDateTime as u64) << 32) | t.dwLowDateTime as u64;
    Ok(Duration::from_nanos(
        (ticks(kernel) + ticks(user)) * UNITS_NS,
    ))
}

#[cfg(target_os = "linux")]
pub const NAME: &str = "clock_gettime(CLOCK_PROCESS_CPUTIME_ID)";
#[cfg(target_os = "linux")]
pub const UNITS_NS: u64 = 1;

#[cfg(target_os = "linux")]
pub fn now() -> io::Result<Duration> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // The output pointer is valid and this clock includes all process threads.
    if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut time) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}

#[cfg(not(any(target_os = "linux", windows)))]
pub const NAME: &str = "unsupported";
#[cfg(not(any(target_os = "linux", windows)))]
pub const UNITS_NS: u64 = 0;

#[cfg(not(any(target_os = "linux", windows)))]
pub fn now() -> io::Result<Duration> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "process CPU measurements require Linux or Windows",
    ))
}
