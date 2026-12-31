//! Liveness and identity of the processes recorded in the database.

/// Whether `pid` (or, if negative, a process group) can be signalled at all.
pub fn exists(pid: libc::pid_t) -> bool {
    // SAFETY: `kill` has no memory effects.
    let sent = unsafe { libc::kill(pid, 0) == 0 };
    sent || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// Whether the process that had `pid` when `started` was recorded still runs.
/// Without a recorded start time any live process with that PID counts.
pub fn alive(pid: libc::pid_t, started: Option<i64>) -> bool {
    pid > 0
        && exists(pid)
        && match probe(pid) {
            Probe::Running(now) => started.is_none_or(|then| then == now),
            Probe::Dead => false,
            Probe::Unknown => true,
        }
}

/// An opaque value telling apart processes that reuse a PID.
pub fn start_time(pid: u32) -> Option<i64> {
    match probe(libc::pid_t::try_from(pid).ok()?) {
        Probe::Running(started) => Some(started),
        _ => None,
    }
}

enum Probe {
    Running(i64),
    /// Exited, possibly not yet reaped.
    Dead,
    Unknown,
}

#[cfg(target_os = "macos")]
fn probe(pid: libc::pid_t) -> Probe {
    // SAFETY: the struct is plain data and `proc_pidinfo` writes at most `size` bytes.
    let (info, written, size) = unsafe {
        let mut info: libc::proc_bsdinfo = std::mem::zeroed();
        let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
        let buffer = std::ptr::from_mut(&mut info).cast();
        let written = libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, buffer, size);
        (info, written, size)
    };
    if written == size {
        if info.pbi_status == libc::SZOMB {
            return Probe::Dead;
        }
        let started = info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec;
        return Probe::Running(started as i64);
    }
    // A zombie is reported as missing.
    match std::io::Error::last_os_error().raw_os_error() {
        Some(libc::ESRCH) => Probe::Dead,
        _ => Probe::Unknown,
    }
}

#[cfg(target_os = "linux")]
fn probe(pid: libc::pid_t) -> Probe {
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return Probe::Unknown;
    };
    // The command name may contain spaces and parentheses, so skip past it.
    let Some((_, fields)) = stat.rsplit_once(')') else {
        return Probe::Unknown;
    };
    let mut fields = fields.split_whitespace();
    if matches!(fields.next(), Some("Z" | "X")) {
        return Probe::Dead;
    }
    // Field 22, `starttime`; the state above was field 3.
    match fields.nth(18).and_then(|f| f.parse().ok()) {
        Some(started) => Probe::Running(started),
        None => Probe::Unknown,
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn probe(_: libc::pid_t) -> Probe {
    Probe::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_reuse_zombies_and_foreign_processes() {
        let me = std::process::id() as libc::pid_t;
        let started = start_time(std::process::id());
        assert!(started.is_some());
        assert!(alive(me, started));
        assert!(alive(me, None));
        assert!(!alive(me, started.map(|s| s + 1)));
        // PID 1 belongs to another user, unless the tests run as root.
        assert!(alive(1, None));

        let mut child = std::process::Command::new("true").spawn().unwrap();
        let pid = child.id() as libc::pid_t;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while alive(pid, None) {
            assert!(
                std::time::Instant::now() < deadline,
                "zombie counted as alive"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(exists(pid), "the child is not reaped yet");
        child.wait().unwrap();
        assert!(!alive(pid, None));
    }
}
