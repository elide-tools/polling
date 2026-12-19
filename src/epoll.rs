//! Bindings to epoll (Linux, Android).

use std::io;
use std::os::unix::io::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[cfg(not(target_os = "redox"))]
use rustix::event::{eventfd, EventfdFlags};
#[cfg(not(target_os = "redox"))]
use rustix::time::{
    timerfd_create, timerfd_settime, Itimerspec, TimerfdClockId, TimerfdFlags, TimerfdTimerFlags,
};

use rustix::buffer::spare_capacity;
use rustix::event::{epoll, Timespec};
use rustix::fd::OwnedFd;
use rustix::fs::{fcntl_getfl, fcntl_setfl, OFlags};
use rustix::io::{fcntl_getfd, fcntl_setfd, read, write, FdFlags};
use rustix::pipe::{pipe, pipe_with, PipeFlags};

use crate::{Event, PollMode};

/// Waits at least this long use epoll's own millisecond timeout, rounded up and so at most a
/// millisecond late, instead of programming and draining the timerfd around every wait.
const COARSE_TIMEOUT: Duration = Duration::from_millis(10);

/// Longer waits use the timerfd again: epoll's timeout is an `i32` count of milliseconds.
const COARSE_TIMEOUT_LIMIT: Duration = Duration::from_secs(24 * 60 * 60);

fn coarse(timeout: Duration) -> bool {
    (COARSE_TIMEOUT..=COARSE_TIMEOUT_LIMIT).contains(&timeout)
}

/// Interface to epoll.
#[derive(Debug)]
pub struct Poller {
    /// File descriptor for the epoll instance.
    epoll_fd: OwnedFd,

    /// Notifier used to wake up epoll.
    notifier: Notifier,

    /// File descriptor for the timerfd that produces timeouts.
    ///
    /// Redox does not support timerfd.
    #[cfg(not(target_os = "redox"))]
    timer_fd: Option<OwnedFd>,

    /// Whether `timer_fd` currently has a deadline programmed.
    ///
    /// The timerfd and the notifier are registered once, level-triggered, and drained by reading
    /// them, so a wait only touches the timerfd when the requested deadline actually changes it.
    #[cfg(not(target_os = "redox"))]
    timer_armed: AtomicBool,
}

impl Poller {
    /// Creates a new poller.
    pub fn new() -> io::Result<Poller> {
        // Create an epoll instance.
        //
        // Use `epoll_create1` with `EPOLL_CLOEXEC`.
        let epoll_fd = epoll::create(epoll::CreateFlags::CLOEXEC)?;

        // Set up notifier and timerfd.
        let notifier = Notifier::new()?;
        #[cfg(not(target_os = "redox"))]
        let timer_fd = timerfd_create(
            TimerfdClockId::Monotonic,
            TimerfdFlags::CLOEXEC | TimerfdFlags::NONBLOCK,
        )
        .ok();

        let poller = Poller {
            epoll_fd,
            notifier,
            #[cfg(not(target_os = "redox"))]
            timer_fd,
            #[cfg(not(target_os = "redox"))]
            timer_armed: AtomicBool::new(false),
        };

        unsafe {
            #[cfg(not(target_os = "redox"))]
            if let Some(ref timer_fd) = poller.timer_fd {
                poller.add(
                    timer_fd.as_raw_fd(),
                    Event::readable(crate::TIMER_KEY),
                    PollMode::Level,
                )?;
            }

            poller.add(
                poller.notifier.as_fd().as_raw_fd(),
                Event::readable(crate::NOTIFY_KEY),
                PollMode::Level,
            )?;
        }

        #[cfg(feature = "tracing")]
        tracing::trace!(
            epoll_fd = ?poller.epoll_fd.as_raw_fd(),
            notifier = ?poller.notifier,
            "new",
        );
        Ok(poller)
    }

    /// Whether this poller supports level-triggered events.
    pub fn supports_level(&self) -> bool {
        true
    }

    /// Whether the poller supports edge-triggered events.
    pub fn supports_edge(&self) -> bool {
        true
    }

    /// Adds a new file descriptor.
    ///
    /// # Safety
    ///
    /// The `fd` must be a valid file descriptor. The usual condition of remaining registered in
    /// the `Poller` doesn't apply to `epoll`.
    pub unsafe fn add(&self, fd: RawFd, ev: Event, mode: PollMode) -> io::Result<()> {
        #[cfg(feature = "tracing")]
        let span = tracing::trace_span!(
            "add",
            epoll_fd = ?self.epoll_fd.as_raw_fd(),
            ?fd,
            ?ev,
        );
        #[cfg(feature = "tracing")]
        let _enter = span.enter();

        epoll::add(
            &self.epoll_fd,
            unsafe { rustix::fd::BorrowedFd::borrow_raw(fd) },
            epoll::EventData::new_u64(ev.key as u64),
            epoll_flags(&ev, mode) | ev.extra.flags,
        )?;

        Ok(())
    }

    /// Modifies an existing file descriptor.
    pub fn modify(&self, fd: BorrowedFd<'_>, ev: Event, mode: PollMode) -> io::Result<()> {
        #[cfg(feature = "tracing")]
        let span = tracing::trace_span!(
            "modify",
            epoll_fd = ?self.epoll_fd.as_raw_fd(),
            ?fd,
            ?ev,
        );
        #[cfg(feature = "tracing")]
        let _enter = span.enter();

        epoll::modify(
            &self.epoll_fd,
            fd,
            epoll::EventData::new_u64(ev.key as u64),
            epoll_flags(&ev, mode) | ev.extra.flags,
        )?;

        Ok(())
    }

    /// Deletes a source by descriptor number without borrowing the descriptor.
    ///
    /// # Safety
    /// `fd` must have been added to this poller and no descriptor reusing the number may have
    /// been added since. The descriptor itself may already be closed: closing dropped it from the
    /// interest list, and the resulting error is the only effect.
    pub unsafe fn delete_raw(&self, fd: RawFd) -> io::Result<()> {
        // SAFETY: epoll_ctl with a null event only removes; a stale number fails with EBADF/ENOENT.
        let res = unsafe {
            libc::epoll_ctl(
                self.epoll_fd.as_raw_fd(),
                libc::EPOLL_CTL_DEL,
                fd,
                std::ptr::null_mut(),
            )
        };
        if res == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Deletes a file descriptor.
    #[cfg_attr(not(feature = "tracing"), inline(always))]
    pub fn delete(&self, fd: BorrowedFd<'_>) -> io::Result<()> {
        #[cfg(feature = "tracing")]
        let span = tracing::trace_span!(
            "delete",
            epoll_fd = ?self.epoll_fd.as_raw_fd(),
            ?fd,
        );
        #[cfg(feature = "tracing")]
        let _enter = span.enter();

        epoll::delete(&self.epoll_fd, fd)?;

        Ok(())
    }

    /// Waits for I/O events with an optional deadline.
    #[allow(clippy::needless_update)]
    pub fn wait_deadline(&self, events: &mut Events, deadline: Option<Instant>) -> io::Result<()> {
        #[cfg(feature = "tracing")]
        let span = tracing::trace_span!(
            "wait",
            epoll_fd = ?self.epoll_fd.as_raw_fd(),
            ?deadline,
        );
        #[cfg(feature = "tracing")]
        let _enter = span.enter();

        let timeout = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        let drain_timer = self.arm_timer(timeout)?;

        #[cfg(not(target_os = "redox"))]
        let timer_fd = &self.timer_fd;
        #[cfg(target_os = "redox")]
        let timer_fd: Option<core::convert::Infallible> = None;

        // Timeout for epoll. In case of overflow, use no timeout.
        let timeout = match (timer_fd, timeout) {
            (_, Some(t)) if t == Duration::from_secs(0) => Some(Timespec::default()),
            (Some(_), Some(t)) if coarse(t) => Timespec::try_from(t).ok(),
            (None, Some(t)) => Timespec::try_from(t).ok(),
            _ => None,
        };

        self.wait_kernel(events, timeout.as_ref())?;
        self.settle(events, drain_timer);
        Ok(())
    }

    /// Program the timerfd for `timeout`, or disarm one left from an earlier wait. Returns whether
    /// the wait that follows must drain the timerfd.
    #[allow(clippy::needless_update)]
    fn arm_timer(&self, timeout: Option<Duration>) -> io::Result<bool> {
        #[cfg(target_os = "redox")]
        {
            let _ = timeout;
            return Ok(false);
        }
        #[cfg(not(target_os = "redox"))]
        {
            // Zero and coarse timeouts are handled by epoll itself, so only a fine deadline needs
            // the timerfd.
            let want_timer = matches!(timeout, Some(t) if !t.is_zero() && !coarse(t));
            let was_armed = self.timer_armed.load(Ordering::Relaxed);
            if let Some(ref timer_fd) = self.timer_fd {
                // The registration is permanent; only reprogram when the deadline changes, which
                // means when one is wanted now or when one is still programmed from an earlier wait.
                if want_timer || was_armed {
                    let new_val = Itimerspec {
                        it_interval: TS_ZERO,
                        it_value: match timeout {
                            Some(t) if want_timer => {
                                let mut ts = TS_ZERO;
                                ts.tv_sec = t.as_secs() as _;
                                ts.tv_nsec = t.subsec_nanos() as _;
                                ts
                            }
                            _ => TS_ZERO,
                        },
                        ..unsafe { std::mem::zeroed() }
                    };

                    timerfd_settime(timer_fd, TimerfdTimerFlags::empty(), &new_val)?;
                    self.timer_armed.store(want_timer, Ordering::Relaxed);
                }
            }
            Ok(want_timer || was_armed)
        }
    }

    /// The kernel wait alone, so tests can act between it and [`Self::settle`].
    fn wait_kernel(&self, events: &mut Events, timeout: Option<&Timespec>) -> io::Result<()> {
        epoll::wait(&self.epoll_fd, spare_capacity(&mut events.list), timeout)?;
        #[cfg(feature = "tracing")]
        tracing::trace!(
            epoll_fd = ?self.epoll_fd.as_raw_fd(),
            res = ?events.list.len(),
            "new events",
        );
        Ok(())
    }

    /// Drain the internal sources this wait reported. Both stay registered, so draining is what
    /// clears their readiness. The notifier is drained only when the kernel reported it by its own
    /// key: a notification landing after the wait returned belongs to the next wait, which the
    /// level-triggered registration then wakes at once instead of the notification being lost.
    fn settle(&self, events: &Events, drain_timer: bool) {
        if reported(events, crate::NOTIFY_KEY) {
            self.notifier.clear();
        }
        #[cfg(not(target_os = "redox"))]
        if drain_timer {
            if let Some(ref timer_fd) = self.timer_fd {
                // Non-blocking: an expiry count is consumed, an unexpired timer reports EAGAIN.
                // A timer programmed by an earlier wait may have expired between waits, so the
                // drain does not depend on `timerfd_settime` resetting the count when it disarms.
                let mut buf = [0u8; 8];
                let _ = read(timer_fd, &mut buf);
            }
        }
        #[cfg(target_os = "redox")]
        let _ = drain_timer;
    }

    /// Sends a notification to wake up the current or next `wait()` call.
    pub fn notify(&self) -> io::Result<()> {
        #[cfg(feature = "tracing")]
        let span = tracing::trace_span!(
            "notify",
            epoll_fd = ?self.epoll_fd.as_raw_fd(),
            notifier = ?self.notifier,
        );
        #[cfg(feature = "tracing")]
        let _enter = span.enter();

        self.notifier.notify();
        Ok(())
    }
}

impl AsRawFd for Poller {
    fn as_raw_fd(&self) -> RawFd {
        self.epoll_fd.as_raw_fd()
    }
}

impl AsFd for Poller {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.epoll_fd.as_fd()
    }
}

impl Drop for Poller {
    fn drop(&mut self) {
        #[cfg(feature = "tracing")]
        let span = tracing::trace_span!(
            "drop",
            epoll_fd = ?self.epoll_fd.as_raw_fd(),
            notifier = ?self.notifier,
        );
        #[cfg(feature = "tracing")]
        let _enter = span.enter();

        #[cfg(not(target_os = "redox"))]
        if let Some(timer_fd) = self.timer_fd.take() {
            let _ = self.delete(timer_fd.as_fd());
        }
        let _ = self.delete(self.notifier.as_fd());
    }
}

/// `timespec` value that equals zero.
#[cfg(not(target_os = "redox"))]
const TS_ZERO: Timespec = unsafe { std::mem::transmute([0u8; std::mem::size_of::<Timespec>()]) };

/// Get the EPOLL flags for the interest.
fn epoll_flags(interest: &Event, mode: PollMode) -> epoll::EventFlags {
    let mut flags = match mode {
        PollMode::Oneshot => epoll::EventFlags::ONESHOT,
        PollMode::Level => epoll::EventFlags::empty(),
        PollMode::Edge => epoll::EventFlags::ET,
        PollMode::EdgeOneshot => epoll::EventFlags::ET | epoll::EventFlags::ONESHOT,
    };
    if interest.readable {
        flags |= read_flags();
    }
    if interest.writable {
        flags |= write_flags();
    }
    flags
}

/// Epoll flags for all possible readability events.
fn read_flags() -> epoll::EventFlags {
    use epoll::EventFlags as Epoll;
    Epoll::IN | Epoll::HUP | Epoll::ERR | Epoll::PRI
}

/// Epoll flags for all possible writability events.
fn write_flags() -> epoll::EventFlags {
    use epoll::EventFlags as Epoll;
    Epoll::OUT | Epoll::HUP | Epoll::ERR
}

/// A list of reported I/O events.
pub struct Events {
    list: Vec<epoll::Event>,
}

unsafe impl Send for Events {}

impl Events {
    /// Creates an empty list.
    pub fn with_capacity(cap: usize) -> Events {
        Events {
            list: Vec::with_capacity(cap),
        }
    }

    /// Iterates over I/O events.
    pub fn iter(&self) -> impl Iterator<Item = Event> + '_ {
        self.list.iter().map(|ev| {
            let flags = ev.flags;
            Event {
                key: ev.data.u64() as usize,
                readable: flags.intersects(read_flags()),
                writable: flags.intersects(write_flags()),
                extra: EventExtra { flags },
            }
        })
    }

    /// Clear the list.
    pub fn clear(&mut self) {
        self.list.clear();
    }

    /// Get the capacity of the list.
    pub fn capacity(&self) -> usize {
        self.list.capacity()
    }
}

/// Extra information about this event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventExtra {
    flags: epoll::EventFlags,
}

impl EventExtra {
    /// Create an empty version of the data.
    #[inline]
    pub const fn empty() -> EventExtra {
        EventExtra {
            flags: epoll::EventFlags::empty(),
        }
    }

    /// Add the interrupt flag to this event.
    #[inline]
    pub fn set_hup(&mut self, active: bool) {
        self.flags.set(epoll::EventFlags::HUP, active);
    }

    /// Add the priority flag to this event.
    #[inline]
    pub fn set_pri(&mut self, active: bool) {
        self.flags.set(epoll::EventFlags::PRI, active);
    }

    /// Tell if the interrupt flag is set.
    #[inline]
    pub fn is_hup(&self) -> bool {
        self.flags.contains(epoll::EventFlags::HUP)
    }

    /// Tell if the priority flag is set.
    #[inline]
    pub fn is_pri(&self) -> bool {
        self.flags.contains(epoll::EventFlags::PRI)
    }

    #[inline]
    pub fn is_connect_failed(&self) -> Option<bool> {
        Some(
            self.flags.contains(epoll::EventFlags::ERR)
                && self.flags.contains(epoll::EventFlags::HUP),
        )
    }

    #[inline]
    pub fn is_err(&self) -> Option<bool> {
        Some(self.flags.contains(epoll::EventFlags::ERR))
    }
}

/// The notifier for Linux.
///
/// Certain container runtimes do not expose eventfd to the client, as it relies on the host and
/// can be used to "escape" the container under certain conditions. Gramine is the prime example,
/// see [here](gramine). In this case, fall back to using a pipe.
///
/// [gramine]: https://gramine.readthedocs.io/en/stable/manifest-syntax.html#allowing-eventfd
#[derive(Debug)]
enum Notifier {
    /// The primary notifier, using eventfd.
    #[cfg(not(target_os = "redox"))]
    EventFd(OwnedFd),

    /// The fallback notifier, using a pipe.
    Pipe {
        /// The read end of the pipe.
        read_pipe: OwnedFd,

        /// The write end of the pipe.
        write_pipe: OwnedFd,
    },
}

impl Notifier {
    /// Create a new notifier.
    fn new() -> io::Result<Self> {
        // Skip eventfd for testing if necessary.
        #[cfg(not(target_os = "redox"))]
        {
            if !cfg!(polling_test_epoll_pipe) {
                // Try to create an eventfd.
                match eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK) {
                    Ok(fd) => {
                        #[cfg(feature = "tracing")]
                        tracing::trace!("created eventfd for notifier");
                        return Ok(Notifier::EventFd(fd));
                    }

                    Err(_err) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            "eventfd() failed with error ({}), falling back to pipe",
                            _err
                        );
                    }
                }
            }
        }

        let (read, write) = pipe_with(PipeFlags::CLOEXEC).or_else(|_| {
            let (read, write) = pipe()?;
            fcntl_setfd(&read, fcntl_getfd(&read)? | FdFlags::CLOEXEC)?;
            fcntl_setfd(&write, fcntl_getfd(&write)? | FdFlags::CLOEXEC)?;
            io::Result::Ok((read, write))
        })?;

        fcntl_setfl(&read, fcntl_getfl(&read)? | OFlags::NONBLOCK)?;
        Ok(Notifier::Pipe {
            read_pipe: read,
            write_pipe: write,
        })
    }

    /// The file descriptor to register in the poller.
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            #[cfg(not(target_os = "redox"))]
            Notifier::EventFd(fd) => fd.as_fd(),
            Notifier::Pipe {
                read_pipe: read, ..
            } => read.as_fd(),
        }
    }

    /// Notify the poller.
    fn notify(&self) {
        match self {
            #[cfg(not(target_os = "redox"))]
            Self::EventFd(fd) => {
                let buf: [u8; 8] = 1u64.to_ne_bytes();
                let _ = write(fd, &buf);
            }

            Self::Pipe { write_pipe, .. } => {
                write(write_pipe, &[0; 1]).ok();
            }
        }
    }

    /// Clear the notification.
    fn clear(&self) {
        match self {
            #[cfg(not(target_os = "redox"))]
            Self::EventFd(fd) => {
                let mut buf = [0u8; 8];
                let _ = read(fd, &mut buf);
            }

            Self::Pipe { read_pipe, .. } => while read(read_pipe, &mut [0u8; 1024]).is_ok() {},
        }
    }
}

/// Whether the kernel reported the internal source registered under `key`.
fn reported(events: &Events, key: usize) -> bool {
    events.list.iter().any(|ev| ev.data.u64() as usize == key)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reported_notifier(events: &Events) -> bool {
        reported(events, crate::NOTIFY_KEY)
    }

    #[test]
    fn notification_after_the_kernel_wait_reaches_the_next_wait() {
        let poller = Poller::new().unwrap();
        let mut events = Events::with_capacity(16);
        let zero = Timespec::default();

        // The kernel returns with nothing to report, then a notification races in before the
        // wait settles. It must survive that settle.
        poller.wait_kernel(&mut events, Some(&zero)).unwrap();
        assert!(events.list.is_empty());
        poller.notify().unwrap();
        poller.settle(&events, false);

        events.clear();
        poller
            .wait_deadline(&mut events, Some(Instant::now()))
            .unwrap();
        assert!(
            reported_notifier(&events),
            "the racing notification was lost"
        );

        // Reported, so drained: the wait after it is quiet.
        events.clear();
        poller
            .wait_deadline(&mut events, Some(Instant::now()))
            .unwrap();
        assert!(!reported_notifier(&events));
    }

    #[test]
    #[cfg(not(target_os = "redox"))]
    fn a_coarse_wait_leaves_the_timerfd_alone() {
        let poller = Poller::new().unwrap();
        let mut events = Events::with_capacity(16);

        // A fine wait programs the timer; the coarse wait after it disarms it once, then no
        // coarse wait touches it again.
        poller
            .wait_deadline(
                &mut events,
                Some(Instant::now() + Duration::from_micros(200)),
            )
            .unwrap();
        assert!(poller.timer_armed.load(Ordering::Relaxed));
        for _ in 0..2 {
            events.clear();
            let started = Instant::now();
            let timeout = COARSE_TIMEOUT + Duration::from_millis(1);
            poller
                .wait_deadline(&mut events, Some(started + timeout))
                .unwrap();
            assert!(started.elapsed() >= timeout);
            assert!(!poller.timer_armed.load(Ordering::Relaxed));
            assert!(!reported(&events, crate::TIMER_KEY));
        }
        assert!(!poller.arm_timer(Some(COARSE_TIMEOUT)).unwrap());
        assert!(!poller.arm_timer(Some(COARSE_TIMEOUT_LIMIT)).unwrap());
        assert!(poller
            .arm_timer(Some(COARSE_TIMEOUT_LIMIT + Duration::from_secs(1)))
            .unwrap());
    }

    #[test]
    #[cfg(not(target_os = "redox"))]
    fn a_reported_timer_does_not_drain_a_racing_notification() {
        let poller = Poller::new().unwrap();
        let mut events = Events::with_capacity(16);

        // The deadline passes, the kernel reports only the timer, and a notification lands
        // before the wait settles: draining the timer must leave the notification alone.
        let drain_timer = poller.arm_timer(Some(Duration::from_millis(1))).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        poller.wait_kernel(&mut events, None).unwrap();
        assert!(reported(&events, crate::TIMER_KEY));
        assert!(!reported_notifier(&events));
        poller.notify().unwrap();
        poller.settle(&events, drain_timer);

        events.clear();
        poller
            .wait_deadline(&mut events, Some(Instant::now()))
            .unwrap();
        assert!(
            reported_notifier(&events),
            "the racing notification was lost"
        );
        assert!(
            !reported(&events, crate::TIMER_KEY),
            "the timer was not drained"
        );
    }
}
