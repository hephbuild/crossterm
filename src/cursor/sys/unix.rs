use std::{
    io::{self, Error, ErrorKind, Write},
    time::{Duration, Instant},
};

use crate::{
    event::{filter::CursorPositionFilter, poll_internal, read_internal, InternalEvent},
    terminal::{disable_raw_mode, enable_raw_mode, sys::is_raw_mode_enabled},
};

/// How long to wait for the terminal to answer the `ESC[6n` query.
const POSITION_TIMEOUT: Duration = Duration::from_millis(2000);

/// Returns the cursor position (column, row).
///
/// The top left cell is represented as `(0, 0)`.
///
/// On unix systems, this function will block and possibly time out while
/// [`crossterm::event::read`](crate::event::read) or [`crossterm::event::poll`](crate::event::poll) are being called.
pub fn position() -> io::Result<(u16, u16)> {
    position_to(io::stdout())
}

/// Like [`position`], but writes the `ESC[6n` device-status-report query to `w`
/// instead of stdout. Pass `io::stderr()` when stdout is reserved (piped, or a
/// TUI that renders on stderr) so the escape can't corrupt stdout. The reply is
/// still read through crossterm's shared input reader, so it is demultiplexed
/// from key events as usual.
pub fn position_to(mut w: impl Write) -> io::Result<(u16, u16)> {
    if is_raw_mode_enabled() {
        read_position_raw(&mut w)
    } else {
        read_position(&mut w)
    }
}

fn read_position(w: &mut dyn Write) -> io::Result<(u16, u16)> {
    enable_raw_mode()?;
    let pos = read_position_raw(w);
    disable_raw_mode()?;
    pos
}

fn read_position_raw(w: &mut dyn Write) -> io::Result<(u16, u16)> {
    // Use `ESC [ 6 n` to retrieve the cursor position.
    w.write_all(b"\x1B[6n")?;
    w.flush()?;

    await_position(POSITION_TIMEOUT, poll_internal, || {
        read_internal(&CursorPositionFilter)
    })
}

/// Wait for the reply to a query already sent, until `timeout` has elapsed.
///
/// `poll` returning `Ok(false)` is not a timeout. The reader's waker is shared
/// by every `EventStream` and by this function, and `EventStream::drop` wakes it
/// whether or not the stream's thread is polling. A wake nobody consumed stays
/// pending, and the next poll — this one — returns `Ok(false)` at once.
/// Treating that as a timeout returned an error while the reply was still in
/// flight. The next query then read that stale reply instead of its own (a
/// wrong position), and the last query's reply was never read: it reached the
/// shell after the program exited, printed as `^[[35;1R`. So poll again, for
/// what is left of `timeout`, without sending the query again.
fn await_position<P, R>(timeout: Duration, mut poll: P, mut read: R) -> io::Result<(u16, u16)>
where
    P: FnMut(Option<Duration>, &CursorPositionFilter) -> io::Result<bool>,
    R: FnMut() -> io::Result<InternalEvent>,
{
    let deadline = Instant::now() + timeout;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Error::new(
                ErrorKind::Other,
                "The cursor position could not be read within a normal duration",
            ));
        }
        if let Ok(true) = poll(Some(left), &CursorPositionFilter) {
            if let Ok(InternalEvent::CursorPosition(x, y)) = read() {
                return Ok((x, y));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wake_does_not_end_the_wait() {
        // The first poll is a stale wake; the reply arrives on the second.
        let mut polls = 0;
        let pos = await_position(
            Duration::from_secs(5),
            |_, _| {
                polls += 1;
                Ok(polls > 1)
            },
            || Ok(InternalEvent::CursorPosition(3, 34)),
        )
        .expect("the reply after the wake");
        assert_eq!(pos, (3, 34));
        assert_eq!(polls, 2);
    }

    #[test]
    fn the_deadline_still_ends_the_wait() {
        let started = Instant::now();
        let err = await_position(
            Duration::from_millis(50),
            |_, _| Ok(false),
            || unreachable!("nothing was ready to read"),
        )
        .expect_err("no reply ever arrives");
        assert_eq!(err.kind(), ErrorKind::Other);
        assert!(started.elapsed() >= Duration::from_millis(50));
    }
}
