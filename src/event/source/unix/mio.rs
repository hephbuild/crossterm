use std::{collections::VecDeque, io, time::Duration};

use mio::{unix::SourceFd, Events, Interest, Poll, Token};
use signal_hook_mio::v1_0::Signals;

#[cfg(feature = "event-stream")]
use crate::event::sys::Waker;
use crate::event::{
    source::EventSource, sys::unix::parse::parse_event, timeout::PollTimeout, Event, InternalEvent,
};
use crate::terminal::sys::file_descriptor::{tty_fd, FileDesc};

// Tokens to identify file descriptor
const TTY_TOKEN: Token = Token(0);
const SIGNAL_TOKEN: Token = Token(1);
#[cfg(feature = "event-stream")]
const WAKE_TOKEN: Token = Token(2);

// I (@zrzka) wasn't able to read more than 1_022 bytes when testing
// reading on macOS/Linux -> we don't need bigger buffer and 1k of bytes
// is enough.
const TTY_BUFFER_SIZE: usize = 1_024;

pub(crate) struct UnixInternalEventSource {
    poll: Poll,
    events: Events,
    parser: Parser,
    tty_buffer: [u8; TTY_BUFFER_SIZE],
    tty_fd: FileDesc<'static>,
    signals: Signals,
    #[cfg(feature = "event-stream")]
    waker: Waker,
}

impl UnixInternalEventSource {
    pub fn new() -> io::Result<Self> {
        UnixInternalEventSource::from_file_descriptor(tty_fd()?)
    }

    pub(crate) fn from_file_descriptor(input_fd: FileDesc<'static>) -> io::Result<Self> {
        let poll = Poll::new()?;
        let registry = poll.registry();

        let tty_raw_fd = input_fd.raw_fd();
        let mut tty_ev = SourceFd(&tty_raw_fd);
        registry.register(&mut tty_ev, TTY_TOKEN, Interest::READABLE)?;

        let mut signals = Signals::new([signal_hook::consts::SIGWINCH])?;
        registry.register(&mut signals, SIGNAL_TOKEN, Interest::READABLE)?;

        #[cfg(feature = "event-stream")]
        let waker = Waker::new(registry, WAKE_TOKEN)?;

        Ok(UnixInternalEventSource {
            poll,
            events: Events::with_capacity(3),
            parser: Parser::default(),
            tty_buffer: [0u8; TTY_BUFFER_SIZE],
            tty_fd: input_fd,
            signals,
            #[cfg(feature = "event-stream")]
            waker,
        })
    }
}

impl EventSource for UnixInternalEventSource {
    fn try_read(&mut self, timeout: Option<Duration>) -> io::Result<Option<InternalEvent>> {
        if let Some(event) = self.parser.next() {
            return Ok(Some(event));
        }

        let timeout = PollTimeout::new(timeout);

        loop {
            if let Err(e) = self.poll.poll(&mut self.events, timeout.leftover()) {
                // Mio will throw an interrupted error in case of cursor position retrieval. We need to retry until it succeeds.
                // Previous versions of Mio (< 0.7) would automatically retry the poll call if it was interrupted (if EINTR was returned).
                // https://docs.rs/mio/0.7.0/mio/struct.Poll.html#notes
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                } else {
                    return Err(e);
                }
            };

            if self.events.is_empty() {
                // No readiness events = timeout
                return Ok(None);
            }

            // Everything ready in this batch is consumed into `self.parser`
            // before anything is returned, and a wake is answered last.
            //
            // Returning mid-batch is what made a wake losable. `poll` can report
            // the tty and the waker together, and this loop used to return the
            // first parsed event — dropping the wake, which is not recoverable:
            // mio's waker is cleared by its own delivery (`EVFILT_USER` with
            // `EV_CLEAR` on kqueue, an edge-triggered `eventfd` on epoll), so
            // nothing re-reports it. The next poll then blocks — with no
            // timeout, when it comes from `EventStream`'s reader thread — while
            // holding the global reader lock, and every later crossterm call on
            // any thread queues behind it forever.
            //
            // Answering the wake first instead is equally wrong, and less
            // obviously so: readiness here is *edge*-triggered, so leaving the
            // tty undrained loses the notification for bytes that are already
            // waiting. They would surface only when the next keystroke arrived.
            // Draining first and reporting after costs nothing — parsed events
            // live in `self.parser`, which this function checks before it polls
            // at all — and keeps both.
            #[cfg(feature = "event-stream")]
            let mut woken = false;

            for token in self.events.iter().map(|x| x.token()) {
                match token {
                    TTY_TOKEN => {
                        // Exactly one read per readiness, never "drain until
                        // `WouldBlock`". The tty is opened blocking — `tty_fd()`
                        // does not set `O_NONBLOCK` — so a drain loop only
                        // terminates if more input happens to arrive, and
                        // otherwise blocks inside `read` forever with the global
                        // reader lock held. `poll` has just said this fd is
                        // readable, so one read cannot block; if it yields only
                        // part of an escape sequence, the outer loop polls again
                        // and honours the caller's timeout.
                        loop {
                            match self.tty_fd.read(&mut self.tty_buffer) {
                                Ok(read_count) => {
                                    if read_count > 0 {
                                        self.parser.advance(
                                            &self.tty_buffer[..read_count],
                                            read_count == TTY_BUFFER_SIZE,
                                        );
                                    }
                                    break;
                                }
                                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                                // Nothing there after all (another reader raced
                                // us to it). The next poll will report it again.
                                Err(_) => break,
                            }
                        }
                    }
                    SIGNAL_TOKEN => {
                        if self.signals.pending().next() == Some(signal_hook::consts::SIGWINCH) {
                            // TODO Should we remove tput?
                            //
                            // This can take a really long time, because terminal::size can
                            // launch new process (tput) and then it parses its output. It's
                            // not a really long time from the absolute time point of view, but
                            // it's a really long time from the mio, async-std/tokio executor, ...
                            // point of view.
                            let new_size = crate::terminal::size()?;
                            // Queued rather than returned, for the same reason
                            // the tty is drained rather than returned: the
                            // signal has been consumed off its pipe by
                            // `pending()`, so returning here would strand it if
                            // a wake shares the batch.
                            self.parser
                                .queue(InternalEvent::Event(Event::Resize(new_size.0, new_size.1)));
                        }
                    }
                    #[cfg(feature = "event-stream")]
                    WAKE_TOKEN => woken = true,
                    _ => unreachable!("Synchronize Evented handle registration & token handling"),
                }
            }

            // The wake outranks the batch's events, which are now safely parsed
            // and will be returned by the next call.
            #[cfg(feature = "event-stream")]
            if woken {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "Poll operation was woken up by `Waker::wake`",
                ));
            }

            if let Some(event) = self.parser.next() {
                return Ok(Some(event));
            }

            // Processing above can take some time, check if timeout expired
            if timeout.elapsed() {
                return Ok(None);
            }
        }
    }

    #[cfg(feature = "event-stream")]
    fn waker(&self) -> Waker {
        self.waker.clone()
    }
}

//
// Following `Parser` structure exists for two reasons:
//
//  * mimic anes Parser interface
//  * move the advancing, parsing, ... stuff out of the `try_read` method
//
#[derive(Debug)]
struct Parser {
    buffer: Vec<u8>,
    internal_events: VecDeque<InternalEvent>,
}

impl Default for Parser {
    fn default() -> Self {
        Parser {
            // This buffer is used for -> 1 <- ANSI escape sequence. Are we
            // aware of any ANSI escape sequence that is bigger? Can we make
            // it smaller?
            //
            // Probably not worth spending more time on this as "there's a plan"
            // to use the anes crate parser.
            buffer: Vec::with_capacity(256),
            // TTY_BUFFER_SIZE is 1_024 bytes. How many ANSI escape sequences can
            // fit? What is an average sequence length? Let's guess here
            // and say that the average ANSI escape sequence length is 8 bytes. Thus
            // the buffer size should be 1024/8=128 to avoid additional allocations
            // when processing large amounts of data.
            //
            // There's no need to make it bigger, because when you look at the `try_read`
            // method implementation, all events are consumed before the next TTY_BUFFER
            // is processed -> events pushed.
            internal_events: VecDeque::with_capacity(128),
        }
    }
}

impl Parser {
    /// Queue an event that did not come from the byte stream, so it is returned
    /// in arrival order alongside parsed ones rather than by a separate path
    /// that a wake in the same batch could strand.
    fn queue(&mut self, event: InternalEvent) {
        self.internal_events.push_back(event);
    }

    fn advance(&mut self, buffer: &[u8], more: bool) {
        for (idx, byte) in buffer.iter().enumerate() {
            let more = idx + 1 < buffer.len() || more;

            self.buffer.push(*byte);

            match parse_event(&self.buffer, more) {
                Ok(Some(ie)) => {
                    self.internal_events.push_back(ie);
                    self.buffer.clear();
                }
                Ok(None) => {
                    // Event can't be parsed, because we don't have enough bytes for
                    // the current sequence. Keep the buffer and process next bytes.
                }
                Err(_) => {
                    // Event can't be parsed (not enough parameters, parameter is not a number, ...).
                    // Clear the buffer and continue with another sequence.
                    self.buffer.clear();
                }
            }
        }
    }
}

impl Iterator for Parser {
    type Item = InternalEvent;

    fn next(&mut self) -> Option<Self::Item> {
        self.internal_events.pop_front()
    }
}

#[cfg(all(test, feature = "event-stream"))]
mod tests {
    use std::io::Write as _;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    use super::{EventSource, UnixInternalEventSource};
    use crate::terminal::sys::file_descriptor::FileDesc;

    /// Wrap an owned fd the way whichever backend is compiled expects.
    fn owned(fd: OwnedFd) -> FileDesc<'static> {
        #[cfg(feature = "libc")]
        {
            use std::os::fd::IntoRawFd as _;
            FileDesc::new(fd.into_raw_fd(), true)
        }
        #[cfg(not(feature = "libc"))]
        {
            FileDesc::Owned(fd)
        }
    }

    /// A wake must be reported even when input is readable in the same batch.
    ///
    /// This is the regression for a hang, not for a missed notification. The
    /// waker is cleared by its own delivery — `EVFILT_USER` with `EV_CLEAR` on
    /// kqueue, an edge-triggered `eventfd` on epoll — so a `try_read` that
    /// returned the parsed input and ignored the wake left nothing to
    /// re-report it. The next poll then blocked, with no timeout when it comes
    /// from `EventStream`'s reader thread, while holding the global reader
    /// lock; every later crossterm call on any thread queued behind it forever.
    ///
    /// Both are made ready *before* the read, so one `poll` sees them together
    /// — the interleaving the bug needs, and one that is otherwise rare enough
    /// to read as a flake.
    #[test]
    fn a_wake_is_not_lost_to_input_in_the_same_batch() {
        let (near, far) = UnixStream::pair().expect("socket pair");
        // Left *blocking*, like the real thing: `tty_fd()` opens /dev/tty
        // without `O_NONBLOCK`. Setting it non-blocking here is what let an
        // earlier attempt at this fix — which drained until `WouldBlock` — pass
        // this test while hanging every real run at its first cursor query.
        near.set_nonblocking(false).expect("set blocking");

        let mut source = UnixInternalEventSource::from_file_descriptor(owned(OwnedFd::from(near)))
            .expect("event source");
        let waker = source.waker();

        let mut far = far;
        far.write_all(b"x").expect("write input");
        far.flush().expect("flush");
        waker.wake().expect("wake");

        let err = source
            .try_read(Some(Duration::from_secs(2)))
            .expect_err("the wake must win the batch, not the input");
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::Interrupted,
            "a wake is reported as Interrupted"
        );

        // The input it deferred is still there: deferring must not drop it.
        let event = source
            .try_read(Some(Duration::from_secs(2)))
            .expect("read after the wake");
        assert!(
            event.is_some(),
            "the input the wake deferred was lost rather than deferred"
        );
    }
}
