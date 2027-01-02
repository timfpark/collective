//! Bounded prompt input. The owner must be able to wake up and discard
//! typeahead even while stdin is idle or a previous command is still running.

use std::io::{self, IsTerminal};
use std::sync::{Arc, Mutex};

use rustix::event::{PollFd, PollFlags, poll};
use rustix::io::{ioctl_fionread, read, retry_on_intr};
use rustix::termios::{QueueSelector, tcflush};
use tokio::sync::mpsc;

use super::{Error, MAX_LINE};

#[derive(Default)]
struct State {
    generation: u64,
    skip: u64,
}

struct Line {
    generation: u64,
    bytes: Vec<u8>,
}

pub(super) struct Lines {
    state: Arc<Mutex<State>>,
    receive: mpsc::Receiver<io::Result<Line>>,
}

impl Lines {
    pub(super) fn start() -> Result<Self, Error> {
        let state = Arc::new(Mutex::new(State::default()));
        let (send, receive) = mpsc::channel(1);
        let shared = state.clone();
        // Tokio waits for blocking stdin reads on shutdown. This thread
        // holds no session state and never blocks owner shutdown.
        std::thread::Builder::new()
            .spawn(move || {
                if let Err(error) = pump(&shared, &send) {
                    let _ = send.blocking_send(Err(error));
                }
            })
            .map_err(|_| Error::Input)?;
        Ok(Self { state, receive })
    }

    pub(super) fn discard(&mut self) -> Result<(), Error> {
        let stdin = io::stdin();
        let mut state = self.state.lock().expect("prompt input lock poisoned");
        state.generation += 1;
        if stdin.is_terminal() {
            // Includes a partially typed line still in the terminal driver.
            tcflush(&stdin, QueueSelector::IFlush).map_err(|_| Error::Input)?;
        } else {
            state.skip = ioctl_fionread(&stdin).map_err(|_| Error::Input)?;
        }
        Ok(())
    }

    pub(super) async fn next(&mut self) -> Result<Vec<u8>, Error> {
        loop {
            let line = self
                .receive
                .recv()
                .await
                .ok_or(Error::Input)?
                .map_err(|_| Error::Input)?;
            let state = self.state.lock().expect("prompt input lock poisoned");
            if line.bytes.is_empty() || line.generation == state.generation {
                return Ok(line.bytes);
            }
        }
    }
}

fn pump(state: &Mutex<State>, send: &mpsc::Sender<io::Result<Line>>) -> io::Result<()> {
    let stdin = io::stdin();
    let mut fds = [PollFd::new(&stdin, PollFlags::IN)];
    let mut buffer = [0; MAX_LINE + 1];
    let mut bytes = Vec::new();
    let mut generation = 0;
    loop {
        // Wait outside the lock, then serialize each read with discard().
        // macOS can report POLLNVAL for /dev/tty and /dev/null even when
        // readable, so those blocking reads must also stay outside the lock.
        retry_on_intr(|| poll(&mut fds, None))?;
        let unpollable = fds[0].revents().contains(PollFlags::NVAL);
        let mut read_chunk = || retry_on_intr(|| read(&stdin, &mut buffer[..]));
        let direct = unpollable.then(&mut read_chunk).transpose()?;
        let mut pending = state.lock().expect("prompt input lock poisoned");
        if pending.generation != generation {
            generation = pending.generation;
            bytes.clear();
            if !unpollable {
                // A terminal flush may have invalidated the readiness event.
                continue;
            }
        }
        let count = match direct {
            Some(count) => count,
            None => read_chunk()?,
        };
        let skip = pending.skip.min(count as u64);
        pending.skip -= skip;
        drop(pending);
        if count == 0 {
            if !bytes.is_empty() {
                let _ = send.blocking_send(Ok(Line { generation, bytes }));
            }
            let _ = send.blocking_send(Ok(Line {
                generation,
                bytes: Vec::new(),
            }));
            return Ok(());
        }
        for part in buffer[skip as usize..count].split_inclusive(|b| *b == b'\n') {
            let keep = part.len().min(MAX_LINE + 1 - bytes.len());
            bytes.extend_from_slice(&part[..keep]);
            if part.ends_with(b"\n") {
                let line = Line {
                    generation,
                    bytes: std::mem::take(&mut bytes),
                };
                if send.blocking_send(Ok(line)).is_err() {
                    return Ok(());
                }
            }
        }
    }
}
