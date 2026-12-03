use std::collections::{HashMap, HashSet, VecDeque};
use std::io;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Notify;

/// How the kernel expects an incoming frame to be completed.
#[derive(Debug, Clone, Copy)]
pub enum RequestReply {
    /// An ordinary request expects one terminal reply.
    Required,
    /// `FORGET` and `BATCH_FORGET` have no reply.
    None,
    /// The target's terminal reply also completes this interrupt.
    Interrupt(u64),
}

/// One userspace reply observed by the scripted kernel.
#[derive(Debug)]
pub struct KernelReply {
    /// The request identifier echoed on the wire.
    pub unique: u64,
    /// An errno when the request failed.
    pub errno: Option<i32>,
    /// The response payload.
    pub body: Bytes,
    /// Whether the kernel accepted the reply, or had already removed the request.
    pub accepted: bool,
}

struct Interrupt {
    target: u64,
    frame: Bytes,
    retry: bool,
}

#[derive(Default)]
struct State {
    incoming: VecDeque<(u64, Bytes)>,
    replies: VecDeque<KernelReply>,
    pending: HashSet<u64>,
    finished: HashSet<u64>,
    abandon_on_dispatch: HashSet<u64>,
    stale: HashSet<u64>,
    interrupts: HashMap<u64, Interrupt>,
    finished_interrupts: HashSet<u64>,
    duplicates: Vec<u64>,
}

impl State {
    fn finish(&mut self, unique: u64) {
        self.finished.insert(unique);
        self.interrupts.retain(|key, interrupt| {
            if interrupt.target == unique {
                self.finished_interrupts.insert(*key);
                false
            } else {
                true
            }
        });
    }
}

/// Deterministic FUSE kernel request and reply accounting, independent of the wire codec.
#[derive(Default)]
pub struct ScriptedKernel {
    state: Mutex<State>,
    incoming: Notify,
    replied: Notify,
}

impl ScriptedKernel {
    /// Queues one incoming frame under the kernel's reply rules.
    ///
    /// # Panics
    /// Panics if the script reuses a live request or interrupt identifier.
    pub fn submit(&self, unique: u64, frame: Bytes, reply: RequestReply) {
        let mut state = self.state.lock();
        state.incoming.push_back((unique, frame.clone()));
        match reply {
            RequestReply::None => {}
            RequestReply::Required => {
                assert!(
                    !state.finished.contains(&unique) && state.pending.insert(unique),
                    "request {unique} was already submitted"
                );
                let retries: Vec<_> = state
                    .interrupts
                    .iter_mut()
                    .filter_map(|(&key, interrupt)| {
                        if interrupt.target == unique && interrupt.retry {
                            interrupt.retry = false;
                            Some((key, interrupt.frame.clone()))
                        } else {
                            None
                        }
                    })
                    .collect();
                state.incoming.extend(retries);
            }
            RequestReply::Interrupt(target) => {
                assert!(
                    state
                        .interrupts
                        .insert(
                            unique,
                            Interrupt {
                                target,
                                frame,
                                retry: false
                            }
                        )
                        .is_none()
                );
            }
        }
        self.incoming.notify_one();
    }

    /// Waits for an incoming request without polling or sleeping.
    ///
    /// # Errors
    /// Returns an error if the read buffer cannot hold the entire frame.
    pub async fn receive(&self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            let ready = self.incoming.notified();
            let frame = {
                let mut state = self.state.lock();
                let frame = state.incoming.pop_front();
                if let Some((unique, _)) = frame.as_ref()
                    && state.abandon_on_dispatch.remove(unique)
                {
                    state.pending.remove(unique);
                    state.stale.insert(*unique);
                    state.finish(*unique);
                }
                frame
            };
            if let Some((_, frame)) = frame {
                let target = buffer
                    .get_mut(..frame.len())
                    .ok_or(io::ErrorKind::InvalidInput)?;
                target.copy_from_slice(&frame);
                return Ok(frame.len());
            }
            ready.await;
        }
    }

    /// Scripts the caller abandoning a queued request just after the server reads it.
    /// The server's reply then gets `ENOENT`.
    ///
    /// # Panics
    /// Panics if the request is not queued or is already set to be abandoned.
    pub fn abandon_on_dispatch(&self, unique: u64) {
        let mut state = self.state.lock();
        assert!(
            state.pending.contains(&unique)
                && state.incoming.iter().any(|(key, _)| *key == unique)
                && state.abandon_on_dispatch.insert(unique),
            "request {unique} is not queued or is already set to be abandoned"
        );
    }

    /// Records one reply, returning false when a kernel write would fail with ENOENT.
    ///
    /// # Panics
    /// Panics if userspace answers an interrupt with anything but `EAGAIN`.
    pub fn reply(&self, unique: u64, errno: Option<i32>, body: &[u8]) -> bool {
        let mut state = self.state.lock();
        let accepted = if state.pending.remove(&unique) {
            state.finish(unique);
            true
        } else if let Some(mut interrupt) = state.interrupts.remove(&unique) {
            assert!(errno.is_some_and(
                |code| io::Error::from_raw_os_error(code).kind() == io::ErrorKind::WouldBlock
            ));
            if state.finished.contains(&interrupt.target) {
                false
            } else {
                if state.pending.contains(&interrupt.target) {
                    state.incoming.push_back((unique, interrupt.frame.clone()));
                    self.incoming.notify_one();
                } else {
                    interrupt.retry = true;
                }
                state.interrupts.insert(unique, interrupt);
                true
            }
        } else if state.stale.remove(&unique) || state.finished_interrupts.remove(&unique) {
            false
        } else {
            state.duplicates.push(unique);
            false
        };
        state.replies.push_back(KernelReply {
            unique,
            errno,
            body: Bytes::copy_from_slice(body),
            accepted,
        });
        self.replied.notify_one();
        accepted
    }

    /// Returns the next unobserved reply, if any.
    pub fn try_response(&self) -> Option<KernelReply> {
        self.state.lock().replies.pop_front()
    }

    /// Waits for the next reply recorded by the kernel.
    pub async fn response(&self) -> KernelReply {
        loop {
            let ready = self.replied.notified();
            if let Some(reply) = self.try_response() {
                return reply;
            }
            ready.await;
        }
    }

    /// Fails if userspace missed or repeated any terminal reply.
    ///
    /// # Panics
    /// Panics if any request, abandoned reply, or interrupt remains or a reply was duplicated.
    pub fn assert_drained(&self) {
        let state = self.state.lock();
        assert!(
            state.pending.is_empty(),
            "requests without replies: {:?}",
            state.pending
        );
        assert!(
            state.stale.is_empty(),
            "missing stale reply: {:?}",
            state.stale
        );
        assert!(state.interrupts.is_empty(), "unresolved interrupts");
        assert!(
            state.duplicates.is_empty(),
            "unexpected duplicates: {:?}",
            state.duplicates
        );
    }
}
