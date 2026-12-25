//! A bounded adaptive threadpool that returns a oneshot future.

use std::{collections::VecDeque, thread, time::Duration};

use parking_lot::{Condvar, Mutex};

use crate::{Error, Lazy, OneShot, Result, debug_delay};

// This is lower for CI reasons.
#[cfg(windows)]
const MAX_THREADS: usize = 16;

#[cfg(not(windows))]
const MAX_THREADS: usize = 128;

const KEEP_THREADS: usize = 7;

type Work = Box<dyn FnOnce() + Send + 'static>;

#[derive(Default)]
struct State {
    queue: VecDeque<Work>,
    // Includes threads that have been started but have not yet taken work.
    available: usize,
    total: usize,
    next_id: u64,
    broken: bool,
}

impl State {
    fn retire_if_idle(&mut self) -> bool {
        if self.total <= KEEP_THREADS || !self.queue.is_empty() {
            return false;
        }
        self.total -= 1;
        self.available -= 1;
        true
    }

    // All transitions (including retirement) use the queue mutex. A start
    // failure leaves neither a phantom worker nor an unreported queued job.
    fn reserve(
        &mut self,
        start: impl FnOnce(u64) -> std::io::Result<()>,
    ) -> Result<()> {
        if self.broken {
            return Err(Error::ReportableBug(
                "IO thread unexpectedly panicked".to_string(),
            ));
        }
        if self.available <= self.queue.len() && self.total < MAX_THREADS {
            start(self.next_id)?;
            self.next_id = self.next_id.wrapping_add(1);
            self.total += 1;
            self.available += 1;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Queue {
    cv: Condvar,
    mu: Mutex<State>,
}

static QUEUE: Lazy<Queue, fn() -> Queue> = Lazy::new(Queue::default);

fn perform_work() {
    let mut state = QUEUE.mu.lock();
    loop {
        if let Some(task) = state.queue.pop_front() {
            state.available -= 1;
            drop(state);
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(task));
            state = QUEUE.mu.lock();
            if result.is_err() {
                state.broken = true;
                state.total -= 1;
                drop(state);
                log::error!("IO thread unexpectedly terminated");
                return;
            }
            state.available += 1;
        } else if state.total <= KEEP_THREADS {
            QUEUE.cv.wait(&mut state);
        } else if QUEUE
            .cv
            .wait_for(&mut state, Duration::from_secs(1))
            .timed_out()
            && state.retire_if_idle()
        {
            return;
        }
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static FAIL_SUBMIT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Spawn a function on the threadpool.
pub fn spawn<F, R>(work: F) -> Result<OneShot<R>>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static + Sized,
{
    #[cfg(test)]
    if let Some(hook) = FAIL_SUBMIT.with(|slot| slot.borrow_mut().take()) {
        hook();
        return Err(std::io::Error::other("injected start failure").into());
    }
    let (promise_filler, promise) = OneShot::pair();
    let task = move || {
        let result = (work)();
        promise_filler.fill(result);
    };

    debug_delay();
    // A rejected closure can drop a database handle and reenter the pool.
    // Keep ownership outside the mutex until a worker has been reserved.
    let mut state = QUEUE.mu.lock();
    state.reserve(|id| {
        thread::Builder::new()
            .name(format!("sled-io-{}", id))
            .spawn(perform_work)
            .map(|_| ())
    })?;
    state.queue.push_back(Box::new(task));
    drop(state);
    let _notified = QUEUE.cv.notify_one();
    Ok(promise)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier, mpsc};

    #[test]
    fn surplus_workers_retire_after_becoming_idle() {
        let mut state =
            State { total: KEEP_THREADS + 1, available: 1, ..State::default() };
        state.queue.push_back(Box::new(|| ()));
        assert!(!state.retire_if_idle());
        let _task = state.queue.pop_front();
        assert!(state.retire_if_idle());
        assert_eq!((state.total, state.available), (KEEP_THREADS, 0));
        assert!(!state.retire_if_idle());
    }

    #[test]
    fn nested_submission_can_start_before_the_parent_returns() {
        let (sender, receiver) = mpsc::channel();
        let parent = spawn(move || {
            let child = spawn(move || sender.send(42).unwrap()).unwrap();
            child.wait().unwrap();
        })
        .unwrap();
        assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), 42);
        parent.wait().unwrap();
    }

    #[test]
    fn failed_start_and_limit_do_not_create_phantom_workers() {
        let mut state = State::default();
        assert!(
            state
                .reserve(|_| { Err(std::io::Error::other("start failed")) })
                .is_err()
        );
        assert_eq!(
            (state.total, state.available, state.queue.len()),
            (0, 0, 0)
        );
        for id in 0..MAX_THREADS {
            state
                .reserve(|n| {
                    assert_eq!(n, id as u64);
                    Ok(())
                })
                .unwrap();
            state.queue.push_back(Box::new(|| ()));
        }
        state.reserve(|_| panic!("over limit")).unwrap();
        state.queue.push_back(Box::new(|| ()));
        assert_eq!(state.total, MAX_THREADS);
        assert_eq!(state.queue.len(), MAX_THREADS + 1);
        state.broken = true;
        assert!(state.reserve(|_| unreachable!()).is_err());
        assert_eq!(state.queue.len(), MAX_THREADS + 1);
    }

    // Every task must start although all earlier ones are still blocked. They
    // may be waiting for exactly the work that was submitted last. Submitting
    // in threes also covers requests that arrive while a thread is starting.
    // The total exceeds the permanent workers and stays below MAX_THREADS.
    #[test]
    fn blocked_workers_do_not_starve_new_work() {
        let mut blocked = Vec::new();
        for round in 0..4 {
            let (started, running) = mpsc::channel();
            let together = Arc::new(Barrier::new(3));
            for _ in 0..3 {
                let (release, wait) = mpsc::channel::<()>();
                blocked.push(release);
                let (started, together) = (started.clone(), together.clone());
                thread::spawn(move || {
                    together.wait();
                    let _ = spawn(move || {
                        let _ = started.send(());
                        let _ = wait.recv();
                    })
                    .unwrap();
                });
            }
            for task in 0..3 {
                assert!(
                    running.recv_timeout(Duration::from_secs(5)).is_ok(),
                    "round {} task {} never ran",
                    round,
                    task
                );
            }
        }
    }
}
