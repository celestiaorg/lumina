//! CPU-bound work spread over a process-wide worker pool on targets with threads, sequential
//! elsewhere (wasm32, riscv32).

/// Calls `f` on every item and returns the error of the first failing item in order.
///
/// The calling thread and a process-wide pool of worker threads, started on first use, claim
/// items one at a time, so no thread is spawned per call.
#[cfg(not(any(target_arch = "wasm32", target_arch = "riscv32")))]
pub(crate) fn try_for_each<T, E, F>(items: Vec<T>, f: F) -> Result<(), E>
where
    T: Send + Sync + 'static,
    E: Send + 'static,
    F: Fn(&T) -> Result<(), E> + Send + Sync + 'static,
{
    use std::sync::atomic::{AtomicUsize, Ordering};

    let len = items.len();
    let shared = std::sync::Arc::new((items, AtomicUsize::new(0), f));
    let (tx, rx) = std::sync::mpsc::channel();
    let claim = |(items, next, _): &(Vec<T>, AtomicUsize, F)| {
        let idx = next.fetch_add(1, Ordering::Relaxed);
        (idx < items.len()).then_some(idx)
    };

    let workers = std::thread::available_parallelism().map_or(1, |n| n.get());
    for _ in 1..workers.min(len) {
        let (shared, tx) = (shared.clone(), tx.clone());
        pool_submit(Box::new(move || {
            while let Some(idx) = claim(&shared) {
                // The caller keeps the receiver until every claimed item reported.
                let _ = tx.send((idx, (shared.2)(&shared.0[idx])));
            }
        }));
    }

    // Only workers hold senders now, so a panicking job ends the channel instead of hanging.
    drop(tx);

    let mut first_err: Option<(usize, E)> = None;
    let mut record = |idx: usize, result: Result<(), E>| {
        if let Err(e) = result
            && first_err.as_ref().is_none_or(|(first, _)| idx < *first)
        {
            first_err = Some((idx, e));
        }
    };
    let mut done = 0;
    while let Some(idx) = claim(&shared) {
        record(idx, (shared.2)(&shared.0[idx]));
        done += 1;
    }
    for _ in done..len {
        let (idx, result) = rx.recv().expect("worker job panicked");
        record(idx, result);
    }
    first_err.map_or(Ok(()), |(_, e)| Err(e))
}

#[cfg(not(any(target_arch = "wasm32", target_arch = "riscv32")))]
type Job = Box<dyn FnOnce() + Send>;

#[cfg(not(any(target_arch = "wasm32", target_arch = "riscv32")))]
fn pool_submit(job: Job) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // One queue per worker, filled round-robin, so idle workers wake in parallel.
    static POOL: std::sync::OnceLock<Vec<std::sync::mpsc::Sender<Job>>> =
        std::sync::OnceLock::new();
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    let workers = POOL.get_or_init(|| {
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
        (0..threads)
            .map(|_| {
                let (tx, rx) = std::sync::mpsc::channel::<Job>();
                std::thread::spawn(move || {
                    for job in rx {
                        // A panicking job drops its result sender; the caller's recv reports it.
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                    }
                });
                tx
            })
            .collect()
    });
    let worker = NEXT.fetch_add(1, Ordering::Relaxed) % workers.len();
    workers[worker].send(job).expect("pool workers never exit");
}

#[cfg(any(target_arch = "wasm32", target_arch = "riscv32"))]
pub(crate) fn try_for_each<T, E, F>(items: Vec<T>, f: F) -> Result<(), E>
where
    F: Fn(&T) -> Result<(), E>,
{
    items.iter().try_for_each(f)
}
