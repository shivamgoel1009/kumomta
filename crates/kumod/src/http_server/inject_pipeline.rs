//! Bounded, work-conserving parallel processing of the recipients of an
//! HTTP injection request.
//!
//! The task serving a request always processes recipients itself, exactly as
//! it would without this module. Additional workers are only started
//! opportunistically: when a worker thread of the target pool is idle and a
//! permit is immediately available from a process-wide pool. When either is
//! unavailable, the request is processed serially, as it is by default.
//!
//! This is configured by `kumo.configure_httpinject_pipeline`.
use arc_swap::ArcSwap;
use async_trait::async_trait;
use kumo_prometheus::declare_metric;
use parking_lot::Mutex;
use serde::Deserialize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

declare_metric! {
/// The number of additional HTTP injection workers currently processing
/// recipients in parallel with the task serving their request. See
/// [kumo.configure_httpinject_pipeline](../../kumo/configure_httpinject_pipeline.md).
///
/// {{since('dev')}}
static EXTRA_WORKERS_IN_FLIGHT: IntGauge("httpinject_extra_workers_in_flight");
}

declare_metric! {
/// Total number of additional HTTP injection workers started to process
/// recipients in parallel with the task serving their request. See
/// [kumo.configure_httpinject_pipeline](../../kumo/configure_httpinject_pipeline.md).
///
/// {{since('dev')}}
static EXTRA_WORKERS_STARTED: IntCounter("httpinject_extra_workers_started_total");
}

declare_metric! {
/// Total number of times that an HTTP injection request wanted to start an
/// additional worker, but did not, and continued serially instead.
///
/// The `reason` label is one of:
///
///   * `no_idle_thread` - none of the `httpinject` threads were idle.
///   * `pool_exhausted` - the process-wide `max_extra_workers` limit set by
///     [kumo.configure_httpinject_pipeline](../../kumo/configure_httpinject_pipeline.md)
///     was reached.
///
/// {{since('dev')}}
static EXTRA_WORKERS_DENIED: IntCounterVec(
        "httpinject_extra_workers_denied_total",
        &["reason"]);
}

fn record_denied(reason: &str) {
    if let Ok(counter) = EXTRA_WORKERS_DENIED.get_metric_with_label_values(&[reason]) {
        counter.inc();
    }
}

declare_metric! {
/// Total number of HTTP injection messages that were saved to spool
/// individually, rather than in a batch, because the process-wide
/// `batch_save_max_pending_bytes` budget set by
/// [kumo.configure_httpinject_pipeline](../../kumo/configure_httpinject_pipeline.md)
/// was exhausted.
///
/// {{since('dev')}}
static BUDGET_EXHAUSTED: IntCounter("httpinject_batch_save_budget_exhausted_total");
}

/// Parameters accepted by `kumo.configure_httpinject_pipeline`.
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HttpInjectPipelineParams {
    /// The maximum number of workers, including the task serving the
    /// request, that may process the recipients of a single request
    /// concurrently. `1` processes recipients serially.
    #[serde(default = "HttpInjectPipelineParams::default_max_parallel_per_request")]
    pub max_parallel_per_request: usize,

    /// The maximum number of additional workers across all requests.
    /// Defaults to the number of `httpinject` threads.
    #[serde(default)]
    pub max_extra_workers: Option<usize>,

    /// The maximum number of messages that a worker saves to spool
    /// together. `1` saves each message individually.
    #[serde(default = "HttpInjectPipelineParams::default_batch_save_max_messages")]
    pub batch_save_max_messages: usize,

    /// The maximum total size, in bytes, of the message data that a
    /// worker saves to spool together.
    #[serde(default = "HttpInjectPipelineParams::default_batch_save_max_bytes")]
    pub batch_save_max_bytes: usize,

    /// The maximum total size, in bytes, of the message data held by all
    /// workers while waiting to be saved together.
    #[serde(default = "HttpInjectPipelineParams::default_batch_save_max_pending_bytes")]
    pub batch_save_max_pending_bytes: usize,
}

impl Default for HttpInjectPipelineParams {
    fn default() -> Self {
        Self {
            max_parallel_per_request: Self::default_max_parallel_per_request(),
            max_extra_workers: None,
            batch_save_max_messages: Self::default_batch_save_max_messages(),
            batch_save_max_bytes: Self::default_batch_save_max_bytes(),
            batch_save_max_pending_bytes: Self::default_batch_save_max_pending_bytes(),
        }
    }
}

impl HttpInjectPipelineParams {
    fn default_max_parallel_per_request() -> usize {
        1
    }

    fn default_batch_save_max_messages() -> usize {
        1
    }

    fn default_batch_save_max_bytes() -> usize {
        1024 * 1024
    }

    fn default_batch_save_max_pending_bytes() -> usize {
        64 * 1024 * 1024
    }

    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.max_parallel_per_request >= 1,
            "max_parallel_per_request must be at least 1"
        );
        anyhow::ensure!(
            self.batch_save_max_messages >= 1,
            "batch_save_max_messages must be at least 1"
        );
        anyhow::ensure!(
            self.batch_save_max_bytes >= 1,
            "batch_save_max_bytes must be at least 1"
        );
        Ok(())
    }
}

/// Unit, in bytes, of the pending budget semaphore's permits
const BUDGET_UNIT: usize = 1024;

/// How the workers of a request save messages to spool in batches.
#[derive(Clone)]
pub struct BatchSave {
    pub max_messages: usize,
    pub max_bytes: usize,
    /// Shared by all requests, bounding the size of the messages that are
    /// waiting to be saved
    budget: Arc<Semaphore>,
}

impl BatchSave {
    /// Reserves room in the process-wide pending budget for a message of
    /// `bytes`, without waiting.
    pub fn try_reserve(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let units = u32::try_from(bytes.div_ceil(BUDGET_UNIT).max(1)).ok()?;
        self.budget.clone().try_acquire_many_owned(units).ok()
    }

    pub fn note_budget_exhausted(&self) {
        BUDGET_EXHAUSTED.inc();
    }
}

/// The active pipeline configuration.
pub struct PipelineState {
    params: HttpInjectPipelineParams,
    /// Bounds the additional workers across all requests. It is sized
    /// on first use so that, when `max_extra_workers` is not set, it
    /// reflects the final size of the thread pool.
    extra_workers: OnceLock<Arc<Semaphore>>,
    budget: Arc<Semaphore>,
}

impl PipelineState {
    fn new(params: HttpInjectPipelineParams) -> Self {
        let budget_units = params
            .batch_save_max_pending_bytes
            .div_ceil(BUDGET_UNIT)
            .min(Semaphore::MAX_PERMITS);
        Self {
            params,
            extra_workers: OnceLock::new(),
            budget: Arc::new(Semaphore::new(budget_units)),
        }
    }

    /// Returns how messages are to be saved in batches, or `None` when
    /// each message is to be saved individually.
    pub fn batch_save(&self) -> Option<BatchSave> {
        if self.params.batch_save_max_messages <= 1 {
            return None;
        }
        Some(BatchSave {
            max_messages: self.params.batch_save_max_messages,
            max_bytes: self.params.batch_save_max_bytes,
            budget: Arc::clone(&self.budget),
        })
    }

    /// Returns the policy for starting additional workers on the runtime
    /// returned by `runtime`, or `None` when requests are configured to be
    /// processed serially. `runtime` is only called in the latter case.
    pub fn admission(
        &self,
        runtime: fn() -> &'static kumo_server_runtime::Runtime,
    ) -> Option<HelperAdmission> {
        if self.params.max_parallel_per_request <= 1 {
            return None;
        }
        let runtime = runtime();
        let pool = self
            .extra_workers
            .get_or_init(|| {
                let n = self
                    .params
                    .max_extra_workers
                    .unwrap_or_else(|| runtime.get_num_threads());
                Arc::new(Semaphore::new(n))
            })
            .clone();
        let idle = runtime.clone();
        Some(HelperAdmission {
            max_helpers: self.params.max_parallel_per_request - 1,
            pool,
            idle_threads: Arc::new(move || idle.num_parked_threads()),
            runtime: runtime.handle().clone(),
        })
    }
}

static STATE: LazyLock<ArcSwap<PipelineState>> =
    LazyLock::new(|| ArcSwap::from_pointee(PipelineState::new(Default::default())));

/// Replace the pipeline configuration. Fields that are omitted from
/// `params` revert to their defaults.
pub fn configure(params: HttpInjectPipelineParams) -> anyhow::Result<()> {
    params.validate()?;
    STATE.store(Arc::new(PipelineState::new(params)));
    Ok(())
}

pub fn current() -> Arc<PipelineState> {
    STATE.load_full()
}

/// Processes the items of a request on behalf of [`run`].
///
/// Each worker owns its own state, such as a Lua context, so that workers
/// can process different items of the same request concurrently.
#[async_trait]
pub trait PipelineJob: Send + Sync + 'static {
    type Worker: Send;
    type Output: Send + 'static;

    /// Creates the state for a new worker.
    async fn new_worker(&self) -> anyhow::Result<Self::Worker>;

    /// Processes the item at `index`, recording its outcome in `results`.
    async fn process(
        &self,
        worker: &mut Self::Worker,
        index: usize,
        results: &Results<Self::Output>,
    );

    /// Called once a worker has no more items to process, to record any
    /// outstanding outcomes and release the worker state.
    async fn finish(&self, worker: Self::Worker, results: &Results<Self::Output>);
}

/// The outcome of each item, indexed by its position in the input.
pub struct Results<T>(Mutex<Vec<Option<T>>>);

impl<T> Results<T> {
    fn new(count: usize) -> Self {
        Self(Mutex::new((0..count).map(|_| None).collect()))
    }

    pub fn set(&self, index: usize, value: T) {
        self.0.lock()[index] = Some(value);
    }

    fn take(&self) -> Vec<Option<T>> {
        std::mem::take(&mut *self.0.lock())
    }
}

struct Shared<J: PipelineJob> {
    job: Arc<J>,
    count: usize,
    next: AtomicUsize,
    cancelled: AtomicBool,
    results: Results<J::Output>,
}

impl<J: PipelineJob> Shared<J> {
    /// Claims the next unprocessed item, if any.
    fn claim(&self) -> Option<usize> {
        if self.cancelled.load(Ordering::Relaxed) {
            return None;
        }
        let index = self.next.fetch_add(1, Ordering::Relaxed);
        (index < self.count).then_some(index)
    }

    /// The number of items that have not yet been claimed.
    fn unclaimed(&self) -> usize {
        self.count.saturating_sub(self.next.load(Ordering::Relaxed))
    }
}

/// Stops the remaining workers from claiming further items when the
/// task serving the request goes away.
struct CancelOnDrop<J: PipelineJob>(Arc<Shared<J>>);

impl<J: PipelineJob> Drop for CancelOnDrop<J> {
    fn drop(&mut self) {
        self.0.cancelled.store(true, Ordering::Relaxed);
    }
}

/// Decides when a request may start additional workers.
pub struct HelperAdmission {
    /// The number of additional workers this request may start.
    max_helpers: usize,
    /// Shared by all requests, bounding the total additional workers.
    pool: Arc<Semaphore>,
    /// Returns the number of idle threads in `runtime`.
    idle_threads: Arc<dyn Fn() -> usize + Send + Sync>,
    runtime: Handle,
}

/// Holds a permit from the additional-worker pool for the lifetime of a
/// worker, and keeps the in-flight gauge in step with it.
struct ExtraWorkerSlot {
    _permit: OwnedSemaphorePermit,
}

impl ExtraWorkerSlot {
    fn new(permit: OwnedSemaphorePermit) -> Self {
        EXTRA_WORKERS_IN_FLIGHT.inc();
        EXTRA_WORKERS_STARTED.inc();
        Self { _permit: permit }
    }
}

impl Drop for ExtraWorkerSlot {
    fn drop(&mut self) {
        EXTRA_WORKERS_IN_FLIGHT.dec();
    }
}

impl HelperAdmission {
    /// Starts as many additional workers as are permitted right now,
    /// without waiting for anything to become available.
    fn start_helpers<J: PipelineJob>(
        &self,
        shared: &Arc<Shared<J>>,
        helpers: &mut Vec<JoinHandle<()>>,
    ) {
        let room = self.max_helpers.saturating_sub(helpers.len());
        let unclaimed = shared.unclaimed();
        if room == 0 || unclaimed == 0 {
            return;
        }

        // An idle thread can run a new worker without delaying any other
        // task; without one, a new worker would only compete with work
        // that is already runnable.
        let idle = (self.idle_threads)();
        if idle == 0 {
            record_denied("no_idle_thread");
            return;
        }

        for _ in 0..room.min(unclaimed).min(idle) {
            let Ok(permit) = self.pool.clone().try_acquire_owned() else {
                record_denied("pool_exhausted");
                return;
            };
            let slot = ExtraWorkerSlot::new(permit);
            let shared = Arc::clone(shared);
            match tokio::task::Builder::new()
                .name("httpinject pipeline worker")
                .spawn_on(
                    async move {
                        let _slot = slot;
                        helper_loop(shared).await;
                    },
                    &self.runtime,
                ) {
                Ok(handle) => helpers.push(handle),
                Err(err) => {
                    tracing::error!("failed to spawn httpinject pipeline worker: {err:#}");
                    return;
                }
            }
        }
    }
}

async fn helper_loop<J: PipelineJob>(shared: Arc<Shared<J>>) {
    if shared.unclaimed() == 0 {
        return;
    }
    // A worker that can't be created leaves its items to the task serving
    // the request, which always keeps working until every item is claimed.
    let mut worker = match shared.job.new_worker().await {
        Ok(worker) => worker,
        Err(err) => {
            tracing::debug!("httpinject pipeline worker could not start: {err:#}");
            return;
        }
    };
    while let Some(index) = shared.claim() {
        shared
            .job
            .process(&mut worker, index, &shared.results)
            .await;
    }
    shared.job.finish(worker, &shared.results).await;
}

/// Processes items `0..count` of `job`, returning their outcomes in input
/// order. An item has no outcome only if the worker that claimed it
/// panicked.
///
/// The calling task processes items itself until none remain. When
/// `admission` permits, additional workers process items concurrently.
/// This function returns once every worker has finished.
pub async fn run<J: PipelineJob>(
    job: Arc<J>,
    count: usize,
    admission: Option<HelperAdmission>,
) -> anyhow::Result<Vec<Option<J::Output>>> {
    let shared = Arc::new(Shared {
        job,
        count,
        next: AtomicUsize::new(0),
        cancelled: AtomicBool::new(false),
        results: Results::new(count),
    });
    let _cancel = CancelOnDrop(Arc::clone(&shared));

    let mut worker = shared.job.new_worker().await?;
    let mut helpers = vec![];
    while let Some(index) = shared.claim() {
        if let Some(admission) = &admission {
            admission.start_helpers(&shared, &mut helpers);
        }
        shared
            .job
            .process(&mut worker, index, &shared.results)
            .await;
    }
    shared.job.finish(worker, &shared.results).await;

    for helper in helpers {
        if let Err(err) = helper.await {
            tracing::error!("httpinject pipeline worker failed: {err:#}");
        }
    }

    Ok(shared.results.take())
}

#[cfg(test)]
mod test {
    use super::*;
    use std::time::Duration;

    /// Records which items were processed, and fails the requested items.
    /// When `panic_in_helpers` is set, every worker other than the
    /// request's own task panics on its first item.
    struct TestJob {
        workers_created: AtomicUsize,
        workers_finished: AtomicUsize,
        concurrent: AtomicUsize,
        max_concurrent: AtomicUsize,
        panics: AtomicUsize,
        fail: Vec<usize>,
        panic_in_helpers: bool,
        delay: Duration,
    }

    impl TestJob {
        fn new() -> Self {
            Self {
                workers_created: AtomicUsize::new(0),
                workers_finished: AtomicUsize::new(0),
                concurrent: AtomicUsize::new(0),
                max_concurrent: AtomicUsize::new(0),
                panics: AtomicUsize::new(0),
                fail: vec![],
                panic_in_helpers: false,
                delay: Duration::from_millis(5),
            }
        }
    }

    #[async_trait]
    impl PipelineJob for TestJob {
        type Worker = usize;
        type Output = Result<usize, String>;

        async fn new_worker(&self) -> anyhow::Result<usize> {
            Ok(self.workers_created.fetch_add(1, Ordering::SeqCst))
        }

        async fn process(&self, worker: &mut usize, index: usize, results: &Results<Self::Output>) {
            let now = self.concurrent.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_concurrent.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            self.concurrent.fetch_sub(1, Ordering::SeqCst);
            if self.panic_in_helpers && *worker != 0 {
                self.panics.fetch_add(1, Ordering::SeqCst);
                panic!("test panic for item {index}");
            }
            let outcome = if self.fail.contains(&index) {
                Err(format!("item {index} failed"))
            } else {
                Ok(index)
            };
            results.set(index, outcome);
        }

        async fn finish(&self, _worker: usize, _results: &Results<Self::Output>) {
            self.workers_finished.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn admission(max_helpers: usize, pool: usize, idle: usize) -> HelperAdmission {
        HelperAdmission {
            max_helpers,
            pool: Arc::new(Semaphore::new(pool)),
            idle_threads: Arc::new(move || idle),
            runtime: Handle::current(),
        }
    }

    fn expected(count: usize, fail: &[usize]) -> Vec<Option<Result<usize, String>>> {
        (0..count)
            .map(|i| {
                Some(if fail.contains(&i) {
                    Err(format!("item {i} failed"))
                } else {
                    Ok(i)
                })
            })
            .collect()
    }

    #[tokio::test]
    async fn serial_without_admission() {
        let job = Arc::new(TestJob {
            fail: vec![2, 5],
            ..TestJob::new()
        });
        let results = run(job.clone(), 8, None).await.unwrap();
        assert_eq!(results, expected(8, &[2, 5]));
        assert_eq!(job.workers_created.load(Ordering::SeqCst), 1);
        assert_eq!(job.workers_finished.load(Ordering::SeqCst), 1);
        assert_eq!(job.max_concurrent.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn parallel_preserves_input_order() {
        let job = Arc::new(TestJob {
            fail: vec![0, 7, 19],
            ..TestJob::new()
        });
        let results = run(job.clone(), 20, Some(admission(3, 8, 4)))
            .await
            .unwrap();
        assert_eq!(results, expected(20, &[0, 7, 19]));
        let created = job.workers_created.load(Ordering::SeqCst);
        assert!(created > 1 && created <= 4, "created {created} workers");
        assert_eq!(job.workers_finished.load(Ordering::SeqCst), created);
        assert!(job.max_concurrent.load(Ordering::SeqCst) <= 4);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn serial_when_no_thread_is_idle() {
        let job = Arc::new(TestJob::new());
        let results = run(job.clone(), 10, Some(admission(3, 8, 0)))
            .await
            .unwrap();
        assert_eq!(results, expected(10, &[]));
        assert_eq!(job.workers_created.load(Ordering::SeqCst), 1);
        assert_eq!(job.max_concurrent.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn serial_when_pool_is_exhausted() {
        let job = Arc::new(TestJob::new());
        let results = run(job.clone(), 10, Some(admission(3, 0, 4)))
            .await
            .unwrap();
        assert_eq!(results, expected(10, &[]));
        assert_eq!(job.workers_created.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pool_bounds_total_workers() {
        let job = Arc::new(TestJob::new());
        let results = run(job.clone(), 30, Some(admission(7, 2, 4)))
            .await
            .unwrap();
        assert_eq!(results, expected(30, &[]));
        assert!(job.workers_created.load(Ordering::SeqCst) <= 3);
        assert!(job.max_concurrent.load(Ordering::SeqCst) <= 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn panicking_worker_leaves_its_item_without_outcome() {
        let job = Arc::new(TestJob {
            panic_in_helpers: true,
            ..TestJob::new()
        });
        let results = run(job.clone(), 6, Some(admission(2, 8, 4))).await.unwrap();
        assert_eq!(results.len(), 6);
        let missing = results.iter().filter(|r| r.is_none()).count();
        assert_eq!(missing, job.panics.load(Ordering::SeqCst));
        for (i, result) in results.iter().enumerate() {
            if let Some(result) = result {
                assert_eq!(result, &Ok(i));
            }
        }
    }

    #[test]
    fn rejects_zero_parallelism() {
        let params = HttpInjectPipelineParams {
            max_parallel_per_request: 0,
            ..Default::default()
        };
        assert!(params.validate().is_err());
        assert!(HttpInjectPipelineParams::default().validate().is_ok());
    }

    #[test]
    fn batch_save_is_off_by_default() {
        assert!(PipelineState::new(Default::default())
            .batch_save()
            .is_none());
        let params = HttpInjectPipelineParams {
            batch_save_max_messages: 0,
            ..Default::default()
        };
        assert!(params.validate().is_err());
    }

    #[test]
    fn batch_save_budget_is_bounded() {
        let state = PipelineState::new(HttpInjectPipelineParams {
            batch_save_max_messages: 8,
            batch_save_max_pending_bytes: 10 * 1024,
            ..Default::default()
        });
        let batch = state.batch_save().unwrap();
        let first = batch.try_reserve(6 * 1024).unwrap();
        // Only 4KiB remain
        assert!(batch.try_reserve(5 * 1024).is_none());
        let second = batch.try_reserve(4 * 1024).unwrap();
        assert!(batch.try_reserve(1).is_none());
        drop(first);
        drop(second);
        assert!(batch.try_reserve(10 * 1024).is_some());
        // A message larger than the whole budget can never be reserved
        assert!(batch.try_reserve(11 * 1024).is_none());
    }
}
