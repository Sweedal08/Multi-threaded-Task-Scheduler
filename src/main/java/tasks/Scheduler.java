package tasks;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.Executors;

/**
 * Multi-threaded job scheduler.
 *
 * <p><b>Model:</b> the restaurant kitchen. {@link #submit(Job)} is the counter
 * where orders arrive; the {@link PriorityBlockingQueue} is the sorted waiting
 * line (urgent jumps ahead); worker threads are the cooks pulling the next job
 * and running it in parallel. Failures are retried with exponential backoff via
 * the {@code retryExecutor}; jobs that exhaust their attempts are parked in the
 * {@link DeadLetterQueue} instead of being dropped.
 *
 * <p>Thread-safety: the ready queue is a {@link PriorityBlockingQueue}
 * (lock + condition, FIFO ties broken by submission sequence). Stats counters
 * are atomics. Listener notification is {@link CopyOnWriteArrayList}.
 */
public final class Scheduler implements AutoCloseable {

    /** Thrown marker used to fail jobs still queued when the scheduler shuts down. */
    public static final class SchedulerShutdownException extends RuntimeException {
        public SchedulerShutdownException() {
            super("Scheduler shut down before the job could run");
        }
    }

    private static final class Task {
        static final Comparator<Task> BY_PRIORITY = Comparator
                .comparingInt((Task t) -> t.job.priority().rank())
                .reversed()
                .thenComparingLong(t -> t.sequence);

        final long taskId;
        final long sequence;
        final int maxAttempts;
        final Job job;
        final JobFuture future;
        int attempts;

        Task(long taskId, long sequence, int maxAttempts, Job job) {
            this.taskId = taskId;
            this.sequence = sequence;
            this.maxAttempts = maxAttempts;
            this.job = job;
            this.future = new JobFuture(taskId);
        }
    }

    private final int workerCount;
    private final RetryPolicy retryPolicy;
    private final DeadLetterQueue deadLetters = new DeadLetterQueue();

    private final PriorityBlockingQueue<Task> ready = new PriorityBlockingQueue<>(11, Task.BY_PRIORITY);
    private final ScheduledExecutorService retryExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "retry-scheduler");
        t.setDaemon(true);
        return t;
    });
    private final List<Thread> workers = new ArrayList<>();
    private final CopyOnWriteArrayList<Consumer<Stats>> listeners = new CopyOnWriteArrayList<>();

    private final AtomicLong taskIds = new AtomicLong();
    private final AtomicLong sequences = new AtomicLong();
    private final AtomicLong submitted = new AtomicLong();
    private final AtomicLong completed = new AtomicLong();
    private final AtomicLong succeeded = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong retried = new AtomicLong();
    private final AtomicLong attempts = new AtomicLong();
    private final AtomicInteger running = new AtomicInteger();
    private final long startedNanos = System.nanoTime();

    private volatile boolean shutdown = false;

    public Scheduler(int workerCount) {
        this(workerCount, RetryPolicy.DEFAULT);
    }

    public Scheduler(int workerCount, RetryPolicy retryPolicy) {
        if (workerCount <= 0) throw new IllegalArgumentException("workerCount must be >= 1");
        this.workerCount = workerCount;
        this.retryPolicy = retryPolicy;
        for (int i = 0; i < workerCount; i++) {
            Thread t = new Thread(this::workerLoop, "worker-" + i);
            t.setDaemon(true);
            workers.add(t);
            t.start();
        }
    }

    public int workerCount() {
        return workerCount;
    }

    public RetryPolicy retryPolicy() {
        return retryPolicy;
    }

    public DeadLetterQueue deadLetters() {
        return deadLetters;
    }

    // ---------- submission ----------

    /** Submits a job using the scheduler's default retry policy. */
    public JobFuture submit(Job job) {
        return submit(job, retryPolicy.maxAttempts());
    }

    /** Submits a job with a per-job attempt cap. */
    public JobFuture submit(Job job, int maxAttempts) {
        if (job == null) throw new NullPointerException("job");
        if (shutdown) throw new IllegalStateException("Scheduler is shut down");
        Task task = new Task(taskIds.incrementAndGet(), sequences.incrementAndGet(), maxAttempts, job);
        submitted.incrementAndGet();
        ready.put(task);
        emit();
        return task.future;
    }

    /** Replays every dead-lettered job as a fresh submission. Returns count replayed. */
    public int replayDlq() {
        if (shutdown) return 0;
        int n = 0;
        for (DeadLetterQueue.Entry e : deadLetters.drain()) {
            submit(e.job);
            n++;
        }
        emit();
        return n;
    }

    // ---------- worker loop ----------

    private void workerLoop() {
        while (true) {
            Task task = null;
            try {
                task = ready.poll(1000, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (task != null) {
                run(task);
            } else if (shutdown) {
                // drained; nothing more to do
                return;
            }
        }
    }

    private void run(Task task) {
        task.attempts++;
        attempts.incrementAndGet();
        running.incrementAndGet();
        long startedNanos = System.nanoTime();
        try {
            Object value = task.job.call();
            succeeded.incrementAndGet();
            completed.incrementAndGet();
            task.future.complete(JobResult.success(task.taskId, value, task.attempts, startedNanos));
        } catch (Throwable err) {
            if (!shutdown && task.attempts < task.maxAttempts) {
                retried.incrementAndGet();
                long delay = retryPolicy.backoffMillis(task.attempts - 1);
                retryExecutor.schedule(() -> {
                    if (!shutdown) {
                        ready.put(task);
                        emit();
                    }
                }, delay, TimeUnit.MILLISECONDS);
            } else {
                failed.incrementAndGet();
                completed.incrementAndGet();
                JobResult result = JobResult.failure(task.taskId, err, task.attempts, startedNanos);
                deadLetters.add(task.job, result);
                task.future.complete(result);
            }
        } finally {
            running.decrementAndGet();
            emit();
        }
    }

    // ---------- lifecycle ----------

    /**
     * Stops accepting new jobs and waits for queued + in-flight work to drain.
     * Jobs still queued are moved to the dead-letter queue so nothing is lost.
     */
    public void shutdown() {
        if (shutdown) return;
        shutdown = true;
        retryExecutor.shutdown();
        while (running.get() > 0 || !ready.isEmpty()) {
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        List<Task> leftover = new ArrayList<>();
        ready.drainTo(leftover);
        for (Task t : leftover) {
            JobResult res = JobResult.failure(t.taskId, new SchedulerShutdownException(),
                    t.attempts, System.nanoTime());
            deadLetters.add(t.job, res);
            t.future.complete(res);
        }
        emit();
    }

    @Override
    public void close() {
        shutdown();
    }

    // ---------- observability ----------

    /** Registers a listener that receives a stats snapshot on every transition. */
    public void subscribe(Consumer<Stats> listener) {
        listeners.add(listener);
        listener.accept(stats());
    }

    public void unsubscribe(Consumer<Stats> listener) {
        listeners.remove(listener);
    }

    private void emit() {
        Stats s = stats();
        for (Consumer<Stats> l : listeners) {
            try {
                l.accept(s);
            } catch (Throwable ignored) {
                // a bad listener must not break scheduling
            }
        }
    }

    public Stats stats() {
        long elapsed = System.nanoTime() - startedNanos;
        long done = completed.get();
        double perSec = elapsed > 0 ? done * 1_000_000_000.0 / elapsed : 0;
        return new Stats(submitted.get(), completed.get(), succeeded.get(), failed.get(),
                retried.get(), running.get(), ready.size(), deadLetters.size(),
                workerCount, shutdown, perSec);
    }

    /** Immutable point-in-time view of scheduler state. */
    public static final class Stats {
        public final long submitted, completed, succeeded, failed, retried, attempts;
        public final int running, queued, dlqSize, workers;
        public final boolean shutdown;
        public final double throughputPerSecond;

        Stats(long submitted, long completed, long succeeded, long failed, long retried,
              int running, int queued, int dlqSize, int workers, boolean shutdown, double throughput) {
            this.submitted = submitted;
            this.completed = completed;
            this.succeeded = succeeded;
            this.failed = failed;
            this.retried = retried;
            this.attempts = submitted + retried;
            this.running = running;
            this.queued = queued;
            this.dlqSize = dlqSize;
            this.workers = workers;
            this.shutdown = shutdown;
            this.throughputPerSecond = throughput;
        }

        public boolean idle() {
            return completed == submitted && running == 0 && queued == 0;
        }

        public Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("submitted", submitted);
            m.put("completed", completed);
            m.put("succeeded", succeeded);
            m.put("failed", failed);
            m.put("retried", retried);
            m.put("attempts", attempts);
            m.put("running", running);
            m.put("queued", queued);
            m.put("dlqSize", dlqSize);
            m.put("workers", workers);
            m.put("shutdown", shutdown);
            m.put("throughputPerSecond", Math.round(throughputPerSecond));
            return m;
        }

        @Override
        public String toString() {
            return "Stats{" + toMap() + "}";
        }
    }
}
