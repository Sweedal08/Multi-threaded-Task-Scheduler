package tasks.test;

import tasks.DeadLetterQueue;
import tasks.Job;
import tasks.JobFuture;
import tasks.JobResult;
import tasks.Priority;
import tasks.RetryPolicy;
import tasks.Scheduler;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Flat, dependency-free test runner (same style as the KV store).
 * Each case is a named Runnable; failures are collected and reported.
 *
 *   run-tests.bat
 */
public final class TestRunner {

    public static void main(String[] args) throws Exception {
        List<Case> cases = new ArrayList<>();
        cases.add(new Case("fifo-order-single-worker", TestRunner::fifoOrder));
        cases.add(new Case("priority-ordering", TestRunner::priorityOrder));
        cases.add(new Case("concurrent-workers-no-dup-no-loss", TestRunner::concurrentWorkers));
        cases.add(new Case("retry-exponential-then-success", TestRunner::retryThenSuccess));
        cases.add(new Case("dead-letter-after-max-attempts", TestRunner::deadLetter));
        cases.add(new Case("replay-dead-lettered-job", TestRunner::replay));
        cases.add(new Case("stress-50k-jobs-8-threads", TestRunner::stress));
        cases.add(new Case("shutdown-waits-and-loses-nothing", TestRunner::shutdownWaits));
        cases.add(new Case("listener-gets-events", TestRunner::listenerEvents));

        int pass = 0, fail = 0;
        for (Case c : cases) {
            try {
                c.run.run();
                pass++;
                System.out.println("  PASS  " + c.name);
            } catch (Throwable t) {
                fail++;
                System.out.println("  FAIL  " + c.name + " -> " + t);
                for (StackTraceElement e : t.getStackTrace()) {
                    if (e.getClassName().startsWith("tasks.")) System.out.println("        at " + e);
                }
            }
        }
        System.out.println("\n" + pass + " passed, " + fail + " failed");
        if (fail > 0) System.exit(1);
    }

    // ---------- helpers ----------

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    private static void await(Supplier<Boolean> cond, long timeoutMillis, String what) {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            if (cond.get()) return;
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting");
            }
        }
        throw new AssertionError("timeout waiting for: " + what);
    }

    /** Replaces the old DemoJob: normal priority, fails the first `failFor` attempts, sleeps `durationMillis` after. */
    private static Job job(final String name, final long durationMillis, final int failFor) {
        final java.util.concurrent.atomic.AtomicInteger failsLeft =
                new java.util.concurrent.atomic.AtomicInteger(Math.max(0, failFor));
        return new Job() {
            @Override
            public Priority priority() {
                return Priority.NORMAL;
            }

            @Override
            public String name() {
                return name;
            }

            @Override
            public Object call() throws Exception {
                if (failsLeft.getAndUpdate(x -> x > 0 ? x - 1 : 0) > 0) {
                    throw new RuntimeException("simulated failure for '" + name + "'");
                }
                Thread.sleep(durationMillis);
                return "done:" + name;
            }
        };
    }

    /** Async counter via job futures. */
    private static final class Track {
        final AtomicLong seen = new AtomicLong();
        final Set<Long> ids = ConcurrentHashMap.newKeySet();

        void on(JobFuture f) {
            f.whenComplete((r, t) -> {
                check(r != null && r.succeeded(), "job " + f.taskId() + " should succeed");
                check(ids.add(f.taskId()), "duplicate taskId observed: " + f.taskId());
                seen.incrementAndGet();
            });
        }
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static class Case {
        final String name;
        final ThrowingRunnable run;

        Case(String name, ThrowingRunnable run) {
            this.name = name;
            this.run = run;
        }
    }

    // ---------- cases ----------

    private static void fifoOrder() throws Exception {
        Scheduler s = new Scheduler(1, RetryPolicy.NO_RETRY);
        List<Integer> order = Collections.synchronizedList(new ArrayList<>());
        for (int i = 0; i < 100; i++) {
            int idx = i;
            Job f = new Job() {
                @Override
                public Priority priority() {
                    return Priority.NORMAL;
                }

                @Override
                public Object call() {
                    order.add(idx);
                    return null;
                }
            };
            s.submit(f);
        }
        await(() -> s.stats().idle(), 15_000, "single-worker FIFO drain");
        check(order.size() == 100, "expected 100 executions, got " + order.size());
        for (int i = 0; i < 100; i++) {
            check(order.get(i).equals(i), "FIFO order violated at index " + i);
        }
        s.shutdown();
        check(s.stats().failed == 0, "no failures expected");
    }

    private static void priorityOrder() throws Exception {
        Scheduler s = new Scheduler(1, RetryPolicy.NO_RETRY);
        CountDownLatch gate = new CountDownLatch(1);
        List<Priority> order = Collections.synchronizedList(new LinkedList<>());

        Job blocker = new Job() {
            @Override
            public Priority priority() {
                return Priority.LOW;
            }

            @Override
            public Object call() throws InterruptedException {
                gate.await();
                return null;
            }
        };
        s.submit(blocker);
        await(() -> s.stats().running > 0, 5_000, "blocker picked up");

        for (int i = 0; i < 5; i++) s.submit(loader(Priority.LOW, order));
        for (int i = 0; i < 5; i++) s.submit(loader(Priority.NORMAL, order));
        for (int i = 0; i < 5; i++) s.submit(loader(Priority.URGENT, order));

        gate.countDown();
        await(() -> s.stats().idle(), 15_000, "priority drain");

        Queue<Priority> q = new LinkedList<>(order);
        expectAll(q, Priority.URGENT, 5);
        expectAll(q, Priority.NORMAL, 5);
        expectAll(q, Priority.LOW, 5);
        check(q.isEmpty(), "unexpected extra executions");
        s.shutdown();
    }

    private static Job loader(Priority p, List<Priority> order) {
        return new Job() {
            @Override
            public Priority priority() {
                return p;
            }

            @Override
            public Object call() {
                order.add(p);
                return null;
            }
        };
    }

    private static void expectAll(Queue<Priority> q, Priority p, int n) {
        for (int i = 0; i < n; i++) {
            check(!q.isEmpty() && q.poll() == p, "priority " + p + " expected at position " + i);
        }
    }

    private static void concurrentWorkers() throws Exception {
        Scheduler s = new Scheduler(4, RetryPolicy.NO_RETRY);
        Track track = new Track();
        int threads = 8, per = 500; // 4000 jobs
        Thread[] ts = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            int tid = t;
            ts[t] = new Thread(() -> {
                for (int i = 0; i < per; i++) {
                    track.on(s.submit(job("c-" + tid + "-" + i, 0, 0)));
                }
            });
            ts[t].start();
        }
        for (Thread t : ts) t.join();
        check(s.stats().submitted == 4000, "all 4000 submitted");

        await(() -> s.stats().idle(), 30_000, "4000 concurrent jobs");
        check(s.stats().succeeded == 4000, "all succeeded, got " + s.stats().succeeded);
        check(s.stats().failed == 0, "no failures expected");
        check(s.stats().dlqSize == 0, "empty DLQ expected");
        check(track.seen.get() == 4000, "callback saw " + track.seen.get());
        check(track.ids.size() == 4000, "expected 4000 unique task ids, got " + track.ids.size());
        s.shutdown();
    }

    private static void retryThenSuccess() throws Exception {
        Scheduler s = new Scheduler(2, new RetryPolicy(3, 2, 2.0));
        JobFuture f = s.submit(job("flaky", 0, 2), 3);
        await(() -> s.stats().completed >= 1, 15_000, "flaky job resolves");
        JobResult r = f.get(30, java.util.concurrent.TimeUnit.SECONDS);
        check(r.succeeded(), "flaky job should eventually succeed");
        check(r.attempts() == 3, "expected 3 attempts, got " + r.attempts());
        check(s.stats().retried == 2, "expected 2 retries, got " + s.stats().retried);
        check(s.stats().failed == 0, "no dead-letter expected");
        s.shutdown();
    }

    private static void deadLetter() throws Exception {
        Scheduler s = new Scheduler(2, new RetryPolicy(3, 1, 2.0));
        JobFuture f = s.submit(job("rotten", 0, 99), 3);
        await(() -> s.stats().dlqSize >= 1, 15_000, "job lands in DLQ");
        JobResult r = f.get(30, java.util.concurrent.TimeUnit.SECONDS);
        check(r.failed(), "should be failed");
        check(r.attempts() == 3, "expected 3 attempts, got " + r.attempts());
        check(s.deadLetters().size() == 1, "DLQ size 1");
        DeadLetterQueue.Entry e = s.deadLetters().list().get(0);
        check(e.job.name().equals("rotten"), "wrong job in DLQ");
        s.shutdown();
    }

    private static void replay() throws Exception {
        Scheduler s = new Scheduler(2, new RetryPolicy(1, 0, 1.0));
        JobFuture f = s.submit(job("once", 0, 1), 1);
        await(() -> s.stats().dlqSize >= 1, 10_000, "first attempt dead-letters");
        JobResult first = f.get(30, java.util.concurrent.TimeUnit.SECONDS);
        check(first.failed(), "first attempt fails");

        int replayed = s.replayDlq();
        check(replayed == 1, "replayed 1");
        await(() -> s.stats().completed >= 2, 10_000, "replayed job resolves");
        check(s.stats().succeeded == 1, "replay succeeded");
        check(s.deadLetters().isEmpty(), "DLQ drained after replay");
        s.shutdown();
    }

    private static void stress() throws Exception {
        final int threads = 8, per = 6250; // 50,000 jobs
        Scheduler s = new Scheduler(8, RetryPolicy.NO_RETRY);
        AtomicLong maxQueued = new AtomicLong();
        List<JobFuture> futures = Collections.synchronizedList(new ArrayList<>());
        Runnable t = () -> {
            for (int i = 0; i < per; i++) {
                futures.add(s.submit(job("s", 0, 0)));
                maxQueued.accumulateAndGet(s.stats().queued, Math::max);
            }
        };
        List<Thread> pool = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            Thread th = new Thread(t);
            pool.add(th);
            th.start();
        }
        for (Thread th : pool) th.join();

        await(() -> s.stats().idle(), 60_000, "50k jobs drain");
        Scheduler.Stats st = s.stats();
        check(st.submitted == 50_000, "submitted=" + st.submitted);
        check(st.succeeded == 50_000, "succeeded=" + st.succeeded);
        check(st.failed == 0, "failed=" + st.failed);
        check(st.dlqSize == 0, "dlq=" + st.dlqSize);
        long n = 0;
        for (JobFuture f : futures) {
            if (f.get().succeeded()) n++;
        }
        check(n == 50_000, "only " + n + " results successful");
        System.out.println("        stress throughput ~" + Math.round(st.throughputPerSecond) + " jobs/s, max queued " + maxQueued.get());
        s.shutdown();
    }

    private static void shutdownWaits() throws Exception {
        Scheduler s = new Scheduler(4, RetryPolicy.NO_RETRY);
        for (int i = 0; i < 200; i++) {
            s.submit(job("w-" + i, 5, 0));
        }
        long start = System.currentTimeMillis();
        s.shutdown();
        long took = System.currentTimeMillis() - start;
        Scheduler.Stats st = s.stats();
        check(st.succeeded == 200, "all 200 done, got " + st.succeeded);
        check(st.dlqSize == 0, "nothing dead-lettered on shutdown");
        check(st.queued == 0 && st.running == 0, "queue drained");
        System.out.println("        shutdown waited " + took + "ms for in-flight work");
    }

    private static void listenerEvents() throws Exception {
        Scheduler s = new Scheduler(2, RetryPolicy.NO_RETRY);
        AtomicInteger events = new AtomicInteger();
        java.util.concurrent.atomic.AtomicReference<Scheduler.Stats> last = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.function.Consumer<Scheduler.Stats> listener = st -> {
            events.incrementAndGet();
            last.set(st);
        };
        s.subscribe(listener);
        for (int i = 0; i < 10; i++) {
            s.submit(job("l-" + i, 0, 0));
        }
        await(() -> {
            Scheduler.Stats st = last.get();
            return st != null && st.completed == 10;
        }, 15_000, "listener sees final state");
        check(events.get() >= 11, "expected at least one event per transition, got " + events.get());
        s.unsubscribe(listener);
        s.shutdown();
    }
}