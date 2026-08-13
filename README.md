# Multi-threaded Task Scheduler / Job Queue

A job queue written in pure Java — **no frameworks, no dependencies**. Think of it like a **restaurant kitchen with a manager**:

- **Orders (jobs)** come in through the counter.
- A **manager (scheduler)** lines them up — urgent orders jump ahead of normal ones.
- A team of **cooks (worker threads)** cook many orders at the same time, not one at a time.
- If a cook **burns a dish (a job fails)**, it's not thrown away — they try again a few times, waiting a bit longer each time (1s → 2s → 4s…).
- If it **still keeps failing**, it goes into a **"needs a human" pile (dead-letter queue)** instead of disappearing silently.

The whole point: many jobs run **at once, safely** — nothing gets lost, and nothing runs twice.

## What you can build with it

Instead of running tasks one-by-one, you get a system where:

- You submit "send this email", "resize this image", "process this payment".
- A pool of worker threads processes many of them **in parallel**.
- Jobs have **priority** (URGENT / NORMAL / LOW) — urgent ones run first.
- Failures are **retried with exponential backoff** and capped attempts.
- Jobs that exhaust their retries land in a **dead-letter queue** you can inspect and **replay**.

## How it works (simplified)

```
 You submit jobs  ──►  Priority queue (sorted: urgent first)
                              │
                              ▼
                   workers grab the next job
                          │
            ┌─────────────┴─────────────┐
            │                           │
        Job works                   Job breaks
            │                           │
        "Done" ✓              Wait 1s, try again
                                  │   wait 2s, try again
                                  │   wait 4s, try again
                                  │   (max 5 tries)
                                  ▼
                         Still failing? ──► Dead-letter pile
```

### The safety secrets (so jobs don't get mixed up)

- The queue is **thread-safe** — two workers can never grab the same job.
- All counting (done, failed, running) uses **atomics**, so "no job lost, no job duplicated" can be checked mathematically.
- Only **one thread** ever moves a failed job back into the queue, so a job is retried exactly once per attempt.
- Jobs that fail wait **longer each retry** so they don't hammer a broken service.

## How to test it

```
run-tests.bat
```

It runs **9 automatic tests** and prints PASS/FAIL. The tests check:

- **Order** — urgent jobs run before normal ones, oldest-first for ties
- **No loss / no duplicates** — 50,000 jobs submitted at once from 8 threads, all finish **exactly once**
- **Retry** — a job that fails twice then succeeds is correctly tried 3 times
- **Dead-letter** — a job that always fails lands in the "needs a human" pile
- **Replay** — dead-lettered jobs can be re-submitted
- **Shutdown** — closing the scheduler waits for running jobs, nothing is lost

## How to run the monitor dashboard

```
run-monitor.bat
```

Then open **http://localhost:8090** in your browser. You'll see **live numbers** — queued, running, succeeded, failed, throughput — a **throughput chart**, and the **dead-letter queue** with a replay button.

> The dashboard is monitor-only: it does not submit jobs. Your own program does that (see below).

## How a real user uses it with THEIR jobs

Write your own `Job` and submit it to a `Scheduler`:

```java
Scheduler scheduler = new Scheduler(4);                 // 4 workers

Job sendEmail = new Job() {
    public Priority priority() { return Priority.NORMAL; }
    public Object call() throws Exception {             // <-- your real work
        EmailSender.send("user42@example.com");
        return "sent";
    }
};

JobFuture f = scheduler.submit(sendEmail);
JobResult r = f.get();                                  // wait for it
if (r.failed()) { /* your error handling */ }
```

A complete runnable example is in **`src/main/java/myapp/MyApp.java`** — it simulates email jobs that fail while the "mail server is down", shows retries, the dead-letter queue, and replay. Run it with:

```
java -cp out myapp.MyApp
```

## Project layout

```
src/main/java/
├── myapp/MyApp.java       A real user's program using the library
└── tasks/
    ├── Scheduler.java      the manager: queue + workers + retry + DLQ
    ├── Job.java            your unit of work (implement call())
    ├── JobFuture.java      handle to a submitted job (CompletableFuture)
    ├── JobResult.java      outcome: value-or-error, attempts, duration
    ├── Priority.java       URGENT / NORMAL / LOW
    ├── RetryPolicy.java    max attempts + exponential backoff
    ├── DeadLetterQueue.java  the "needs a human" pile (inspect + replay)
    ├── MonitorServer.java  starts the monitor dashboard
    ├── http/ApiServer.java JDK-only HTTP API (stats, DLQ, replay, SSE)
    └── test/TestRunner.java  the 9 tests
```

## Commands

| Command | What it does |
|---|---|
| `build.bat` | Compile everything (`javac`, no build tool) |
| `run-tests.bat` | Compile + run the 9 tests (incl. 50k-job stress) |
| `run-monitor.bat` | Start the monitor dashboard → http://localhost:8090 |
| `java -cp out myapp.MyApp` | Run the real-user example program |

To rebuild the dashboard UI after editing it: `cd dashboard && npm install && npm run build`.

## Commands (plain words)

- **Test it:** double-click `run-tests.bat`, watch the PASS/FAIL lines.
- **Use it (watch it live):** double-click `run-monitor.bat`, open http://localhost:8090.
- **Use it (your own code):** write a `Job`, `scheduler.submit(...)`, run your `main`.

## Why this matters for interviews

Most candidates fail at reasoning about **multiple things happening at the same time** without corrupting data or losing tasks. This project is a complete answer to "how would you design a thread-safe job queue" or "explain producer-consumer":

- A lock-based concurrent queue (`PriorityBlockingQueue`) is the correctness core — two workers can never get the same job.
- Raw `Thread` workers make the lifecycle visible; in production you'd swap in `ExecutorService` for the same logic plus rejection and `awaitTermination` for free.
- Exponential backoff prevents hammering a broken service.
- Dead-lettering means **nothing is ever silently lost**.