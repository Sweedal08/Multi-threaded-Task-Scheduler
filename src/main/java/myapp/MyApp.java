package myapp;

import tasks.Job;
import tasks.JobFuture;
import tasks.JobResult;
import tasks.Priority;
import tasks.RetryPolicy;
import tasks.Scheduler;

import java.util.ArrayList;
import java.util.List;

/**
 * A REAL user's program: imports the tasks.* library and uses it directly.
 *
 *   build.bat
 *   java -cp out myapp.MyApp
 */
public final class MyApp {

    /** Your own real work, as a Job. This is the only thing you must write. */
    static final class SendEmailJob implements Job {
        private final String to;
        private final boolean serverUp;

        SendEmailJob(String to, boolean serverUp) {
            this.to = to;
            this.serverUp = serverUp;
        }

        @Override
        public Priority priority() {
            return to.startsWith("vip") ? Priority.URGENT : Priority.NORMAL;
        }

        @Override
        public Object call() {
            if (!serverUp) {
                throw new RuntimeException("mail server down for " + to);
            }
            return "email queued to " + to;
        }
    }

    public static void main(String[] args) throws Exception {
        // 1. Create the scheduler (4 workers, retry up to 3 times, 100ms -> 200ms -> 400ms backoff)
        Scheduler scheduler = new Scheduler(4, new RetryPolicy(3, 100, 2.0));

        // 2. Submit your jobs
        List<JobFuture> futures = new ArrayList<>();
        futures.add(scheduler.submit(new SendEmailJob("vip@acme.com", true)));
        futures.add(scheduler.submit(new SendEmailJob("bob@acme.com", false))); // fails, will retry
        futures.add(scheduler.submit(new SendEmailJob("alice@acme.com", false))); // keeps failing
        futures.add(scheduler.submit(new SendEmailJob("carol@acme.com", true)));

        // 3. Wait for each result (or use future.whenComplete(...) for async)
        for (JobFuture f : futures) {
            JobResult r = f.get();
            System.out.printf("job #%d -> %s (attempts=%d) %s%n",
                    f.taskId(),
                    r.succeeded() ? "SUCCESS" : "DEAD-LETTERED",
                    r.attempts(),
                    r.succeeded() ? r.value() : "error: " + r.errorMessage());
        }

        // 4. Check stats and the dead-letter pile
        System.out.println("\nStats: " + scheduler.stats().toMap());
        System.out.println("Jobs needing a human: " + scheduler.deadLetters().size());

        // 5. Replay dead-lettered jobs, then shut down
        int replayed = scheduler.replayDlq();
        System.out.println("Replayed " + replayed + " dead-lettered job(s).");
        scheduler.shutdown();
    }
}