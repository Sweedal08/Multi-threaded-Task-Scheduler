package tasks;

/**
 * A unit of work submitted to the {@link Scheduler}.
 *
 * <p>Implement {@link #call()} with the actual work. Throw to signal failure;
 * the scheduler will retry according to its {@link RetryPolicy} and eventually
 * park the job in the dead-letter queue.
 */
public interface Job {

    /** Urgency used for queue ordering. */
    Priority priority();

    /** Runs the work. Must be safe to invoke from any worker thread. */
    Object call() throws Exception;

    /** Human-readable label, used in dashboards and dead-letter listings. */
    default String name() {
        return "job-" + Integer.toHexString(System.identityHashCode(this));
    }
}
