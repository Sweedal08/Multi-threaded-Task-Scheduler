package tasks;

import java.util.concurrent.TimeUnit;

/**
 * Immutable outcome of a job: success value <i>or</i> failure cause, plus how
 * many attempts it took and how long the final attempt ran.
 */
public final class JobResult {

    private final long taskId;
    private final Object value;
    private final Throwable error;
    private final int attempts;
    private final long durationNanos;

    private JobResult(long taskId, Object value, Throwable error, int attempts, long startedNanos) {
        this.taskId = taskId;
        this.value = value;
        this.error = error;
        this.attempts = attempts;
        this.durationNanos = System.nanoTime() - startedNanos;
    }

    static JobResult success(long taskId, Object value, int attempts, long startedNanos) {
        return new JobResult(taskId, value, null, attempts, startedNanos);
    }

    static JobResult failure(long taskId, Throwable error, int attempts, long startedNanos) {
        return new JobResult(taskId, null, error, attempts, startedNanos);
    }

    public long taskId() {
        return taskId;
    }

    public boolean succeeded() {
        return error == null;
    }

    public boolean failed() {
        return error != null;
    }

    public Object value() {
        return value;
    }

    public Throwable error() {
        return error;
    }

    public String errorMessage() {
        return error == null ? "" : String.valueOf(error.getMessage());
    }

    /** Number of times the job was executed (1 = first try). */
    public int attempts() {
        return attempts;
    }

    public long durationNanos() {
        return durationNanos;
    }

    public long durationMillis() {
        return TimeUnit.NANOSECONDS.toMillis(durationNanos);
    }
}
