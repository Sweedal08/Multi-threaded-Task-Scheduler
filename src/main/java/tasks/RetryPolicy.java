package tasks;

/**
 * Controls how many times a failing job is retried and how long the scheduler
 * waits between attempts (exponential backoff).
 *
 * <p>Backoff after attempt N (0-based) = initialBackoffMillis * multiplier^N,
 * capped at 60 seconds.
 */
public final class RetryPolicy {

    public static final RetryPolicy DEFAULT = new RetryPolicy(5, 1_000, 2.0);
    public static final RetryPolicy NO_RETRY = new RetryPolicy(1, 0, 1.0);

    private final int maxAttempts;
    private final long initialBackoffMillis;
    private final double multiplier;

    public RetryPolicy(int maxAttempts, long initialBackoffMillis, double multiplier) {
        if (maxAttempts < 1) throw new IllegalArgumentException("maxAttempts must be >= 1");
        if (initialBackoffMillis < 0) throw new IllegalArgumentException("backoff must be >= 0");
        this.maxAttempts = maxAttempts;
        this.initialBackoffMillis = initialBackoffMillis;
        this.multiplier = multiplier;
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    public long initialBackoffMillis() {
        return initialBackoffMillis;
    }

    /** Delay before the attempt that follows {@code failuresSoFar} (0 = first retry). */
    public long backoffMillis(int failuresSoFar) {
        if (initialBackoffMillis == 0) return 0;
        double ms = initialBackoffMillis * Math.pow(multiplier, failuresSoFar);
        return (long) Math.min(ms, 60_000L);
    }
}
