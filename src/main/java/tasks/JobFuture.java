package tasks;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Handle to a submitted job. Wraps a {@link CompletableFuture<JobResult>} so
 * callers can block on {@link #get()} or attach continuations.
 */
public final class JobFuture {

    private final long taskId;
    private final CompletableFuture<JobResult> future = new CompletableFuture<>();

    JobFuture(long taskId) {
        this.taskId = taskId;
    }

    public long taskId() {
        return taskId;
    }

    public boolean isDone() {
        return future.isDone();
    }

    /** Blocks until the job reaches a terminal state (success or dead-letter). */
    public JobResult get() throws InterruptedException, ExecutionException {
        return future.get();
    }

    public JobResult get(long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        return future.get(timeout, unit);
    }

    /** Registers a callback fired when the job completes. Returns this for chaining. */
    public JobFuture whenComplete(BiConsumer<? super JobResult, ? super Throwable> action) {
        future.whenComplete(action);
        return this;
    }

    public <T> CompletableFuture<T> thenApply(Function<JobResult, T> fn) {
        return future.thenApply(fn);
    }

    void complete(JobResult result) {
        future.complete(result);
    }
}
