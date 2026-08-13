package tasks;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Holding pen for jobs that exhausted their retries. Jobs are never silently
 * dropped; they land here so a human can inspect and replay them.
 */
public final class DeadLetterQueue {

    /** One dead-lettered job plus its terminal result. */
    public static final class Entry {
        public final long taskId;
        public final Job job;
        public final JobResult result;

        Entry(long taskId, Job job, JobResult result) {
            this.taskId = taskId;
            this.job = job;
            this.result = result;
        }
    }

    private final ConcurrentLinkedQueue<Entry> entries = new ConcurrentLinkedQueue<>();

    void add(Job job, JobResult result) {
        entries.add(new Entry(result.taskId(), job, result));
    }

    public int size() {
        return entries.size();
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    /** Snapshot of current entries (non-destructive). */
    public List<Entry> list() {
        return new ArrayList<>(entries);
    }

    /** Removes and returns every entry. */
    public List<Entry> drain() {
        List<Entry> all = new ArrayList<>();
        Entry e;
        while ((e = entries.poll()) != null) {
            all.add(e);
        }
        return all;
    }
}
