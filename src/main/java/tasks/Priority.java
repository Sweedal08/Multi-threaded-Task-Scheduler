package tasks;

/**
 * Urgency of a job. Higher rank wins when multiple jobs are waiting.
 */
public enum Priority {
    LOW(0), NORMAL(1), URGENT(2);

    private final int rank;

    Priority(int rank) {
        this.rank = rank;
    }

    /** Higher value = more urgent. */
    public int rank() {
        return rank;
    }

    public static Priority parse(String s) {
        if (s == null) return NORMAL;
        for (Priority p : values()) {
            if (p.name().equalsIgnoreCase(s.trim())) return p;
        }
        return NORMAL;
    }
}
