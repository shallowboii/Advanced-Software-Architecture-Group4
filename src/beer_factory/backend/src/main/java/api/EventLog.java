package api;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * What the scheduler heard and decided, numbered, for the dashboard (GET /api/events):
 * every message on the machine topics in both directions, and every change of a machine's
 * state as /api/machines shows it. Keeps the newest LIMIT events.
 * Thread-safe: the scheduler thread adds, API threads read.
 */
public final class EventLog {
    static final int LIMIT = 5_000;

    /**
     * kind is "command" (scheduler to machine on Kafka: START, STOP, FLUSH), "reply" (machine
     * to scheduler: RUNNING, IDLE, ERROR, STOP_ACK) or "state" (the machine's new state, e.g.
     * "WORKING (batch 3)"). at is when it happened, in epoch ms; for a Kafka message, when it
     * was sent (the record's timestamp).
     */
    public record Event(long seq, long at, String kind, String machine, String text) {
    }

    /** Which scheduler run the events belong to: when it started, in epoch ms. */
    public final long run = System.currentTimeMillis();
    private final ArrayDeque<Event> events = new ArrayDeque<>();
    private long last;

    public synchronized void add(long at, String kind, String machine, String text) {
        events.addLast(new Event(++last, at, kind, machine, text));
        if (events.size() > LIMIT)
            events.removeFirst();
    }

    /** The events after seq, oldest first. */
    public synchronized List<Event> after(long seq) {
        List<Event> newer = new ArrayList<>();
        for (Event event : events)
            if (event.seq() > seq)
                newer.add(event);
        return newer;
    }
}
