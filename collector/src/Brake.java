import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The only way out to CERN, for all connections together.
 *
 * The limit holds by construction: a request is written to its connection while holding `turn`, and
 * the next one waits there until its time has come. So neither a pause of the JVM nor many threads
 * waking up at once can send a burst.
 *
 * On top of that it slows down by itself: half the speed when answers take three times as long as
 * usual, or when more than 1% fail; then back up in small steps.
 */
final class Brake {
    interface Sending {
        void send() throws IOException;
    }

    /**
     * 5% slower than allowed, and a request that was sent late may be followed by the next up to 10 ms sooner. So the
     * requests of a full second always take at least 1.04 seconds, and delays of up to 40 ms on the way do no harm.
     */
    private static final double MARGIN = 1.05;
    private static final long LATE = 10_000_000;
    /** A program that keeps crashing never gets beyond this speed. */
    private static final double FIRST_SPEED = 0.25;
    private static final double LOWEST_SPEED = 1 / 64.0;
    private static final double TOO_SLOW = 3;
    private static final double TOO_MANY_FAILURES = 0.01;
    /** What counts as usual creeps up this much per window, so that a CERN slower for good is accepted after an hour or two. */
    private static final double GETTING_USED_TO = 1.01;
    /** Fewer answers, or failures, in one window say nothing. */
    private static final int ENOUGH = 5;

    private final double limit;
    private final Path stopFile;
    private final long window = Time.nanos(30);
    private final ReentrantLock turn = new ReentrantLock(true);
    private long next = System.nanoTime(); // guarded by turn
    private volatile boolean open;
    private volatile double speed = FIRST_SPEED;

    private final Map<Kind, List<Double>> times = new EnumMap<>(Kind.class);
    private final Map<Kind, Double> usual = new EnumMap<>(Kind.class);
    private int failures;
    private long windowEnd = System.nanoTime() + window;

    /** @param limit requests a second; 0, less, or not a number means none at all */
    Brake(double limit, Path stopFile) {
        this.limit = limit > 0 && limit < Double.POSITIVE_INFINITY ? limit : 0;
        this.stopFile = stopFile;
    }

    /** Closed until the database has said that this is the only fetcher, and whenever it cannot be asked. */
    void open(boolean yes) {
        open = yes;
    }

    /** Requests a second allowed at this moment. */
    double inForce() {
        return open && limit > 0 && !Files.exists(stopFile) ? limit * speed : 0;
    }

    double limit() {
        return limit;
    }

    /** Waits for its turn, however long that takes, and sends. */
    void send(Sending request) throws IOException, InterruptedException {
        turn.lockInterruptibly();
        try {
            double allowed;
            for (;;) {
                allowed = inForce();
                long wait = next - System.nanoTime();
                if (allowed > 0 && wait <= 0) break;
                // short naps, so that a stop or a new speed is noticed
                TimeUnit.NANOSECONDS.sleep(allowed > 0 ? Math.min(wait, 200_000_000L) : 200_000_000L);
            }
            try {
                request.send();
            } finally {
                next = Math.max(next, System.nanoTime() - LATE) + (long) (MARGIN / allowed * 1e9);
            }
        } finally {
            turn.unlock();
        }
    }

    synchronized void answered(Kind kind, double seconds) {
        times.computeIfAbsent(kind, k -> new ArrayList<>()).add(seconds);
        judge();
    }

    synchronized void failed() {
        failures++;
        judge();
    }

    private void judge() {
        if (System.nanoTime() < windowEnd) return;
        int answers = 0;
        boolean slow = false;
        for (Map.Entry<Kind, List<Double>> e : times.entrySet()) {
            List<Double> all = e.getValue();
            answers += all.size();
            // a question about the status is for 1 to 500 jobs: how long it takes says little
            if (all.size() < ENOUGH || e.getKey() == Kind.STATUS) continue;
            Collections.sort(all);
            double median = all.get(all.size() / 2);
            double normal = Math.min(median, usual.getOrDefault(e.getKey(), median) * GETTING_USED_TO);
            usual.put(e.getKey(), normal);
            slow |= median > TOO_SLOW * normal;
        }
        boolean failing = failures >= ENOUGH && failures > TOO_MANY_FAILURES * (answers + failures);
        double before = speed;
        if (slow || failing) speed = Math.max(LOWEST_SPEED, speed / 2);
        else if (answers > 0) speed = Math.min(1, speed * 1.5);
        if (speed < before) {
            Log.line("slowing down to %.1f requests a second: %d answers, %d failures, %s", limit * speed, answers, failures,
                    slow ? "answers take more than " + (int) TOO_SLOW + " times as long as usual" : "too many failures");
        } else if (speed == 1 && before < 1) {
            Log.line("at full speed, %.1f requests a second", limit);
        }
        times.clear();
        failures = 0;
        windowEnd = System.nanoTime() + window;
    }
}
