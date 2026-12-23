import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Whether every thread still turns. A thread that waits for something it is meant to wait for (its turn, CERN, the
 * database) wakes up now and then and says so; one that hangs does not. So a CERN or a database that is away is no reason
 * to restart the program, and a thread that hangs is.
 */
final class Pulse {
    /** Longer than anything a thread may do without a beat: the longest is the library's LDAP lookup, 40 s per server. */
    private static final double TOO_LONG = 600;
    private static final Map<Thread, Long> LAST = new ConcurrentHashMap<>();

    private Pulse() {
    }

    static void beat() {
        LAST.put(Thread.currentThread(), System.nanoTime());
    }

    static boolean allTurn() {
        long now = System.nanoTime();
        return LAST.values().stream().allMatch(last -> now - last < Time.nanos(TOO_LONG));
    }

    static void lock(ReentrantLock lock) throws InterruptedException {
        while (!lock.tryLock(1, TimeUnit.SECONDS)) beat();
        beat();
    }

    static void sleep(long nanos) throws InterruptedException {
        long end = System.nanoTime() + nanos;
        for (long left; (left = end - System.nanoTime()) > 0; beat()) TimeUnit.NANOSECONDS.sleep(Math.min(left, 1_000_000_000L));
    }

    static <T> void put(BlockingQueue<T> queue, T thing) throws InterruptedException {
        while (!queue.offer(thing, 1, TimeUnit.SECONDS)) beat();
        beat();
    }

    static <T> T take(BlockingQueue<T> queue) throws InterruptedException {
        for (T thing;; beat()) if ((thing = queue.poll(1, TimeUnit.SECONDS)) != null) return thing;
    }
}
