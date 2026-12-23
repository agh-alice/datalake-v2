import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Starts the collector with its three detail loops (JDL, status, trace) switched off; everything else runs as before.
 *
 * Each loop runs on an executor of its own, which has one thread. That thread is given a task that never ends, before the
 * collector starts, so the loop is scheduled behind it and its turn never comes. No class of the collector is changed.
 */
final class CollectorWithoutLoops {
    private CollectorWithoutLoops() {
    }

    public static void main(String[] args) throws Exception {
        occupy(Class.forName("JDLAndStatusFetcher"));
        SimpleClient.main(args);
    }

    static void occupy(Class<?> loops) throws Exception {
        int occupied = 0;
        for (Field field : loops.getDeclaredFields()) {
            if (!Modifier.isStatic(field.getModifiers()) || field.getType() != ScheduledExecutorService.class) continue;
            field.setAccessible(true);
            CountDownLatch busy = new CountDownLatch(1);
            ((ScheduledExecutorService) field.get(null)).execute(() -> {
                busy.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException e) {
                    // nobody does that
                }
            });
            busy.await();
            occupied++;
        }
        // Another image, another collector: better no collector than loops nobody knows are running.
        if (occupied != 3) throw new IllegalStateException("expected the collector's three loops, found " + occupied);
        Log.line("the collector's own three loops are switched off");
    }
}
