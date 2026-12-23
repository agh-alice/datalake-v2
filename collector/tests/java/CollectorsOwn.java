import alien.shell.commands.JAliEnCOMMander;
import java.lang.reflect.Method;

/**
 * Runs the collector's own three loops once, from its own classes, against the stub: whatever they write is, by
 * definition, what the collector writes.
 */
final class CollectorsOwn {
    public static void main(String[] args) throws Exception {
        JDLAndStatusFetcher loops = new JDLAndStatusFetcher(JAliEnCOMMander.getInstance(), new String[] {"*"});
        loops.addMonitor(alien.monitoring.MonitorFactory.getMonitor("test"));
        for (String loop : new String[] {"updateJdl", "updateTrace", "updateStatus"}) {
            Method m = JDLAndStatusFetcher.class.getDeclaredMethod(loop);
            m.setAccessible(true);
            m.invoke(loops);
        }
        System.exit(0);
    }
}
