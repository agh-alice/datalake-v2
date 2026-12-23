/** Every waiting time in this program goes through here, so that a test can run it in fast motion. */
final class Time {
    private static final double FASTER = Double.parseDouble(System.getProperty("fetcher.faster", "1"));

    private Time() {
    }

    static long nanos(double seconds) {
        return (long) (seconds / FASTER * 1e9);
    }

    static long millis(double seconds) {
        return (long) (seconds / FASTER * 1e3);
    }

    /** For the lease, the network and the database: at most ten times faster, or a test would trip over its own pauses. */
    static long steady(double seconds) {
        return (long) (seconds / Math.min(FASTER, 10) * 1e9);
    }
}
