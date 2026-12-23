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
}
