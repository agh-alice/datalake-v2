import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Locale;

final class Log {
    private Log() {
    }

    static void line(String format, Object... args) {
        System.out.println(Instant.now().truncatedTo(ChronoUnit.MILLIS) + " " + String.format(Locale.ROOT, format, args));
    }
}
