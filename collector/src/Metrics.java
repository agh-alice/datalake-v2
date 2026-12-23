import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

/** What Prometheus reads, in its text format. How many jobs still wait is counted in the database, at every look. */
final class Metrics {
    private static final double[] BUCKETS = {0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2.5, 10, 60};

    private final Brake brake;
    private final Map<String, Long> counters = new TreeMap<>();
    private final Map<String, Double> sums = new TreeMap<>();
    private Map<List<Object>, long[]> jobs = Map.of();
    private long lastLook;
    private int unwritten;

    Metrics(Brake brake) {
        this.brake = brake;
        for (Kind kind : Kind.values()) {
            for (String result : kind == Kind.CONNECT ? new String[] {"ok", "failed"} : new String[] {"ok", "in_vain", "failed"}) count(requests(kind, result), 0);
        }
    }

    private static String requests(Kind kind, String result) {
        return "job_details_requests_total{kind=\"" + kind.label + "\",result=\"" + result + "\"}";
    }

    private void count(String series, long by) {
        counters.merge(series, by, Long::sum);
    }

    /** @param result ok, in_vain (an answer without what was asked for) or failed */
    synchronized void asked(Kind kind, String result) {
        count(requests(kind, result), 1);
    }

    synchronized void answerTook(Kind kind, double seconds) {
        String labels = "{kind=\"" + kind.label + "\"";
        for (double b : BUCKETS) count("job_details_answer_seconds_bucket" + labels + ",le=\"" + b + "\"}", seconds <= b ? 1 : 0);
        count("job_details_answer_seconds_bucket" + labels + ",le=\"+Inf\"}", 1);
        count("job_details_answer_seconds_count" + labels + "}", 1);
        sums.merge("job_details_answer_seconds_sum" + labels + "}", seconds, Double::sum);
    }

    synchronized void looked(Map<List<Object>, long[]> summary, int unwrittenAnswers) {
        jobs = summary;
        unwritten = unwrittenAnswers;
        lastLook = System.currentTimeMillis() / 1000;
    }

    synchronized String text() {
        StringBuilder s = new StringBuilder();
        type(s, "job_details_requests_total", "counter");
        type(s, "job_details_answer_seconds", "histogram");
        counters.forEach((series, value) -> s.append(series).append(' ').append(value).append('\n'));
        sums.forEach((series, value) -> s.append(series).append(' ').append(value).append('\n'));
        type(s, "job_details_jobs_waiting", "gauge");
        type(s, "job_details_oldest_unasked_seconds", "gauge");
        type(s, "job_details_jobs_given_up", "gauge");
        for (Kind kind : new Kind[] {Kind.STATUS, Kind.TRACE, Kind.JDL}) {
            long givenUp = 0;
            for (boolean backlog : new boolean[] {false, true}) {
                String labels = "{kind=\"" + kind.label + "\",backlog=\"" + backlog + "\"} ";
                long[] waiting = jobs.getOrDefault(List.of(kind, backlog, false), new long[2]);
                s.append("job_details_jobs_waiting").append(labels).append(waiting[0]).append('\n');
                s.append("job_details_oldest_unasked_seconds").append(labels).append(waiting[1]).append('\n');
                givenUp += jobs.getOrDefault(List.of(kind, backlog, true), new long[2])[0];
            }
            if (kind != Kind.STATUS) s.append("job_details_jobs_given_up{kind=\"").append(kind.label).append("\"} ").append(givenUp).append('\n');
        }
        gauge(s, "job_details_limit_requests_per_second", brake.limit());
        gauge(s, "job_details_allowed_requests_per_second", brake.inForce());
        gauge(s, "job_details_connections", Jalien.OPEN.get());
        gauge(s, "job_details_answers_unwritten", unwritten);
        gauge(s, "job_details_last_look_timestamp_seconds", lastLook);
        return s.toString();
    }

    private static void type(StringBuilder s, String name, String type) {
        s.append("# TYPE ").append(name).append(' ').append(type).append('\n');
    }

    private static void gauge(StringBuilder s, String name, double value) {
        type(s, name, "gauge");
        s.append(name).append(String.format(Locale.ROOT, " %.3f%n", value));
    }

    /** /metrics for Prometheus, /healthz for the kubelet. */
    void serve(int port, BooleanSupplier healthy) throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress(port), 0);
        http.createContext("/", exchange -> {
            boolean health = exchange.getRequestURI().getPath().equals("/healthz");
            byte[] body = (health ? String.valueOf(healthy.getAsBoolean()) : text()).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.sendResponseHeaders(health && !healthy.getAsBoolean() ? 503 : 200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        http.start();
    }
}
