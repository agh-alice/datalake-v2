import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** What Prometheus reads, in its text format. How many jobs still wait is counted in the database, at every look. */
final class Metrics {
    private static final double[] BUCKETS = {0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2.5, 10, 60};
    private static final Kind[] QUESTIONS = {Kind.STATUS, Kind.TRACE, Kind.JDL};

    private static final class Times {
        final long[] upTo = new long[BUCKETS.length];
        long count;
        double sum;
    }

    private final Brake brake;
    private final Map<String, Long> requests = new LinkedHashMap<>();
    private final Map<Kind, Times> times = new EnumMap<>(Kind.class);
    private Map<List<Object>, long[]> jobs = Map.of();
    private long listed;
    private long notListed;
    private long looksFailed;
    private long lastLook;
    private int unwritten;

    Metrics(Brake brake) {
        this.brake = brake;
        for (Kind kind : Kind.values()) {
            for (String result : kind == Kind.CONNECT ? new String[] {"ok", "failed"} : new String[] {"ok", "in_vain", "failed"}) requests.put(request(kind, result), 0L);
        }
        for (Kind kind : QUESTIONS) times.put(kind, new Times());
    }

    private static String request(Kind kind, String result) {
        return "{kind=\"" + kind.label + "\",result=\"" + result + "\"}";
    }

    /** @param result ok, in_vain (an answer without what was asked for) or failed */
    synchronized void asked(Kind kind, String result) {
        requests.merge(request(kind, result), 1L, Long::sum);
    }

    synchronized void answerTook(Kind kind, double seconds) {
        Times t = times.get(kind);
        for (int i = 0; i < BUCKETS.length; i++) if (seconds <= BUCKETS[i]) t.upTo[i]++;
        t.count++;
        t.sum += seconds;
    }

    /** Of the jobs in one question about the status, how many the answer names. */
    synchronized void listed(int yes, int no) {
        listed += yes;
        notListed += no;
    }

    synchronized void lookFailed() {
        looksFailed++;
    }

    synchronized void looked(Map<List<Object>, long[]> summary, int unwrittenAnswers) {
        jobs = summary;
        unwritten = unwrittenAnswers;
        lastLook = System.currentTimeMillis() / 1000;
    }

    /** One family after the other, each with its type first, and the buckets in order: Prometheus insists. */
    synchronized String text() {
        StringBuilder s = new StringBuilder();
        family(s, "requests_total", "counter", "Requests to CERN");
        requests.forEach((labels, n) -> sample(s, "requests_total", labels, n));
        family(s, "answer_seconds", "histogram", "How long CERN takes to answer");
        times.forEach((kind, t) -> {
            String label = "{kind=\"" + kind.label + "\"";
            for (int i = 0; i < BUCKETS.length; i++) sample(s, "answer_seconds_bucket", label + ",le=\"" + BUCKETS[i] + "\"}", t.upTo[i]);
            sample(s, "answer_seconds_bucket", label + ",le=\"+Inf\"}", t.count);
            sample(s, "answer_seconds_sum", label + "}", t.sum);
            sample(s, "answer_seconds_count", label + "}", t.count);
        });
        family(s, "status_jobs_total", "counter", "Jobs asked about for their status, and whether the answer names them");
        sample(s, "status_jobs_total", "{listed=\"true\"}", listed);
        sample(s, "status_jobs_total", "{listed=\"false\"}", notListed);
        family(s, "jobs_waiting", "gauge", "Jobs that lack something and whose turn has come, by what is asked for next");
        waiting(s, "jobs_waiting", Work.WAITING, 0);
        family(s, "jobs_later", "gauge", "Jobs that lack something and are not due yet: they still run, or the last answer was of no use");
        waiting(s, "jobs_later", Work.LATER, 0);
        family(s, "oldest_unasked_seconds", "gauge", "The longest any job has waited for its first question");
        waiting(s, "oldest_unasked_seconds", Work.WAITING, 1);
        family(s, "jobs_given_up", "gauge", "Jobs of the last day that are not asked about any more");
        for (Kind kind : new Kind[] {Kind.TRACE, Kind.JDL}) {
            sample(s, "jobs_given_up", "{kind=\"" + kind.label + "\"}", jobs(kind, false, Work.GIVEN_UP)[0] + jobs(kind, true, Work.GIVEN_UP)[0]);
        }
        one(s, "limit_requests_per_second", "gauge", "The limit", brake.limit());
        one(s, "allowed_requests_per_second", "gauge", "What the brake allows now", brake.inForce());
        one(s, "connections", "gauge", "Open connections to CERN", Jalien.open());
        one(s, "answers_unwritten", "gauge", "Answers waiting for the database", unwritten);
        one(s, "looks_failed_total", "counter", "Looks at the database that failed", looksFailed);
        one(s, "last_look_timestamp_seconds", "gauge", "When the jobs were last lined up", lastLook);
        return s.toString();
    }

    private long[] jobs(Kind kind, boolean backlog, String state) {
        return jobs.getOrDefault(List.of(kind, backlog, state), new long[2]);
    }

    private void waiting(StringBuilder s, String name, String state, int what) {
        for (Kind kind : QUESTIONS) {
            for (boolean backlog : new boolean[] {false, true}) sample(s, name, "{kind=\"" + kind.label + "\",backlog=\"" + backlog + "\"}", jobs(kind, backlog, state)[what]);
        }
    }

    private static void one(StringBuilder s, String name, String type, String help, double value) {
        family(s, name, type, help);
        sample(s, name, "", value);
    }

    private static void family(StringBuilder s, String name, String type, String help) {
        s.append("# HELP job_details_").append(name).append(' ').append(help).append(".\n# TYPE job_details_").append(name).append(' ').append(type).append('\n');
    }

    private static void sample(StringBuilder s, String name, String labels, double value) {
        s.append("job_details_").append(name).append(labels).append(String.format(Locale.ROOT, value == Math.rint(value) ? " %.0f\n" : " %.6f\n", value));
    }

    /** /metrics for Prometheus, /healthz for the kubelet. */
    void serve(int port) throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress(port), 0);
        http.createContext("/", exchange -> {
            boolean health = exchange.getRequestURI().getPath().equals("/healthz");
            boolean well = !health || Pulse.allTurn();
            byte[] body = (health ? String.valueOf(well) : text()).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.sendResponseHeaders(well ? 200 : 503, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        http.start();
    }
}
