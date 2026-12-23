import alien.taskQueue.Job;
import alien.taskQueue.JobStatus;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * Writes the answers, in a thread of its own, so that no connection to CERN waits for the database. Whatever has arrived
 * during one write goes into the next: the slower the database, the larger the portions, not the longer the queue.
 *
 * If the database is away, the queue fills up and the connections wait. What is in it when the program dies is asked again.
 */
final class Writer {
    private static final int LONGEST_QUEUE = 500;

    static final class Answer {
        final Kind kind;
        final List<Work.Job> jobs;
        final Object[] row; // of a JDL or a trace; null: only the flag
        final Map<Long, Job> known; // for a status

        Answer(Kind kind, List<Work.Job> jobs, Object[] row, Map<Long, Job> known) {
            this.kind = kind;
            this.jobs = jobs;
            this.row = row;
            this.known = known;
        }
    }

    private final BlockingQueue<Answer> answers = new ArrayBlockingQueue<>(LONGEST_QUEUE);
    private final Landing db;
    private final Work work;

    Writer(Landing db, Work work) {
        this.db = db;
        this.work = work;
    }

    void write(Answer answer) throws InterruptedException {
        Pulse.put(answers, answer);
    }

    int waiting() {
        return answers.size();
    }

    /** Never returns. */
    void run() throws InterruptedException {
        try {
            for (List<Answer> some = new ArrayList<>();; some.clear()) {
                some.add(Pulse.take(answers));
                answers.drainTo(some);
                details(Kind.JDL, some);
                details(Kind.TRACE, some);
                statuses(some);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e); // the database refuses even a flag: ends the program, see Fetcher.main
        }
    }

    private void details(Kind kind, List<Answer> some) throws SQLException, InterruptedException {
        Map<Long, Object[]> rows = new LinkedHashMap<>();
        for (Answer a : some) if (a.kind == kind) rows.put(a.jobs.get(0).id, a.row);
        if (!rows.isEmpty()) db.writeDetails(kind, rows);
        for (Answer a : some) if (a.kind == kind) work.written(a.jobs.get(0));
    }

    private void statuses(List<Answer> some) throws InterruptedException {
        for (Answer a : some) {
            if (a.kind != Kind.STATUS) continue;
            try {
                db.writeStatuses(a.known.values());
            } catch (SQLException e) {
                Log.line("the database refuses the status of one of %d jobs, asking again in parts: %s", a.jobs.size(), e.getMessage());
                work.inVain(a.jobs);
                continue;
            }
            for (Work.Job job : a.jobs) {
                JobStatus now = a.known.get(job.id).status();
                work.status(job, JobStatus.finalStates().contains(now), now == JobStatus.DONE);
            }
        }
    }
}
