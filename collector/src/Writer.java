import alien.taskQueue.Job;
import alien.taskQueue.JobStatus;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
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
final class Writer implements Runnable {
    private static final int LONGEST_QUEUE = 500;

    static final class Answer {
        final Kind kind;
        final List<Work.Job> jobs;
        final String row; // of a JDL or a trace; null: only the flag
        final Map<Long, Job> known; // for a status

        Answer(Kind kind, List<Work.Job> jobs, String row, Map<Long, Job> known) {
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
        answers.put(answer);
    }

    int waiting() {
        return answers.size();
    }

    @Override
    public void run() {
        try {
            for (List<Answer> some = new ArrayList<>();; some.clear()) {
                some.add(answers.take());
                answers.drainTo(some);
                details(Kind.JDL, some);
                details(Kind.TRACE, some);
                statuses(some);
            }
        } catch (SQLException | InterruptedException e) {
            throw new IllegalStateException(e); // ends the program, see Fetcher.main
        }
    }

    private void details(Kind kind, List<Answer> some) throws SQLException, InterruptedException {
        Map<Long, String> rows = new LinkedHashMap<>();
        for (Answer a : some) if (a.kind == kind) rows.put(a.jobs.get(0).id, a.row);
        if (!rows.isEmpty()) db.writeDetails(kind, rows);
        for (Answer a : some) if (a.kind == kind) work.written(a.jobs.get(0));
    }

    private void statuses(List<Answer> some) throws SQLException, InterruptedException {
        Map<Long, Job> known = new HashMap<>();
        for (Answer a : some) if (a.kind == Kind.STATUS) known.putAll(a.known);
        if (!known.isEmpty()) db.write(Rows.statuses(known.values()));
        for (Answer a : some) {
            if (a.kind != Kind.STATUS) continue;
            for (Work.Job job : a.jobs) {
                JobStatus now = known.get(job.id).status();
                work.status(job, JobStatus.finalStates().contains(now), now == JobStatus.DONE);
            }
        }
    }
}
