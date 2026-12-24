import alien.taskQueue.Job;
import alien.taskQueue.JobStatus;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.stream.Collectors;

/**
 * Writes the answers, in a thread of its own, so that no connection to CERN waits for the database. Whatever has arrived
 * during one write goes into the next: the slower the database, the larger the portions, not the longer the queue.
 *
 * An answer is written only during the lease in which it was asked for. Otherwise it is dropped, and whoever has the next
 * lease finds it missing and asks again: a status from before might replace what another fetcher has written since.
 */
final class Writer {
    private static final int LONGEST_QUEUE = 500;

    static final class Answer {
        final long lease; // see Brake.whichLease
        final Kind kind;
        final List<Work.Job> jobs;
        final Object[] row; // of a JDL or a trace; null: only the flag
        final Map<Long, Job> known; // for a status

        Answer(long lease, Kind kind, List<Work.Job> jobs, Object[] row, Map<Long, Job> known) {
            this.lease = lease;
            this.kind = kind;
            this.jobs = jobs;
            this.row = row;
            this.known = known;
        }
    }

    private final BlockingQueue<Answer> answers = new ArrayBlockingQueue<>(LONGEST_QUEUE);
    private final Landing db;
    private final Work work;
    private final Brake brake;

    Writer(Landing db, Work work, Brake brake) {
        this.db = db;
        this.work = work;
        this.brake = brake;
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
                long lease = brake.whichLease();
                List<Answer> dropped = some.stream().filter(a -> a.lease != lease).collect(Collectors.toList());
                some.removeAll(dropped);
                try {
                    db.writeWhile(() -> lease != 0 && brake.whichLease() == lease);
                    details(Kind.JDL, some);
                    details(Kind.TRACE, some);
                    statuses(some);
                } catch (Landing.Dropped e) {
                    dropped.addAll(some); // Work knows which of them are written
                }
                int jobs = 0;
                for (Answer a : dropped) jobs += work.dropped(a.jobs);
                if (jobs > 0) Log.line("the lease has ended: the answers about %d jobs are not written, they will be asked about again", jobs);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e); // the database refuses even a flag: ends the program, see Fetcher.main
        }
    }

    private void details(Kind kind, List<Answer> some) throws SQLException, InterruptedException, Landing.Dropped {
        Map<Long, Object[]> rows = new LinkedHashMap<>();
        for (Answer a : some) if (a.kind == kind) rows.put(a.jobs.get(0).id, a.row);
        if (!rows.isEmpty()) db.writeDetails(kind, rows);
        for (Answer a : some) if (a.kind == kind) work.written(a.jobs.get(0));
    }

    private void statuses(List<Answer> some) throws InterruptedException, Landing.Dropped {
        for (Answer a : some) {
            if (a.kind != Kind.STATUS) continue;
            try {
                db.writeStatuses(a.known.values());
            } catch (SQLException e) {
                Log.line("the database refuses the status of one of %d jobs, asking again in parts: %s", a.jobs.size(), e.getMessage());
                work.inVain(a.jobs, true);
                continue;
            }
            for (Work.Job job : a.jobs) {
                JobStatus now = a.known.get(job.id).status();
                work.status(job, JobStatus.finalStates().contains(now), now == JobStatus.DONE);
            }
        }
    }
}
