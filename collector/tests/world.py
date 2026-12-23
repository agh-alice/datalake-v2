"""Made-up jobs: when each starts and ends, and what CERN would answer about it."""

from __future__ import annotations

import base64
import dataclasses
import random

FIRST_ID = 3_500_000_000

# What can be wrong with a job. Of 1,000 jobs, one or two of each kind.
TROUBLES = {
    7: "long type",  # LPMJobTypeID does not fit its column: the collector sets the flag and writes no row
    107: "number type",  # LPMJobTypeID is a number: the same
    207: "no jdl",
    307: "bad jdl",
    407: "no end",  # the trace never says how the job ended
    507: "hangup",  # the server hangs up whenever it is asked for this job's JDL or trace
    607: "garbage",  # its status cannot be read, nor that of any job in the same answer
    707: "unknown",  # the server does not know its status
    807: "odd trace",
    857: "bare",  # a JDL without a job type, a trace with nothing but its end
    877: "infinite",  # a number in the trace that is too large: the collector sets the flag and writes no row
    907: "again",  # fails, is started again, and ends well
}
#: these never get all their details, whoever asks
HOPELESS = {"no jdl", "bad jdl", "no end", "hangup", "garbage", "unknown"}


@dataclasses.dataclass
class Job:
    id: int
    start: float
    end: float
    trouble: str
    status: str
    received: int
    jdl: str | None
    trace: str
    second_run: tuple[float, float] | None = None

    def reports(self, every: float) -> list[float]:
        """When the collector hears of it."""
        runs = [(self.start, self.end)] + ([self.second_run] if self.second_run else [])
        times = []
        for start, end in runs:
            t = start
            while t < end:
                times.append(t)
                t += every
            times.append(end)
        return times

    def line(self) -> str:
        states = [("RUNNING", self.start), (self.status, self.end)]
        if self.second_run:
            states = [("RUNNING", self.start), ("ERROR_E", self.end), ("RUNNING", self.second_run[0]), ("DONE", self.second_run[1])]
        return "\t".join([
            str(self.id), ",".join(f"{s}@{int(t * 1000)}" for s, t in states), str(self.received),
            "-" if self.jdl is None else base64.b64encode(self.jdl.encode()).decode(),
            base64.b64encode(self.trace.encode()).decode(), self.trouble,
        ])  # fmt: skip


def _jdl(rng: random.Random, i: int, trouble: str) -> str | None:
    if trouble == "no jdl":
        return None
    if trouble == "bad jdl":
        return 'Executable = "/alice/bin/aliroot'
    job_type = {"long type": '"' + "x" * 300 + '"', "number type": "12345"}.get(trouble, f'"{rng.randrange(20000, 30000)}"')
    odd = rng.choice(["it's", "a \\\\ b", 'say \\"hi\\"', "Zażółć ✓ 𝄞", "two\nlines", "tab\there", "a;b=c", "''", "\\'", "\r\n", "50% {?} $1", ""])
    arguments = " ".join(rng.choice(["--run 123", "--gen=pythia8", "-b", "O'Neill", "x/y//z"]) for _ in range(rng.randrange(1, 40)))
    return f"""
    # made up
    User = "aliprod";
    JobTag = {{ "comment:{odd}" }};
    Packages = {{ "VO_ALICE@O2sim::v{i % 90}-1", "VO_ALICE@jq::v1.6" }};
    Executable = "/alice/cern.ch/user/a/aliprod/bin/o2.sh";
    Arguments = "{arguments}";
    InputFile = {{ "LF:/alice/cern.ch/user/a/one.C", "LF:/alice/cern.ch/user/a/two.C,nodownload" }};
    TTL = {rng.choice([72000, 86400])};
    Price = {rng.choice(["1.0", "2.5E3", "0.30000000000000004", "12345678901234567890"])};
    CPUCores = "{rng.choice([1, 2, 8])}";
    LPMRunNumber = {rng.randrange(500000, 600000)};
    {"" if trouble == "bare" else f"LPMJobTypeID = {job_type};"}
    Requirements = ( member(other.Packages,"VO_ALICE@O2sim::v1-1") ) && ( other.TTL > 72000 );
    {rng.choice(["", 'Empty = "";', "EmptyList = {{ }};".format(), "Nothing = ;", "lpmpassname = \"pass1\";"])}
"""


def _trace(rng: random.Random, job: Job, faster_start: int) -> str:
    t = faster_start
    host = "o'neill\\x" if job.trouble == "odd trace" else f"node{rng.randrange(500)}.site.example"
    lines = [
        f"{t} [state     ]: Job {job.id} inserted from db.example [Master Job is {job.id - 5}]",
        f"{t + 5} [state     ]: Job state transition from WAITING to ASSIGNED |=| procinfotime: {t + 5} site: ALICE::Made-Up::ARC",
        f"{t + 9} [trace     ]: Running JAliEn JobAgent /1.6.1-1 on {host}",
        f"{t + 9} [trace     ]: Job requested {rng.choice([1, 8])} CPU cores to run",
        f"{t + 9} [trace     ]: Job asks for a TTL of {rng.choice([72000, 86400])} seconds",
        f"{t + 10} [state     ]: Job state transition to STARTED |=| procinfotime: {t + 10} site: alice::Made-Up::ARC started: {t + 10} node: {host} ",
        f"{t + 12} [state     ]: Job state transition from STARTED to RUNNING |=| procinfotime: {t + 12} site: ALICE::Made-Up::ARC started: {t + 12} spyurl: x node: {host} ",
        f"{t + 13} [proc      ]: Pinning job to CPUs 7,6,5",
    ]  # fmt: skip
    cpu = 0.0
    for n in range(1, rng.randrange(1, 60)):
        cpu += rng.uniform(0, 70)
        lines.append(f"{t + 12 + 60 * n} [proc      ]: 00:{n % 60:02d}:00 {60 * n} {rng.uniform(5, 130):.2f} 2.20 {cpu:.2f} {rng.uniform(1e2, 4e3):.2f} {rng.uniform(1e3, 9e3):.2f} 16 6 2095 289.11")
    if job.trouble == "infinite":
        lines = [line for line in lines if "[proc" not in line] + [f"{t + 14} [proc      ]: 00:01:00 60 {'9' * 60} 1 5.0 1 1 1 "]
    if job.trouble == "odd trace":
        lines += ["no time in front of this one", "  99999999999 [state ]: from the future", f"{t + 14} [proc      ]: 00:01:00 1 {'9' * 60} 1 {'9' * 60} 1 1 "]
    end = t + 4000
    lines.append(f"{end} [state     ]: Job state transition from RUNNING to SAVING |=| procinfotime: {end} site: ALICE::Made-Up::ARC error: ")
    if job.trouble != "no end":
        state = job.status if job.status in ("DONE", "DONE_WARN", "EXPIRED") else "ERROR_E"
        lines.append(f"{end + 30} [state     ]: Job state transition from SAVING to {state} |=| procinfotime: {end + 30} ")
    if job.trouble == "bare":
        lines = lines[-1:]
    if rng.random() < 0.1:
        rng.shuffle(lines)  # they do not always arrive in order
    return "\n".join(lines) + "\n"


def make(n: int, start: float, per_second: float, run: tuple[float, float], again_after: float = 60, troubles: dict[int, str] = TROUBLES) -> list[Job]:
    """`n` jobs, `per_second` of them starting every second, each running for a time in the range `run`."""
    rng = random.Random(1)
    jobs = []
    for i in range(n):
        begins = start + i / per_second
        ends = begins + rng.uniform(*run)
        status = rng.choices(["DONE", "ERROR_E", "ERROR_V", "EXPIRED", "KILLED", "DONE_WARN"], [94, 2, 1, 1, 1, 1])[0]
        # ids are given out when a job is submitted, so jobs do not start in their order
        job = Job(FIRST_ID + 3 * i + rng.choice([0, 0, 0, -30_000]), begins, ends, troubles.get(i % 1000, ""), status, int(begins) - 500, None, "")
        job.jdl = _jdl(rng, i, job.trouble)
        if job.trouble == "again":
            job.second_run = (ends + again_after, ends + again_after + run[0])
        job.trace = _trace(rng, job, int(begins) - 5000)
        jobs.append(job)
    assert len({j.id for j in jobs}) == n
    return jobs
