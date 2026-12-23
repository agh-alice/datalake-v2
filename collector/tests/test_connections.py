"""One connection at its worst moments: java/Connections.java."""

from __future__ import annotations

import socket
import subprocess
import time

import pytest
import rig


@pytest.fixture()
def run(image, key, tmp_path):
    started = []

    def start(name, port, faster=1):
        process = image.java("Connections", name, tmp_path, port, options=[f"-Dfetcher.faster={faster}", *key.options], env=key.env, stdin=subprocess.PIPE, text=True)
        started.append(process)
        process.stdin.write(rig.PASSPHRASE + "\n")
        process.stdin.close()
        return process

    yield start
    for process in started:
        process.kill()
        process.wait()


def test_nothing_leaves_after_the_lease(image, key, run, tmp_path):
    stub = rig.Stub(image, key, [], tmp_path)
    assert run("nothingLeavesAfterTheLease", stub.port).wait(30) == 0
    assert [r.kind for r in stub.requests()] == ["connect", "GetJDL", "connect", "StandsStill"], "asked once, over a new connection"


def test_a_question_that_has_just_begun_is_not_cut_off(image, key, run, tmp_path):
    stub = rig.Stub(image, key, [], tmp_path)
    stub.tell("delay 400")
    assert run("aQuestionThatHasJustBegunIsNotCutOff", stub.port, 40).wait(50) == 0


def test_the_end_of_the_lease_is_not_held_against_cern(image, key, run, tmp_path):
    stub = rig.Stub(image, key, [], tmp_path)
    assert run("theEndOfTheLeaseIsNotHeldAgainstCern", stub.port, 0.1).wait(30) == 0


class Door(rig.SlowRoad):
    """A way to the server. While it is `busy`, packets that ask for a connection get lost, and are sent again after a second."""

    def __init__(self, server):
        self.busy = False
        super().__init__(server, 0)
        self.door.listen(0)

    def close(self):
        self.busy = True
        # _accept takes the first and waits; the second fills the queue
        self.fillers = [socket.create_connection(("127.0.0.1", self.port)) for _ in range(2)]

    def open(self):
        for s in self.fillers:
            s.close()
        self.busy = False

    def _accept(self):
        while True:
            client, address = self.door.accept()
            while self.busy:
                time.sleep(0.01)
            client.setblocking(False)
            try:
                if client.recv(1, socket.MSG_PEEK) == b"":
                    continue  # one of those that kept it busy
            except BlockingIOError:
                pass
            client.setblocking(True)
            return client, address


def test_the_limit_holds_when_a_connection_takes_long(image, key, run, tmp_path):
    """Its request leaves in one second and arrives in the next, and there it must not be one too many."""
    stub = rig.Stub(image, key, [], tmp_path)
    door = Door(stub)
    run("oneAsksWhileTheOtherConnects", door.port)
    rig.wait_for(lambda: len(stub.requests()) >= 4, 20)
    begin = time.time()  # not before: the stub notes its first question late, because it has to load its classes
    door.close()
    (tmp_path / "go").touch()
    time.sleep(0.6)
    door.open()
    rig.wait_for((tmp_path / "done").exists, 20)
    time.sleep(1.5)
    requests = [r for r in stub.requests() if r.at >= begin]
    (connected,) = [r.at for r in requests if r.kind == "connect"]
    assert connected - begin > 0.9, "it did not take long"
    assert len(requests) > 5
    assert rig.busiest([r.at for r in requests]) <= 5, "a quarter of 20 at first"
