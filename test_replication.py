"""Replication tests: spawn a real leader and follower and check they converge.

Run:   pip install pytest requests
       pytest -v test_replication.py

Each test starts real uvicorn processes (ROLE / WAL_PATH / LEADER_URL env vars),
so these exercise the same code path you run by hand in two terminals.
"""
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
import requests

REPO = Path(__file__).parent


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(predicate, timeout=5.0, interval=0.05) -> bool:
    """Poll until predicate() is truthy. Network errors count as 'not yet'."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if predicate():
                return True
        except requests.RequestException:
            pass
        time.sleep(interval)
    return False


class Node:
    def __init__(self, name, role, wal_path, port, out_path, leader_url=None, extra_env=None):
        self.name, self.role, self.port = name, role, port
        self.wal_path, self.out_path = Path(wal_path), Path(out_path)
        self.leader_url = leader_url
        self.extra_env = extra_env or {}
        self.proc = None

    @property
    def url(self):
        return f"http://127.0.0.1:{self.port}"

    def start(self):
        env = {**os.environ, "ROLE": self.role, "WAL_PATH": str(self.wal_path), **self.extra_env}
        if self.leader_url:
            env["LEADER_URL"] = self.leader_url
        out = open(self.out_path, "ab")  # server output lands here; printed if a test fails
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "apis:app",
             "--port", str(self.port), "--log-level", "warning"],
            cwd=REPO, env=env, stdout=out, stderr=subprocess.STDOUT,
        )
        assert wait_for(lambda: requests.get(self.url + "/", timeout=0.5).ok, timeout=10), \
            f"{self.name} did not start:\n{self.out_path.read_text()}"
        return self

    def kill9(self):
        if self.proc and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait()

    # --- tiny client helpers ---
    def put(self, key, value):
        return requests.put(f"{self.url}/kv/{key}", json={"value": value}, timeout=5)

    def delete(self, key):
        return requests.delete(f"{self.url}/kv/{key}", timeout=5)

    def get(self, key):
        """Return the value, or None if the key is missing (404)."""
        r = requests.get(f"{self.url}/kv/{key}", timeout=5)
        return r.json() if r.status_code == 200 else None

    def wal_bytes(self):
        return self.wal_path.read_bytes()


@pytest.fixture
def make_node(tmp_path):
    """Factory fixture: make_node('leader') / make_node('follower', leader=...)."""
    nodes = []

    def _make(role, name=None, leader=None, port=None, wal=None, extra_env=None):
        name = name or role
        node = Node(
            name=name, role=role,
            wal_path=wal or tmp_path / f"{name}.log",
            port=port or free_port(),
            out_path=tmp_path / f"{name}.out",
            leader_url=leader.url if leader else None,
            extra_env=extra_env,
        )
        nodes.append(node)
        return node

    yield _make
    for n in nodes:
        n.kill9()


def logs_match(a: Node, b: Node, timeout=5.0) -> bool:
    return wait_for(lambda: a.wal_bytes() == b.wal_bytes(), timeout=timeout)


# ---------------------------------------------------------------- tests

def test_follower_catches_up_on_existing_history(make_node):
    leader = make_node("leader").start()
    for i in range(10):
        assert leader.put(f"k{i}", f"v{i}").status_code == 200

    follower = make_node("follower", leader=leader).start()   # starts from an empty log

    assert wait_for(lambda: follower.get("k9") == "v9"), "follower never caught up"
    assert all(follower.get(f"k{i}") == f"v{i}" for i in range(10))
    assert logs_match(leader, follower)


def test_live_write_replicates(make_node):
    leader = make_node("leader").start()
    follower = make_node("follower", leader=leader).start()

    assert leader.put("live", "1").status_code == 200
    assert wait_for(lambda: follower.get("live") == "1")

    assert leader.put("live", "2").status_code == 200          # overwrite
    assert wait_for(lambda: follower.get("live") == "2")
    assert logs_match(leader, follower)


def test_delete_replicates(make_node):
    leader = make_node("leader").start()
    follower = make_node("follower", leader=leader).start()

    leader.put("gone", "x")
    assert wait_for(lambda: follower.get("gone") == "x")

    assert leader.delete("gone").status_code == 200
    assert wait_for(lambda: follower.get("gone") is None)
    assert leader.delete("gone").status_code == 404            # already deleted
    assert logs_match(leader, follower)


def test_follower_rejects_writes(make_node):
    leader = make_node("leader").start()
    follower = make_node("follower", leader=leader).start()

    assert follower.put("x", "1").status_code == 403
    assert follower.delete("x").status_code == 403
    assert leader.get("x") is None and follower.get("x") is None


def test_follower_restart_catches_up_without_duplicates(make_node):
    leader = make_node("leader").start()
    follower = make_node("follower", leader=leader).start()
    for i in range(5):
        leader.put(f"a{i}", str(i))
    assert wait_for(lambda: follower.get("a4") == "4")

    follower.kill9()                                           # crash the follower
    for i in range(5):
        leader.put(f"b{i}", str(i))                            # writes it misses

    follower.start()                                           # same log file, same port
    assert wait_for(lambda: follower.get("b4") == "4"), "did not catch up after restart"
    assert all(follower.get(f"a{i}") == str(i) for i in range(5))
    assert logs_match(leader, follower)                        # identical => no gaps, no dupes


def test_follower_survives_leader_restart(make_node):
    leader = make_node("leader").start()
    follower = make_node("follower", leader=leader).start()
    leader.put("before", "1")
    assert wait_for(lambda: follower.get("before") == "1")

    leader.kill9()                                             # leader crashes (kill -9)
    time.sleep(0.5)                                            # follower polls a dead leader
    leader.start()                                             # recovers from its WAL
    assert leader.get("before") == "1"                         # leader did not lose it

    leader.put("after", "2")
    assert wait_for(lambda: follower.get("after") == "2"), "follower stopped replicating"
    assert logs_match(leader, follower)
