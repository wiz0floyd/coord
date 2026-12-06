import json
import os
import subprocess
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SLEEPER = [sys.executable, "-c", "import time; time.sleep(60)"]


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "coord.db")


def coord(db, *args, timeout=30):
    env = {**os.environ, "COORD_DB": db, "PYTHONPATH": ROOT}
    return subprocess.run([sys.executable, "-m", "coord", *args], capture_output=True, text=True,
                          env=env, timeout=timeout)


def spawn(db, *args):
    env = {**os.environ, "COORD_DB": db, "PYTHONPATH": ROOT}
    return subprocess.Popen([sys.executable, "-m", "coord", *args], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, env=env)


def snap(db, res):
    out = json.loads(coord(db, "status", res, "--json").stdout)
    return out[0] if out else {"held": [], "queue": []}


def wait_for(pred, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.05)
    return False


@pytest.fixture
def holder():
    procs = []

    def make():
        p = subprocess.Popen(SLEEPER)
        procs.append(p)
        return p
    yield make
    for p in procs:
        p.kill()


def test_acquire_release_and_list(db, holder):
    h = holder()
    r = coord(db, "acquire", "gpu", "--pid", str(h.pid), "--holder", "bench", "--note", "llama-bench")
    assert r.returncode == 0, r.stderr
    t = r.stdout.strip()
    s = snap(db, "gpu")
    assert [x["pid"] for x in s["held"]] == [h.pid] and s["held"][0]["note"] == "llama-bench"
    text = coord(db, "list").stdout
    assert "gpu  BUSY" in text and "bench" in text and f"pid={h.pid}" in text
    # list is read-only: creates no ticket
    assert len(snap(db, "gpu")["held"]) == 1 and snap(db, "gpu")["queue"] == []
    assert coord(db, "release", t).returncode == 0
    assert snap(db, "gpu")["held"] == []
    assert "gpu  FREE" in coord(db, "list", "gpu").stdout


def test_fifo_order(db, holder):
    h = holder()
    t0 = coord(db, "acquire", "gpu", "--pid", str(h.pid)).stdout.strip()
    waiters = []
    for i in range(3):
        waiters.append(spawn(db, "acquire", "gpu", "--pid", str(holder().pid), "--note", f"w{i}"))
        assert wait_for(lambda: len(snap(db, "gpu")["queue"]) == i + 1)
    assert [q["note"] for q in snap(db, "gpu")["queue"]] == ["w0", "w1", "w2"]
    prev = t0
    for i, w in enumerate(waiters):
        coord(db, "release", prev)
        out, _ = w.communicate(timeout=10)
        assert w.returncode == 0
        prev = out.strip()
        assert snap(db, "gpu")["held"][0]["note"] == f"w{i}"
        for later in waiters[i + 1:]:
            assert later.poll() is None


def test_capacity_pool(db, holder):
    coord(db, "set-capacity", "build", "2")
    assert coord(db, "acquire", "build", "--pid", str(holder().pid)).returncode == 0
    assert coord(db, "acquire", "build", "--pid", str(holder().pid)).returncode == 0
    r = coord(db, "acquire", "build", "--pid", str(holder().pid), "--timeout", "0.5")
    assert r.returncode == 2
    assert snap(db, "build")["queue"] == []  # timed-out ticket removed


def test_release_wakes_waiter_fast(db, holder):
    t = coord(db, "acquire", "api", "--pid", str(holder().pid)).stdout.strip()
    w = spawn(db, "acquire", "api", "--pid", str(holder().pid))
    assert wait_for(lambda: len(snap(db, "api")["queue"]) == 1)
    time.sleep(0.3)
    t_rel = time.monotonic()
    coord(db, "release", t)
    w.communicate(timeout=10)
    assert w.returncode == 0
    elapsed = time.monotonic() - t_rel
    assert elapsed < 1.0, elapsed


def test_dead_holder_reaped(db, holder):
    h = holder()
    coord(db, "acquire", "gpu", "--pid", str(h.pid))
    w = spawn(db, "acquire", "gpu", "--pid", str(holder().pid))
    assert wait_for(lambda: len(snap(db, "gpu")["queue"]) == 1)
    h.kill(); h.wait()
    assert "process gone" in coord(db, "list").stdout
    w.communicate(timeout=10)
    assert w.returncode == 0


def test_acquire_requires_pid_or_lease(db):
    r = coord(db, "acquire", "gpu")
    assert r.returncode == 1 and "--pid" in r.stderr
    assert snap(db, "gpu")["held"] == [] and snap(db, "gpu")["queue"] == []
    r = coord(db, "acquire", "gpu", "--lease", "60")  # session-bound + lease is allowed
    assert r.returncode == 0, r.stderr
    coord(db, "release", r.stdout.strip())


def test_acquire_dead_pid_fails_fast(db, holder):
    h = holder(); h.kill(); h.wait()
    t = time.monotonic()
    r = coord(db, "acquire", "gpu", "--pid", str(h.pid), "--timeout", "10")
    assert r.returncode == 4 and time.monotonic() - t < 5, r.stderr
    assert snap(db, "gpu")["held"] == [] and snap(db, "gpu")["queue"] == []


def test_waiter_pid_dies_while_queued(db, holder):
    coord(db, "acquire", "gpu", "--pid", str(holder().pid))
    wp = holder()
    w = spawn(db, "acquire", "gpu", "--pid", str(wp.pid))
    assert wait_for(lambda: len(snap(db, "gpu")["queue"]) == 1)
    wp.kill(); wp.wait()
    w.communicate(timeout=10)
    assert w.returncode == 4


def test_lease_expiry(db, holder):
    coord(db, "acquire", "port", "--pid", str(holder().pid), "--lease", "1")
    r = coord(db, "acquire", "port", "--pid", str(holder().pid), "--timeout", "8")
    assert r.returncode == 0


def test_run_releases_on_failure(db):
    r = coord(db, "run", "x", "--", sys.executable, "-c", "import sys; sys.exit(7)")
    assert r.returncode == 7
    assert snap(db, "x")["held"] == []


def test_run_resolves_bare_command_name(db):
    r = coord(db, "run", "x", "--holder", "h", "--note", "n", "--", "python", "-c", "print('ran')")
    assert r.returncode == 0 and "ran" in r.stdout, r.stderr


def test_wait_does_not_take(db, holder):
    t = coord(db, "acquire", "gpu", "--pid", str(holder().pid)).stdout.strip()
    w = spawn(db, "wait", "gpu")
    time.sleep(0.5)
    assert w.poll() is None
    coord(db, "release", t)
    out, _ = w.communicate(timeout=5)
    assert w.returncode == 0 and "available" in out
    assert snap(db, "gpu")["held"] == []


def test_wait_timeout(db, holder):
    coord(db, "acquire", "gpu", "--pid", str(holder().pid))
    assert coord(db, "wait", "gpu", "--timeout", "0.3").returncode == 2
