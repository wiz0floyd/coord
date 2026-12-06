"""coord: fair, daemonless sharing of named resources between independent agent sessions."""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time

from . import notify, procs
from .store import Store

OK, USAGE, TIMEOUT, NOT_HOLDER, BAD_PID = 0, 1, 2, 3, 4
POLL_S = 2.0


def _block_until(store, ticket, check, timeout):
    """Sleep on this ticket's event until check() is truthy. False on timeout."""
    w = notify.Waiter(store.id, ticket)
    deadline = None if timeout is None else time.monotonic() + timeout
    try:
        while True:
            r = check()
            if r:
                return r
            if deadline is not None:
                left = deadline - time.monotonic()
                if left <= 0:
                    return False
                w.wait(min(POLL_S, left))
            else:
                w.wait(POLL_S)
    finally:
        w.close()


class PidGone(Exception):
    pass


def _acquire(store, res, pid, holder, note, lease, timeout, quiet=False):
    """Ticket id once held; None on timeout. Raises PidGone if the bound process is (or becomes) dead."""
    if pid and not procs.alive(pid):
        raise PidGone(pid)
    ticket = store.enqueue(res, pid, holder, note, lease)
    state = store.try_grant(ticket)
    if state == "waiting" and not quiet:
        _print_holders(store, res, prefix=f"coord: waiting for {res!r}; ")
    if state == "waiting":
        state = _block_until(store, ticket, lambda: (s := store.try_grant(ticket)) != "waiting" and (s or "gone"), timeout)
    if state == "held":
        return ticket
    store.remove(ticket)
    if state == "gone" or state is None:
        raise PidGone(pid)
    return None


def _print_holders(store, res, prefix=""):
    snap = store.snapshot(res)
    if snap:
        s = snap[0]
        who = ", ".join(f"#{h['ticket']} {h['holder'] or ''} pid={h['pid']} {h['note'] or ''}".strip() for h in s["held"])
        print(f"{prefix}held by: {who or '-'}; queue: {len(s['queue'])}", file=sys.stderr)


def _fmt_age(s):
    s = int(s)
    return f"{s // 3600}h{s % 3600 // 60:02d}m" if s >= 3600 else f"{s // 60}m{s % 60:02d}s"


def cmd_run(a, store):
    ticket = _acquire(store, a.resource, os.getpid(), a.holder, a.note or " ".join(a.command), a.lease, a.timeout)
    if ticket is None:
        print(f"coord: timed out waiting for {a.resource!r}", file=sys.stderr)
        return TIMEOUT
    cmd = [shutil.which(a.command[0]) or a.command[0], *a.command[1:]]
    try:
        return subprocess.call(cmd)
    except KeyboardInterrupt:
        return 130
    finally:
        store.remove(ticket)


def cmd_acquire(a, store):
    if a.pid is None and a.lease is None:
        print("coord: acquire needs --pid <process doing the work> or --lease <seconds>"
              " (or use `coord run RES -- CMD`)", file=sys.stderr)
        return USAGE
    pid = a.pid if a.pid is not None else procs.session_pid()
    ticket = _acquire(store, a.resource, pid, a.holder, a.note, a.lease, a.timeout)
    if ticket is None:
        print(f"coord: timed out waiting for {a.resource!r}", file=sys.stderr)
        return TIMEOUT
    print(ticket)
    return OK


def cmd_release(a, store):
    if a.target.isdigit():
        tickets = [int(a.target)]
    else:
        pid = a.pid if a.pid is not None else procs.session_pid()
        tickets = store.held_by(a.target, pid)
    released = [t for t in tickets if store.remove(t)]
    if not released:
        print(f"coord: nothing to release for {a.target!r}", file=sys.stderr)
        return NOT_HOLDER
    print(" ".join(map(str, released)))
    return OK


def cmd_wait(a, store):
    ticket = store.enqueue(a.resource, os.getpid(), note="wait", state="watching")
    try:
        ok = _block_until(store, ticket, lambda: store.is_free(a.resource), a.timeout)
    finally:
        store.remove(ticket)
    if not ok:
        print(f"coord: timed out waiting for {a.resource!r}", file=sys.stderr)
        return TIMEOUT
    print(f"{a.resource} available")
    if a.on_available:
        return subprocess.call(a.on_available, shell=True)
    return OK


def cmd_heartbeat(a, store):
    return OK if store.heartbeat(a.ticket) else NOT_HOLDER


def cmd_forget(a, store):
    return OK if store.remove(a.ticket) else NOT_HOLDER


def cmd_set_capacity(a, store):
    store.set_capacity(a.resource, a.n)
    return OK


def cmd_list(a, store):
    snap = store.snapshot(a.resource)
    if a.json:
        print(json.dumps([{**s, "queue_len": len(s["queue"]), "queue": None} if not a.full else s for s in snap], indent=1))
        return OK
    if not snap:
        print("no resources" if not a.resource else f"{a.resource}: free (never used)")
        return OK
    for s in snap:
        status = "FREE" if len(s["held"]) < s["capacity"] else "BUSY"
        print(f"{s['resource']}  {status}  {len(s['held'])}/{s['capacity']} held, {len(s['queue'])} queued")
        for h in s["held"]:
            stale = f"  [stale: {h['stale']}]" if h["stale"] else ""
            print(f"  held  #{h['ticket']:<5} {_fmt_age(h['age_s']):>7}  pid={h['pid']:<7} {h['holder'] or '-':<12} {h['note'] or ''}{stale}")
        if a.full:
            for i, q in enumerate(s["queue"], 1):
                stale = f"  [stale: {q['stale']}]" if q["stale"] else ""
                print(f"  wait{i:>2} #{q['ticket']:<5} {_fmt_age(q['age_s']):>7}  pid={q['pid']:<7} {q['holder'] or '-':<12} {q['note'] or ''}{stale}")
    return OK


def main(argv=None):
    p = argparse.ArgumentParser(prog="coord", description=__doc__)
    p.add_argument("--db", help="database path (default: $COORD_DB or %%LOCALAPPDATA%%/coord/coord.db)")
    sub = p.add_subparsers(dest="sub", required=True)

    def common(sp, holder=True):
        sp.add_argument("--timeout", type=float, help="give up after S seconds (exit 2)")
        if holder:
            sp.add_argument("--holder", help="label shown in list/status, e.g. session name")
            sp.add_argument("--note", help="what you are doing")
            sp.add_argument("--lease", type=float, help="auto-release after S seconds without heartbeat")

    sp = sub.add_parser("run", help="acquire RES, run CMD, release when it exits")
    sp.add_argument("resource"); common(sp)
    sp.set_defaults(fn=cmd_run)

    sp = sub.add_parser("acquire", help="block until RES is granted; prints ticket id")
    sp.add_argument("resource"); common(sp)
    sp.add_argument("--pid", type=int, help="process doing the work; the hold dies with it. "
                    "Required unless --lease is given (then the hold binds to the calling agent session)")
    sp.set_defaults(fn=cmd_acquire)

    sp = sub.add_parser("release", help="release a ticket id, or your held tickets on RES")
    sp.add_argument("target")
    sp.add_argument("--pid", type=int)
    sp.set_defaults(fn=cmd_release)

    sp = sub.add_parser("wait", help="block until RES is free without taking it")
    sp.add_argument("resource"); common(sp, holder=False)
    sp.add_argument("--on-available", help="shell command to run once free")
    sp.set_defaults(fn=cmd_wait)

    sp = sub.add_parser("heartbeat", help="extend a ticket's lease"); sp.add_argument("ticket", type=int)
    sp.set_defaults(fn=cmd_heartbeat)
    sp = sub.add_parser("forget", help="admin: drop any ticket"); sp.add_argument("ticket", type=int)
    sp.set_defaults(fn=cmd_forget)
    sp = sub.add_parser("set-capacity", help="admin: slots for RES"); sp.add_argument("resource"); sp.add_argument("n", type=int)
    sp.set_defaults(fn=cmd_set_capacity)

    for name, full in (("list", False), ("status", True)):
        sp = sub.add_parser(name, help="read-only: who holds what" + (" plus full queue" if full else " (check before queuing)"))
        sp.add_argument("resource", nargs="?")
        sp.add_argument("--json", action="store_true")
        sp.set_defaults(fn=cmd_list, full=full)

    argv = list(sys.argv[1:] if argv is None else argv)
    command = []
    if "--" in argv:  # everything after the first -- is the wrapped command, verbatim
        i = argv.index("--")
        argv, command = argv[:i], argv[i + 1:]
    a = p.parse_args(argv)
    if a.sub == "run":
        a.command = command
        if not a.command:
            p.error("run needs a command: coord run RES [options] -- CMD ...")
    store = Store(a.db)
    try:
        return a.fn(a, store)
    except PidGone as e:
        print(f"coord: process {e.args[0]} is not running (in Git Bash use $(cat /proc/$!/winpid), not $!)",
              file=sys.stderr)
        return BAD_PID


if __name__ == "__main__":
    sys.exit(main())
