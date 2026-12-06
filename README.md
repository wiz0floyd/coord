# coord

Fair, daemonless sharing of named resources (gpu, llama-swap, a port, a build dir, an API quota…) between independent agent sessions. No coordinator agent: every `coord` call is a short SQLite transaction in `%LOCALAPPDATA%\coord\coord.db` (override with `COORD_DB` or `--db`).

```
coord list [RES]                       # who holds what, before you queue (read-only)
coord status [RES]                     # same plus the full FIFO queue
coord run RES [--holder H] [--note N] [--timeout S] -- CMD ...   # acquire, run, release
coord acquire RES (--pid P | --lease S) [--timeout S]          # block, print ticket id
coord release TICKET|RES               # RES = your session's held tickets on RES
coord wait RES [--timeout S] [--on-available CMD]               # block until free, don't take it
coord heartbeat TICKET | forget TICKET | set-capacity RES N
```
Exit codes: 0 ok, 1 usage error (acquire needs --pid or --lease), 2 timeout, 3 nothing to release / no such ticket, 4 the `--pid` process is not running (in Git Bash, `$!` is not a Windows PID: use `$(cat /proc/$!/winpid)`).

Bind holds to the process doing the work: prefer `coord run`, and for servers use `coord acquire RES --pid <server pid>`. `acquire` refuses to run without `--pid` or `--lease`. With only `--lease`, the hold binds to the agent session and also expires when the lease does.

- **Fair**: strict FIFO per resource; `set-capacity` makes a pool of N slots.
- **Notify**: each waiter sleeps on its own named Windows event; releases signal it (sub-second wake), 2 s poll fallback.
- **Crash-safe**: tickets bind to a pid (+ start time, so PID reuse is not mistaken for life). Dead holders are reaped on every call. `run` binds to itself; `acquire` binds to the nearest ancestor that is not a shell/python/launcher, i.e. the agent session (claude.exe), so a hold outlives the Bash call and dies with the session. `--lease` adds time-based expiry.
- Only cooperating processes are coordinated: anything that uses the resource without `coord` is invisible.

Agents waiting in the background: `coord wait gpu` with `run_in_background`, and the harness re-invokes the session when it exits.

Tests: `python -m pytest tests`.
