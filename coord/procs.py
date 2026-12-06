"""Process liveness and ancestry, stdlib only (ctypes on Windows)."""
import os
import sys

IS_WIN = sys.platform == "win32"

if IS_WIN:
    import ctypes
    from ctypes import wintypes

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.OpenProcess.restype = wintypes.HANDLE
    k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    k32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    k32.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(ctypes.c_ulonglong)] * 4
    k32.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
    k32.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]

    class PROCESSENTRY32W(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ProcessID", wintypes.DWORD),
            ("th32DefaultHeapID", ctypes.c_size_t),
            ("th32ModuleID", wintypes.DWORD),
            ("cntThreads", wintypes.DWORD),
            ("th32ParentProcessID", wintypes.DWORD),
            ("pcPriClassBase", ctypes.c_long),
            ("dwFlags", wintypes.DWORD),
            ("szExeFile", ctypes.c_wchar * 260),
        ]

    k32.Process32FirstW.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESSENTRY32W)]
    k32.Process32NextW.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESSENTRY32W)]
    _QUERY = 0x1000  # PROCESS_QUERY_LIMITED_INFORMATION
    _STILL_ACTIVE = 259


def start_time(pid):
    """Opaque process start stamp (guards against PID reuse); None if unknown."""
    if IS_WIN:
        h = k32.OpenProcess(_QUERY, False, pid)
        if not h:
            return None
        try:
            c, e, k, u = (ctypes.c_ulonglong() for _ in range(4))
            if k32.GetProcessTimes(h, ctypes.byref(c), ctypes.byref(e), ctypes.byref(k), ctypes.byref(u)):
                return int(c.value)
            return None
        finally:
            k32.CloseHandle(h)
    try:
        with open(f"/proc/{pid}/stat") as f:
            return int(f.read().rsplit(")", 1)[1].split()[19])
    except OSError:
        return None


def alive(pid, started=None):
    if not pid:
        return True
    if IS_WIN:
        h = k32.OpenProcess(_QUERY, False, pid)
        if not h:
            return ctypes.get_last_error() == 5  # access denied => exists
        try:
            code = wintypes.DWORD()
            if not k32.GetExitCodeProcess(h, ctypes.byref(code)) or code.value != _STILL_ACTIVE:
                return False
        finally:
            k32.CloseHandle(h)
    else:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            pass
    if started is not None:
        now = start_time(pid)
        if now is not None and now != started:
            return False
    return True


def _table():
    """pid -> (ppid, lowercase exe name)."""
    out = {}
    if IS_WIN:
        snap = k32.CreateToolhelp32Snapshot(2, 0)
        if not snap or snap == wintypes.HANDLE(-1).value:
            return out
        try:
            e = PROCESSENTRY32W()
            e.dwSize = ctypes.sizeof(e)
            ok = k32.Process32FirstW(snap, ctypes.byref(e))
            while ok:
                out[e.th32ProcessID] = (e.th32ParentProcessID, e.szExeFile.lower())
                ok = k32.Process32NextW(snap, ctypes.byref(e))
        finally:
            k32.CloseHandle(snap)
    else:
        for d in os.listdir("/proc"):
            if d.isdigit():
                try:
                    with open(f"/proc/{d}/stat") as f:
                        s = f.read()
                    name = s[s.index("(") + 1 : s.rindex(")")].lower()
                    out[int(d)] = (int(s.rsplit(")", 1)[1].split()[1]), name)
                except (OSError, ValueError):
                    pass
    return out


# Short-lived wrappers between an agent and coord: skip them to find the session.
TRANSIENT = {
    "coord.exe", "coord", "python.exe", "python3.exe", "pythonw.exe", "py.exe", "python", "python3",
    "bash.exe", "bash", "sh.exe", "sh", "zsh", "dash", "cmd.exe", "pwsh.exe", "powershell.exe",
    "conhost.exe", "env", "timeout.exe", "uv.exe", "uv",
}


def session_pid():
    """Nearest ancestor that is not a shell/python/launcher, e.g. the agent process."""
    table = _table()
    pid = os.getpid()
    seen = set()
    while pid in table and pid not in seen:
        seen.add(pid)
        ppid, _ = table[pid]
        if ppid not in table:
            return pid if pid != os.getpid() else ppid
        if table[ppid][1] not in TRANSIENT:
            return ppid
        pid = ppid
    return os.getppid()
