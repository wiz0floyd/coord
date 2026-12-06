"""Wake-ups: one named Windows event per waiting ticket; polling elsewhere."""
import sys
import time

IS_WIN = sys.platform == "win32"

if IS_WIN:
    import ctypes
    from ctypes import wintypes

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.CreateEventW.restype = wintypes.HANDLE
    k32.CreateEventW.argtypes = [wintypes.LPVOID, wintypes.BOOL, wintypes.BOOL, wintypes.LPCWSTR]
    k32.OpenEventW.restype = wintypes.HANDLE
    k32.OpenEventW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
    k32.SetEvent.argtypes = [wintypes.HANDLE]
    k32.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    k32.CloseHandle.argtypes = [wintypes.HANDLE]


def _name(db_id, ticket):
    return f"Local\\coord-{db_id}-{ticket}"


class Waiter:
    def __init__(self, db_id, ticket):
        self.h = k32.CreateEventW(None, False, False, _name(db_id, ticket)) if IS_WIN else None

    def wait(self, seconds):
        if self.h:
            k32.WaitForSingleObject(self.h, int(seconds * 1000))
        else:
            time.sleep(seconds)

    def close(self):
        if self.h:
            k32.CloseHandle(self.h)
            self.h = None


def signal(db_id, tickets):
    if not IS_WIN:
        return
    for t in tickets:
        h = k32.OpenEventW(0x0002, False, _name(db_id, t))  # EVENT_MODIFY_STATE
        if h:
            k32.SetEvent(h)
            k32.CloseHandle(h)
