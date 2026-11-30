"""Start subprocesses in an owned Windows job or POSIX process group."""

from __future__ import annotations

import ctypes
from dataclasses import dataclass
import os
import signal
import subprocess
import threading
import time
import weakref


JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
_BASIC_AND_IO_ACCOUNTING = 8
_EXTENDED_LIMIT = 9
_CREATE_SUSPENDED = 0x00000004
_WINDOWS = os.name == "nt"


class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", ctypes.c_uint32),
        ("MinimumWorkingSetSize", ctypes.c_uint64),
        ("MaximumWorkingSetSize", ctypes.c_uint64),
        ("ActiveProcessLimit", ctypes.c_uint32),
        ("Affinity", ctypes.c_uint64),
        ("PriorityClass", ctypes.c_uint32),
        ("SchedulingClass", ctypes.c_uint32),
    ]


class IO_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("ReadOperationCount", ctypes.c_uint64),
        ("WriteOperationCount", ctypes.c_uint64),
        ("OtherOperationCount", ctypes.c_uint64),
        ("ReadTransferCount", ctypes.c_uint64),
        ("WriteTransferCount", ctypes.c_uint64),
        ("OtherTransferCount", ctypes.c_uint64),
    ]


class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
        ("IoInfo", IO_COUNTERS),
        ("ProcessMemoryLimit", ctypes.c_uint64),
        ("JobMemoryLimit", ctypes.c_uint64),
        ("PeakProcessMemoryUsed", ctypes.c_uint64),
        ("PeakJobMemoryUsed", ctypes.c_uint64),
    ]


class JOBOBJECT_BASIC_ACCOUNTING_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("TotalUserTime", ctypes.c_int64),
        ("TotalKernelTime", ctypes.c_int64),
        ("ThisPeriodTotalUserTime", ctypes.c_int64),
        ("ThisPeriodTotalKernelTime", ctypes.c_int64),
        ("TotalPageFaultCount", ctypes.c_uint32),
        ("TotalProcesses", ctypes.c_uint32),
        ("ActiveProcesses", ctypes.c_uint32),
        ("TotalTerminatedProcesses", ctypes.c_uint32),
    ]


class JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicInfo", JOBOBJECT_BASIC_ACCOUNTING_INFORMATION),
        ("IoInfo", IO_COUNTERS),
    ]


assert ctypes.sizeof(JOBOBJECT_BASIC_LIMIT_INFORMATION) == 64
assert ctypes.sizeof(IO_COUNTERS) == 48
assert ctypes.sizeof(JOBOBJECT_EXTENDED_LIMIT_INFORMATION) == 144
assert ctypes.sizeof(JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION) == 96


if _WINDOWS:
    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _ntdll = ctypes.WinDLL("ntdll")
    _handle = ctypes.c_void_p
    _dword = ctypes.c_uint32
    _bool = ctypes.c_int32

    _kernel32.CreateJobObjectW.argtypes = [ctypes.c_void_p, ctypes.c_wchar_p]
    _kernel32.CreateJobObjectW.restype = _handle
    _kernel32.SetInformationJobObject.argtypes = [_handle, ctypes.c_int, ctypes.c_void_p, _dword]
    _kernel32.SetInformationJobObject.restype = _bool
    _kernel32.AssignProcessToJobObject.argtypes = [_handle, _handle]
    _kernel32.AssignProcessToJobObject.restype = _bool
    _kernel32.QueryInformationJobObject.argtypes = [
        _handle, ctypes.c_int, ctypes.c_void_p, _dword, ctypes.POINTER(_dword),
    ]
    _kernel32.QueryInformationJobObject.restype = _bool
    _kernel32.TerminateJobObject.argtypes = [_handle, _dword]
    _kernel32.TerminateJobObject.restype = _bool
    _kernel32.CloseHandle.argtypes = [_handle]
    _kernel32.CloseHandle.restype = _bool
    _ntdll.NtResumeProcess.argtypes = [_handle]
    _ntdll.NtResumeProcess.restype = ctypes.c_int32


@dataclass(frozen=True, slots=True)
class JobActivitySample:
    """Activity across the job, including cumulative CPU time and transferred bytes."""

    active_processes: int
    user_time_100ns: int = 0
    kernel_time_100ns: int = 0
    read_bytes: int = 0
    write_bytes: int = 0
    other_bytes: int = 0

    @property
    def cpu_time_100ns(self) -> int:
        return self.user_time_100ns + self.kernel_time_100ns


def _create_job() -> int | None:
    # Default security attributes give us a non-inheritable handle.
    job = _kernel32.CreateJobObjectW(None, None)
    if not job:
        return None

    limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    if not _kernel32.SetInformationJobObject(
        job, _EXTENDED_LIMIT, ctypes.byref(limits), ctypes.sizeof(limits)
    ):
        error = ctypes.WinError(ctypes.get_last_error())
        _kernel32.CloseHandle(job)
        raise error
    return job


class ManagedSubprocess(subprocess.Popen):
    """Popen with piped stdio and explicit tree-wide shutdown via kill_tree()."""

    def __init__(self, args, cwd, env, text=True, encoding="utf-8"):
        self._tree_lock = threading.Lock()
        self._job = None
        self._close_job = None
        self._final_activity = None
        if _WINDOWS:
            if ctypes.sizeof(ctypes.c_void_p) != 8:
                raise RuntimeError("ManagedSubprocess requires 64-bit Python on Windows")
            self._job = _create_job()
            if self._job is not None:
                self._close_job = weakref.finalize(self, _kernel32.CloseHandle, self._job)

        try:
            super().__init__(
                args,
                cwd=cwd,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=text,
                encoding=encoding if text else None,
                creationflags=(_CREATE_SUSPENDED | subprocess.CREATE_NO_WINDOW) if _WINDOWS else 0,
                start_new_session=not _WINDOWS,
            )
            if _WINDOWS:
                self._assign_and_resume()
        except BaseException:
            try:
                if getattr(self, "pid", None) is not None:
                    self.kill()
                    with self:
                        pass
            finally:
                if self._close_job is not None:
                    self._close_job()
            raise

    def _assign_and_resume(self) -> None:
        # Popen retains the CreateProcess handle even though it closes the thread handle.
        process = int(self._handle)
        if self._job is not None and not _kernel32.AssignProcessToJobObject(self._job, process):
            raise ctypes.WinError(ctypes.get_last_error())
        status = _ntdll.NtResumeProcess(process)
        if status < 0:
            raise OSError(f"NtResumeProcess failed with NTSTATUS 0x{status & 0xFFFFFFFF:08X}")

    def sample_activity(self) -> JobActivitySample:
        """Query the job. Fallbacks report presence only, without CPU or I/O counters."""
        with self._tree_lock:
            return self._sample_activity()

    def _sample_activity(self) -> JobActivitySample:
        if self._final_activity is not None:
            return self._final_activity
        if self._job is None:
            self.poll()
            if _WINDOWS:
                return JobActivitySample(int(self.returncode is None))
            try:
                os.killpg(self.pid, 0)
            except ProcessLookupError:
                return JobActivitySample(0)
            return JobActivitySample(1)

        accounting = JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION()
        if not _kernel32.QueryInformationJobObject(
            self._job, _BASIC_AND_IO_ACCOUNTING,
            ctypes.byref(accounting), ctypes.sizeof(accounting), None,
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        return JobActivitySample(
            accounting.BasicInfo.ActiveProcesses,
            accounting.BasicInfo.TotalUserTime,
            accounting.BasicInfo.TotalKernelTime,
            accounting.IoInfo.ReadTransferCount,
            accounting.IoInfo.WriteTransferCount,
            accounting.IoInfo.OtherTransferCount,
        )

    def kill_tree(self, wait_drain_sec: float = 3.0) -> int:
        """Terminate the tree and return the last observed number of active processes."""
        with self._tree_lock:
            if self._final_activity is not None:
                return self._final_activity.active_processes

            try:
                if self._job is not None:
                    if not _kernel32.TerminateJobObject(self._job, 1):
                        raise ctypes.WinError(ctypes.get_last_error())
                elif _WINDOWS and self.poll() is None:
                    try:
                        subprocess.run(
                            ["taskkill", "/PID", str(self.pid), "/T", "/F"],
                            stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                            creationflags=subprocess.CREATE_NO_WINDOW,
                            timeout=10,
                        )
                    finally:
                        # Also handles a missing taskkill or a terminated taskkill process.
                        self.kill()
                elif not _WINDOWS:
                    try:
                        os.killpg(self.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

                deadline = time.monotonic() + max(0.0, wait_drain_sec)
                sample = self._sample_activity()
                while sample.active_processes and time.monotonic() < deadline:
                    time.sleep(min(0.02, max(0.0, deadline - time.monotonic())))
                    sample = self._sample_activity()
                self.poll()
                if self._job is not None or sample.active_processes == 0:
                    self._final_activity = sample
                return sample.active_processes
            finally:
                if self._job is not None:
                    self._close_job()
                    self._job = None
