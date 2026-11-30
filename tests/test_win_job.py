import ctypes
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

from codexmcp.win_job import (
    IO_COUNTERS,
    JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION,
    JOBOBJECT_BASIC_LIMIT_INFORMATION,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    ManagedSubprocess,
)


_WINDOWS = os.name == "nt"
_SPAWN_DESCENDANT = """
import pathlib
import subprocess
import sys
import time

ready = pathlib.Path(sys.argv[1])
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])
pending = ready.with_suffix('.tmp')
pending.write_text(f'{child.pid}', encoding='ascii')
pending.replace(ready)
time.sleep(30)
"""


def _descendant_command(ready):
    return [sys.executable, "-c", _SPAWN_DESCENDANT, str(ready)]


def _read_pids(ready):
    deadline = time.monotonic() + 10
    while not ready.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    return [int(pid) for pid in ready.read_text(encoding="ascii").split()]


@pytest.fixture
def windows_process_handles():
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int32, ctypes.c_uint32]
    kernel32.OpenProcess.restype = ctypes.c_void_p
    kernel32.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    kernel32.WaitForSingleObject.restype = ctypes.c_uint32
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    kernel32.CloseHandle.restype = ctypes.c_int32
    handles = []

    def open_process(pid):
        handle = kernel32.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
        if not handle:
            raise ctypes.WinError(ctypes.get_last_error())
        handles.append(handle)
        return lambda timeout_ms: kernel32.WaitForSingleObject(handle, timeout_ms)

    try:
        yield open_process
    finally:
        for handle in handles:
            kernel32.CloseHandle(handle)


@pytest.mark.parametrize(
    ("structure", "size"),
    [
        (JOBOBJECT_BASIC_LIMIT_INFORMATION, 64),
        (IO_COUNTERS, 48),
        (JOBOBJECT_EXTENDED_LIMIT_INFORMATION, 144),
        (JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION, 96),
    ],
)
def test_win_job_structure_sizes(structure, size):
    assert ctypes.sizeof(structure) == size


@pytest.mark.skipif(not _WINDOWS, reason="Windows Job Object accounting and process handles")
def test_kill_tree_drains_job_and_terminates_descendant(tmp_path, windows_process_handles):
    ready = tmp_path / "descendant.pid"
    with ManagedSubprocess(_descendant_command(ready), cwd=tmp_path, env=None) as process:
        try:
            (descendant_pid,) = _read_pids(ready)
            wait_for_descendant = windows_process_handles(descendant_pid)
            assert wait_for_descendant(0) == 0x102  # WAIT_TIMEOUT

            sample = process.sample_activity()
            assert sample.active_processes >= 2
            assert sample.cpu_time_100ns >= 0
            assert sample.write_bytes > 0

            assert process.kill_tree() == 0
            assert process.sample_activity().active_processes == 0
            assert wait_for_descendant(5000) == 0  # WAIT_OBJECT_0
        finally:
            process.kill_tree()


@pytest.mark.skipif(not _WINDOWS, reason="Windows KILL_ON_JOB_CLOSE semantics")
def test_owner_crash_closes_job_and_terminates_tree(tmp_path, windows_process_handles):
    descendant_ready = tmp_path / "descendant.pid"
    owner_ready = tmp_path / "owner.pid"
    helper_code = """
import os
from pathlib import Path
import sys
from codexmcp.win_job import ManagedSubprocess

ready = Path(sys.argv[1])
process = ManagedSubprocess(sys.argv[2:], cwd=None, env=None)
pending = ready.with_suffix('.tmp')
pending.write_text(f'{process.pid}', encoding='ascii')
pending.replace(ready)
if sys.stdin.buffer.read(1) == b'x':
    os._exit(1)
process.kill_tree()
"""
    env = os.environ.copy()
    src = str(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [src, env.get("PYTHONPATH")]))
    args = [sys.executable, "-c", helper_code, str(owner_ready), *_descendant_command(descendant_ready)]
    with subprocess.Popen(args, cwd=tmp_path, env=env, stdin=subprocess.PIPE) as helper:
        try:
            (root_pid,) = _read_pids(owner_ready)
            (descendant_pid,) = _read_pids(descendant_ready)
            wait_for_root = windows_process_handles(root_pid)
            wait_for_descendant = windows_process_handles(descendant_pid)
            assert wait_for_root(0) == wait_for_descendant(0) == 0x102

            helper.stdin.write(b"x")
            helper.stdin.flush()
            assert helper.wait(timeout=10) == 1
            assert wait_for_root(5000) == wait_for_descendant(5000) == 0
        finally:
            if helper.poll() is None:
                helper.kill()


@pytest.mark.skipif(_WINDOWS, reason="POSIX process group fallback")
def test_posix_managed_subprocess_uses_new_session(tmp_path):
    args = [sys.executable, "-c", "import os, time; print(os.getsid(0), flush=True); time.sleep(30)"]
    with ManagedSubprocess(args, cwd=tmp_path, env=None) as process:
        try:
            assert int(process.stdout.readline()) == process.pid
            assert process.sample_activity().active_processes == 1
            assert process.kill_tree() == 0
            assert process.wait(timeout=5) == -signal.SIGTERM
        finally:
            process.kill_tree()
