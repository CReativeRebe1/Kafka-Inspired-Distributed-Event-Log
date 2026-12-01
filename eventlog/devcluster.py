"""Local multi-process cluster supervisor (development, demos, tests, chaos).

Each node (``controller-1..3``, ``broker-1..3``) runs as its own OS process, started
detached, with its PID in ``<data_dir>/pids/<node>.pid`` and output in
``<data_dir>/logs/<node>.log``. Any process (CLI, gateway, tests) can therefore inspect,
kill or restart nodes. ``kill`` is a hard kill (TerminateProcess / SIGKILL): the node gets
no chance to flush or say goodbye, exactly like a crash.

``ChaosController`` is the interface the gateway uses. ``LocalProcessChaos`` is this
supervisor; ``DockerChaos`` (in ``gateway.chaos``) does the same with containers.
"""
from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import time
from abc import ABC, abstractmethod
from pathlib import Path

from eventlog.common.config import ClusterConfig

ROOT = Path(__file__).resolve().parents[1]


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        PROCESS_QUERY_LIMITED_INFORMATION, STILL_ACTIVE = 0x1000, 259
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        h = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not h:
            return False
        try:
            code = wintypes.DWORD()
            ok = k32.GetExitCodeProcess(h, ctypes.byref(code))
            return bool(ok) and code.value == STILL_ACTIVE
        finally:
            k32.CloseHandle(h)
    # POSIX. A killed process stays a *zombie* until its parent reaps it, and os.kill(pid, 0)
    # still succeeds on a zombie. When this process started the node (tests, gateway), reap it
    # here; otherwise (the node was started by another CLI invocation) check /proc for state Z.
    try:
        reaped, _status = os.waitpid(pid, getattr(os, "WNOHANG", 1))   # POSIX-only constant
        if reaped == pid:
            return False                       # it was our child and has exited: now reaped
    except ChildProcessError:
        pass                                   # not our child: init/the other parent reaps it
    except OSError:
        return False
    try:
        with open(f"/proc/{pid}/stat") as f:
            if f.read().rsplit(")", 1)[1].split()[0] == "Z":
                return False                   # zombie: dead, merely not reaped yet
    except (FileNotFoundError, IndexError):
        pass                                   # no /proc (macOS): fall through
    except OSError:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _hard_kill(pid: int) -> None:
    try:
        if os.name == "nt":
            os.kill(pid, signal.SIGTERM)       # TerminateProcess: immediate, no cleanup
        else:
            os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))   # SIGKILL exists only on POSIX
    except OSError:
        pass


class ChaosController(ABC):
    """Failure-injection interface (Strategy): local processes or Docker containers."""

    @abstractmethod
    def nodes(self) -> list[str]: ...

    @abstractmethod
    def status(self) -> dict[str, bool]: ...

    @abstractmethod
    def kill(self, node: str) -> None: ...

    @abstractmethod
    def start(self, node: str) -> None: ...

    def restart(self, node: str) -> None:
        self.kill(node)
        time.sleep(0.2)
        self.start(node)


class LocalProcessChaos(ChaosController):
    def __init__(self, config_path: str | os.PathLike | None = None) -> None:
        self.config_path = str(Path(config_path).resolve()) if config_path else str(
            (ROOT / "deploy" / "cluster.local.json").resolve())
        self.cluster = ClusterConfig.load(self.config_path)
        data = Path(self.cluster.data_dir)
        self.data_dir = data if data.is_absolute() else ROOT / data
        self.pid_dir = self.data_dir / "pids"
        self.log_dir = self.data_dir / "logs"

    def nodes(self) -> list[str]:
        return ([f"controller-{c.id}" for c in self.cluster.controllers]
                + [f"broker-{b.id}" for b in self.cluster.brokers])

    def _pid(self, node: str) -> int:
        try:
            return int((self.pid_dir / f"{node}.pid").read_text().strip())
        except (FileNotFoundError, ValueError):
            return -1

    def is_running(self, node: str) -> bool:
        return _pid_alive(self._pid(node))

    def status(self) -> dict[str, bool]:
        return {n: self.is_running(n) for n in self.nodes()}

    def start(self, node: str) -> None:
        if self.is_running(node):
            return
        kind, nid = node.rsplit("-", 1)
        if kind not in ("controller", "broker"):
            raise ValueError(f"unknown node {node}")
        self.pid_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        cmd = [sys.executable, "-u", "-m", "eventlog.cli.main", kind, "--id", nid,
               "--config", self.config_path]
        env = dict(os.environ, PYTHONPATH=str(ROOT) + os.pathsep + os.environ.get("PYTHONPATH", ""))
        kwargs: dict = {}
        if os.name == "nt":
            # Break away from the parent's job object (IDEs/terminals kill the whole job when
            # the launching command exits); fall back if the job forbids breakaway.
            kwargs["creationflags"] = (subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS
                                       | subprocess.CREATE_BREAKAWAY_FROM_JOB)
        else:
            kwargs["start_new_session"] = True
        logf = open(self.log_dir / f"{node}.log", "ab")
        try:
            proc = subprocess.Popen(cmd, cwd=str(ROOT), stdout=logf, stderr=subprocess.STDOUT,
                                    stdin=subprocess.DEVNULL, env=env, **kwargs)
        except PermissionError:
            kwargs["creationflags"] &= ~subprocess.CREATE_BREAKAWAY_FROM_JOB
            proc = subprocess.Popen(cmd, cwd=str(ROOT), stdout=logf, stderr=subprocess.STDOUT,
                                    stdin=subprocess.DEVNULL, env=env, **kwargs)
        logf.close()
        (self.pid_dir / f"{node}.pid").write_text(str(proc.pid))

    def kill(self, node: str) -> None:
        pid = self._pid(node)
        if _pid_alive(pid):
            _hard_kill(pid)
            for _ in range(50):
                if not _pid_alive(pid):
                    break
                time.sleep(0.05)

    def up(self, clean: bool = False, only: list[str] | None = None) -> list[str]:
        """Start nodes (all, or just ``only`` -- e.g. this laptop's share of a multi-host cluster)."""
        targets = only or self.nodes()
        unknown = set(targets) - set(self.nodes())
        if unknown:
            raise ValueError(f"unknown nodes {sorted(unknown)}; known: {self.nodes()}")
        if clean:
            for n in targets:
                self.kill(n)
            for sub in self.data_dir.glob("*"):
                if sub.name not in ("logs", "pids"):
                    shutil.rmtree(sub, ignore_errors=True)
            for f in self.log_dir.glob("*.log"):
                f.unlink(missing_ok=True)
        for n in targets:
            self.start(n)
        return targets

    def down(self) -> None:
        for n in self.nodes():
            self.kill(n)

    def log_tail(self, node: str, lines: int = 50) -> str:
        p = self.log_dir / f"{node}.log"
        if not p.exists():
            return ""
        return "\n".join(p.read_text(errors="replace").splitlines()[-lines:])
