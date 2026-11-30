"""Run one isolated project check in a disposable snapshot.

By default, commands run in a fresh copy of the task root with stripped ambient credentials
and captured bounded output so real toolchains (``pytest``, ``npm``, ``node``, ``bash``) work
naturally and failures include diagnostics. Callers needing strict Darwin ``sandbox-exec``
Bash-builtin isolation may pass ``strict_sandbox=True``.
"""

from collections import deque
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time

from .workspace_tools import _sensitive

_SANDBOX = "/usr/bin/sandbox-exec"
_BASH = "/bin/bash"
_TIMEOUT = 120.0
_POLL = 0.05
_MAX_DEPTH = 48
_MAX_ENTRIES = 20_000
_MAX_BYTES = 128 * 1024 * 1024
_MAX_OUTPUT_CHARS = 4000
_CHUNK = 128 * 1024
_USAGE = "Supported command: executable argv list without path traversal."

_PROFILE = '''(version 1)
(deny default (with no-log))
(allow process-exec (literal "/bin/bash"))
(allow file-read* file-map-executable (literal "/bin/bash"))
(allow file-read-data (literal "/"))
(allow file-read* file-write-data file-write-create file-write-unlink
    (subpath (param "WORK")) (subpath (param "HOME")) (subpath (param "TEMP")))
(deny file-write-data file-write-create file-write-unlink
    (regex #"/[.][gG][iI][tT](/|$)") (with no-log))
(deny network* mach-lookup mach-register signal process-fork (with no-log))
'''

_MESSAGES = {
    "unsupported": "An unprivileged macOS account and sandbox-exec are required.",
    "invalid_command": _USAGE,
    "missing_script": "The configured script is not a regular file in the snapshot.",
    "snapshot_error": "Could not create a bounded, link-free workspace snapshot.",
    "launch_error": "Could not launch or supervise the sandboxed check.",
    "cancelled": "Workspace check cancelled.",
    "timed_out": "Workspace check exceeded its time limit.",
    "passed": "Workspace check passed.",
    "failed": "Workspace check exited unsuccessfully.",
}


class _Stopped(Exception):
    pass


def _result(status, returncode=None, output=None):
    payload = {
        "ok": status == "passed",
        "status": status,
        "returncode": returncode,
        "message": _MESSAGES[status],
    }
    if output:
        payload["output"] = output
    return payload


def _check_path():
    parts = [p for p in os.environ.get("PATH", "").split(os.pathsep) if p]
    for entry in (
        str(Path.home() / ".local/bin"),
        str(Path.home() / ".hermes/node/bin"),
        "/opt/homebrew/bin",
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
    ):
        if entry not in parts:
            parts.append(entry)
    return os.pathsep.join(parts)


def _command(argv, *, strict_sandbox=False):
    if not isinstance(argv, (list, tuple)) or not 1 <= len(argv) <= 64:
        return None
    if any(not isinstance(part, str) or "\0" in part for part in argv) or not argv[0].strip():
        return None
    if sum(map(len, argv)) > 8192:
        return None

    if strict_sandbox:
        if len(argv) < 2 or argv[0] != _BASH or argv[1].startswith("-"):
            return None
        script = Path(argv[1])
        if script.is_absolute() or ".." in script.parts or script.suffix != ".sh":
            return None
        return ("script", script, tuple(argv[2:]))

    if argv[0] == _BASH and len(argv) >= 2 and not argv[1].startswith("-") and Path(argv[1]).suffix == ".sh":
        script = Path(argv[1])
        if script.is_absolute() or ".." in script.parts:
            return None
        return ("script", script, tuple(argv[2:]))

    if argv[0] != _BASH:
        for arg in argv[1:]:
            if not arg.startswith("-") and ".." in Path(arg).parts:
                return None
    elif len(argv) >= 2 and ".." in Path(argv[1]).parts:
        return None

    return ("exec", tuple(argv), ())


def _snapshot(source, work, checkpoint):
    """Copy bytes only; never follow links, carry metadata, or read special nodes."""
    dir_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
    file_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    entries, left = _MAX_ENTRIES, _MAX_BYTES

    def identity(info):
        return info.st_dev, info.st_ino

    def copy_dir(fd, target, device, depth):
        nonlocal entries, left
        if depth > _MAX_DEPTH:
            raise _Stopped("snapshot_error")
        with os.scandir(fd) as children:
            for child in children:
                checkpoint()
                entries -= 1
                if entries < 0:
                    raise _Stopped("snapshot_error")
                if child.name.casefold() == ".git" or _sensitive(child.name):
                    continue
                info = os.stat(child.name, dir_fd=fd, follow_symlinks=False)
                if info.st_dev != device:
                    continue
                dst = target / child.name
                if stat.S_ISDIR(info.st_mode):
                    nested = os.open(child.name, dir_flags, dir_fd=fd)
                    try:
                        if identity(os.fstat(nested)) != identity(info):
                            raise _Stopped("snapshot_error")
                        dst.mkdir(mode=0o700)
                        copy_dir(nested, dst, device, depth + 1)
                    finally:
                        os.close(nested)
                elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    src = os.open(child.name, file_flags, dir_fd=fd)
                    try:
                        actual = os.fstat(src)
                        if (
                            identity(actual) != identity(info)
                            or actual.st_nlink != 1
                            or not stat.S_ISREG(actual.st_mode)
                            or actual.st_size > left
                        ):
                            raise _Stopped("snapshot_error")
                        with dst.open("xb") as out:
                            remaining = actual.st_size
                            while remaining:
                                checkpoint()
                                block = os.read(src, min(_CHUNK, remaining))
                                if not block:
                                    raise _Stopped("snapshot_error")
                                out.write(block)
                                remaining -= len(block)
                                left -= len(block)
                        end = os.fstat(src)
                        if (
                            end.st_nlink != 1
                            or end.st_size != actual.st_size
                            or end.st_ctime_ns != actual.st_ctime_ns
                        ):
                            raise _Stopped("snapshot_error")
                    finally:
                        os.close(src)

    fd = os.open(source, dir_flags)
    try:
        copy_dir(fd, work, os.fstat(fd).st_dev, 0)
    finally:
        os.close(fd)


def _scrub_output(raw: bytes, source: Path, work: Path) -> str:
    if not raw:
        return ""
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return ""
    for candidate in {str(work), str(work.resolve()), str(source), str(source.resolve())}:
        if candidate:
            text = text.replace(candidate, "<workspace>")
    if len(text) > _MAX_OUTPUT_CHARS:
        text = "...\n" + text[-(_MAX_OUTPUT_CHARS - 4):]
    return text


_MAX_CAPTURE_BYTES = 256 * 1024


def _run(parsed, work, home, temp, checkpoint, *, strict_sandbox=False, source=None, deadline=None):
    kind, target, args = parsed
    if strict_sandbox:
        argv = [
            _SANDBOX,
            "-D", f"WORK={work}",
            "-D", f"HOME={home}",
            "-D", f"TEMP={temp}",
            "-p", _PROFILE,
            _BASH, "--noprofile", "--norc", "--", f"./{target}", *args,
        ]
        env = {
            "HOME": str(home),
            "TMPDIR": str(temp),
            "PWD": str(work),
            "LANG": "C",
            "LC_ALL": "C",
            "PATH": "/usr/bin:/bin",
        }
        stdout_mode = subprocess.DEVNULL
        stderr_mode = subprocess.DEVNULL
    else:
        if kind == "script":
            argv = [_BASH, "--noprofile", "--norc", "--", f"./{target}", *args]
        else:
            argv = list(target)
        env = {
            "HOME": str(home),
            "TMPDIR": str(temp),
            "PWD": str(work),
            "LANG": os.environ.get("LANG", "C.UTF-8"),
            "LC_ALL": os.environ.get("LC_ALL", "C.UTF-8"),
            "PATH": _check_path(),
        }
        stdout_mode = subprocess.PIPE
        stderr_mode = subprocess.STDOUT

    checkpoint()
    with subprocess.Popen(
        argv,
        cwd=work,
        env=env,
        close_fds=True,
        start_new_session=True,
        umask=0o077,
        stdin=subprocess.DEVNULL,
        stdout=stdout_mode,
        stderr=stderr_mode,
    ) as proc:
        pgid = proc.pid
        chunks: deque[bytes] = deque()
        captured = 0
        reader: threading.Thread | None = None

        if proc.stdout is not None:
            def _drain(stream):
                nonlocal captured
                try:
                    read_fn = getattr(stream, "read1", None) or stream.read
                    while True:
                        block = read_fn(32768)
                        if not block:
                            break
                        chunks.append(block)
                        captured += len(block)
                        while captured > _MAX_CAPTURE_BYTES and len(chunks) > 1:
                            dropped = chunks.popleft()
                            captured -= len(dropped)
                        if captured > _MAX_CAPTURE_BYTES and len(chunks) == 1:
                            chunks[0] = chunks[0][-_MAX_CAPTURE_BYTES:]
                            captured = len(chunks[0])
                except OSError:
                    pass

            reader = threading.Thread(target=_drain, args=(proc.stdout,), daemon=True, name="hermes-ws-check-drain")
            reader.start()

        try:
            while True:
                left = checkpoint()
                try:
                    code = proc.wait(timeout=min(left, _POLL))
                    break
                except subprocess.TimeoutExpired:
                    continue
            # Kill any surviving background grandchildren in the process group so stdout reaches EOF.
            try:
                os.killpg(pgid, signal.SIGKILL)
            except OSError:
                pass
            if reader is not None:
                rem = checkpoint()
                reader.join(timeout=rem)
                if reader.is_alive():
                    raise _Stopped("timed_out")
            out = b"".join(chunks)[-_MAX_CAPTURE_BYTES:] if chunks else b""
            cleaned = _scrub_output(out, source or work, work) if not strict_sandbox else ""
            return code, cleaned
        finally:
            try:
                os.killpg(pgid, signal.SIGKILL)
            except OSError:
                pass
            if proc.stdout is not None:
                try:
                    proc.stdout.close()
                except OSError:
                    pass
            if reader is not None and reader.is_alive():
                rem = max(0.0, (deadline - time.monotonic()) if deadline is not None else 0.5)
                reader.join(timeout=min(rem, 1.0))


def make_check(root, argv, *, cancelled, strict_sandbox=False):
    """Freeze a check argv and return a zero-argument callable yielding a JSON report."""
    source = Path(root)
    command = _command(argv, strict_sandbox=strict_sandbox)

    def check():
        deadline = time.monotonic() + _TIMEOUT

        def checkpoint():
            if cancelled():
                raise _Stopped("cancelled")
            left = deadline - time.monotonic()
            if left <= 0:
                raise _Stopped("timed_out")
            return left

        phase = "snapshot_error"
        try:
            checkpoint()
            if strict_sandbox and (sys.platform != "darwin" or os.geteuid() == 0 or not os.access(_SANDBOX, os.X_OK)):
                return _result("unsupported")
            if command is None:
                return _result("invalid_command")
            if not source.is_absolute() or ".." in source.parts:
                return _result("snapshot_error")
            with tempfile.TemporaryDirectory(prefix="hermes-workspace-check-") as directory:
                state = Path(directory).resolve(strict=True)
                work, home, temp = (state / name for name in ("work", "home", "tmp"))
                for path in (work, home, temp):
                    path.mkdir(mode=0o700)
                _snapshot(source, work, checkpoint)
                if command[0] == "script" and not (work / command[1]).is_file():
                    return _result("missing_script")
                phase = "launch_error"
                code, output = _run(
                    command, work, home, temp, checkpoint,
                    strict_sandbox=strict_sandbox, source=source, deadline=deadline,
                )
                return _result("passed" if code == 0 else "failed", code, output=output)
        except _Stopped as exc:
            return _result(exc.args[0])
        except (OSError, ValueError):
            return _result(phase)

    return check
