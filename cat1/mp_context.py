"""Shared multiprocessing context helper guarding against Linux AF_UNIX path overflow.

Python's forkserver binds a Unix domain socket at
``<tempdir>/pymp-XXXXXXXX/listener-XXXXXXXX``. When the active temporary directory is
long (for example under nested test scratch roots), that path can exceed the Linux
``sockaddr_un.sun_path`` limit of 108 bytes (107 usable bytes plus NUL) and fail with
``OSError: AF_UNIX path too long``. Falling back to ``spawn`` avoids the Unix listener
socket while executing the same worker code and producing byte-identical outputs.
"""

from __future__ import annotations

from collections.abc import Iterable
import multiprocessing
import os
import tempfile


# technical: Linux unix(7) ("Address format" and "Pathname sockets"):
# "On Linux, sun_path is 108 bytes in size" and "The length of the pathname,
# including the terminating null byte, should not exceed the size of sun_path."
# (107 usable bytes). Capping the projected <tempdir>/pymp-XXXXXXXX/listener-XXXXXXXX
# socket path strictly below 100 bytes keeps an 8-byte safety margin below the 107-byte
# Linux limit (and below 104-byte BSD/macOS sun_path) and cannot change any science
# result because spawn and forkserver run the same worker functions on the same inputs.
AF_UNIX_PATH_LIMIT_BYTES = 100

_PYMP_DIR_SAMPLE = "pymp-XXXXXXXX"
_LISTENER_SAMPLE = "listener-XXXXXXXX"


def projected_forkserver_socket_bytes(tempdir: str | os.PathLike[str] | None = None) -> int:
    """Return the projected AF_UNIX listener socket path length in bytes."""
    base = os.fsdecode(tempfile.gettempdir() if tempdir is None else tempdir)
    projected = len(os.fsencode(os.path.join(base, _PYMP_DIR_SAMPLE, _LISTENER_SAMPLE)))
    if tempdir is None:
        cached = multiprocessing.current_process()._config.get("tempdir")
        if cached is not None:
            cached_len = len(os.fsencode(os.path.join(os.fsdecode(cached), _LISTENER_SAMPLE)))
            projected = max(projected, cached_len)
    return projected


def preferred_start_method(*, tempdir: str | os.PathLike[str] | None = None) -> str:
    """Return 'forkserver' if available and within AF_UNIX path limits, else 'spawn'."""
    if "forkserver" not in multiprocessing.get_all_start_methods():
        return "spawn"
    if projected_forkserver_socket_bytes(tempdir) < AF_UNIX_PATH_LIMIT_BYTES:
        return "forkserver"
    return "spawn"


def get_worker_context(
    preload: Iterable[str] | None = None,
    *,
    tempdir: str | os.PathLike[str] | None = None,
):
    """Return a forkserver context when the AF_UNIX socket path fits, else spawn."""
    method = preferred_start_method(tempdir=tempdir)
    ctx = multiprocessing.get_context(method)
    if method == "forkserver" and preload:
        ctx.set_forkserver_preload(list(preload))
    return ctx
