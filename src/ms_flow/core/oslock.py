"""A file lock the operating system holds for one process: freed when it dies."""
from __future__ import annotations

import errno
import os
import socket


class Busy(RuntimeError):
    """Another process owns the file."""


def own(path):
    """Take the operating system lock on `path` and keep it for as long as the returned
    file stays open. The kernel frees it when the process dies, so no lock is ever orphaned.
    """
    handle = open(path, "a+")
    try:
        if os.name == "nt":  # ponytail: written from the documentation, never run on Windows
            import msvcrt

            handle.seek(4096)  # a byte past the text, so the owner's name stays readable
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        if error.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES, errno.EDEADLK):
            handle.close()  # a file system without locks (Lustre without flock, some NFS): not another owner
            raise OSError(error.errno, f"{path} cannot be locked on this file system ({error.strerror}): "
                                       "a journal needs one with locks, like the home or a local disk") from error
        handle.seek(0)
        owner = handle.read().strip() or "another process"
        handle.close()
        raise Busy(f"{path} is owned by {owner}") from None
    handle.seek(0)
    handle.truncate()
    handle.write(f"pid {os.getpid()} on {socket.gethostname()}")  # for the message only
    handle.flush()
    return handle
