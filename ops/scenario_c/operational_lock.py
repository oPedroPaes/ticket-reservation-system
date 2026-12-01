"""Host-local, cooperative lock and durable incomplete-operation marker."""
import fcntl
import os
from contextlib import contextmanager
from pathlib import Path


class OperationalError(RuntimeError):
    pass


def state_directory(project):
    # Deliberately independent of checkout and current working directory.
    path = Path.home() / ".local/state/ticket-reservation-system/ops" / project
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    return path


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Operation:
    def __init__(self, directory):
        self.directory = directory
        self.marker = directory / "incomplete"

    def require_clean(self):
        if self.marker.exists():
            raise OperationalError("Incomplete preparation: run reset_environment first")

    def begin(self, kind):
        with self.marker.open("w", encoding="utf-8") as stream:
            stream.write(f"{kind}\n")
            stream.flush()
            os.fsync(stream.fileno())
        sync_directory(self.directory)

    def finish(self):
        self.marker.unlink()
        sync_directory(self.directory)


@contextmanager
def exclusive(project):
    directory = state_directory(project)
    with (directory / "lock").open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise OperationalError("Another operation holds the Scenario C lock") from exc
        try:
            yield Operation(directory)
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)
