"""Build the Gaia DR4 release v1.0.0 catalogue tables."""

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from time import monotonic

from astropy.utils import iers

# The shipped Astropy tables are local inputs, never a request to refresh from IERS.
iers.conf.auto_download = False


def utc_stamp():
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


_acquisition_step = ContextVar("acquisition_step", default="")


@contextmanager
def acquisition_step(name):
    token = _acquisition_step.set(_acquisition_step.get() + name + "/")
    try:
        yield
    finally:
        _acquisition_step.reset(token)


class AcquisitionProgress:
    """Count completed logical items, not HTTP attempts. Use fixed stage labels only."""

    interval = 250

    def __init__(self, phase, total, *, enabled=True):
        self.phase = _acquisition_step.get() + phase
        self.total = total
        self.enabled = enabled
        self.done = self.failures = 0

    def __enter__(self):
        self.started = monotonic()
        self.emit("start")
        return self

    def complete(self, *, failed=False):
        self.done += 1
        self.failures += int(failed)
        if self.done < self.total and self.done % self.interval == 0:
            self.emit("progress")

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None:
            self.failures += 1  # The interrupted item did not complete.
        self.emit("end", aborted=exc_type is not None)

    def emit(self, kind, *, aborted=False):
        if not self.enabled:
            return
        elapsed = max(0.0, monotonic() - self.started)
        eta = ("unknown" if aborted or (kind == "end" and self.done != self.total) or
               (not self.done and self.total) else
               f"{elapsed * (self.total - self.done) / max(self.done, 1):.1f}")
        try:
            print(f"{utc_stamp()} {self.phase} {kind} done={self.done}/{self.total} "
                  f"failures={self.failures} elapsed_s={elapsed:.1f} eta_s={eta}", flush=True)
        except (OSError, ValueError):
            pass  # A broken log stream must not change acquisition results.
