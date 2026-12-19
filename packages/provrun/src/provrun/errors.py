"""Errors raised by provrun.

Every error that provrun raises on purpose is a ProvrunError, so a program
that calls provrun can catch them in one place."""

import provevi

__all__ = ["ExecutionFencedError", "ProvrunError", "RunFileError", "RunNotFound", "RunSettingError"]


class ProvrunError(Exception):
    """Base class for every provrun error."""


class ExecutionFencedError(ProvrunError):
    """A control-plane mutation was rejected because the execution is cancelled, terminal, or fenced."""


class RunFileError(ProvrunError, ValueError):
    """A run file, or its run section, is missing a part or has a bad one."""


class RunSettingError(ProvrunError, ValueError):
    """A setting passed to a run, such as its environment or evidence mode, is bad."""


class RunNotFound(ProvrunError, provevi.RunNotFound):
    """No run folder has the run ID or path that was given.

    It is also a provevi RunNotFound."""
