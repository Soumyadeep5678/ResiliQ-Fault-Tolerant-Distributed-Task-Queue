"""Exceptions that job handlers raise to tell the worker how to treat a failure."""


class JobError(Exception):
    """Base class for handler errors."""


class RetryableError(JobError):
    """A transient failure (timeout, 5xx, rate limit). The job is retried with backoff."""


class PermanentError(JobError):
    """A failure that will not go away on retry (bad input). The job goes straight to the DLQ."""
