"""Stub: the lock of the shared repo; free here."""
import contextlib


def synclock(d):
    return contextlib.nullcontext()
