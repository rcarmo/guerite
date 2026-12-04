"""Expose the pilot's PyO3 event predicate; no generated JSON bridge is needed."""

from ._native import is_monitored_event

__all__ = ["is_monitored_event"]
