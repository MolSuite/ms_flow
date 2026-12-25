"""Dispatch project table reads, share a page index across a single view refresh and hold the
columns a filter reads again and again (`HeldColumns`)."""
from __future__ import annotations

import threading
import weakref
from collections import OrderedDict
from contextlib import contextmanager
from types import SimpleNamespace

from ms_flow.core.data.held import HeldColumns

__all__ = ["HeldColumns", "PageCache", "read", "readers"]

readers: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()


def read(db, fn, /, *args):
    """Call `fn(workspace, *args)` through the project's runtime when registered."""
    ref = readers.get(db)
    reader = ref() if ref is not None else None
    if reader is None:
        return fn(SimpleNamespace(project_db=db), *args)
    return reader(fn, *args)


class PageCache:
    """Keep one computed index for a refresh token's count, progress and pages."""

    def __init__(self):
        self._indexes = OrderedDict()
        self._lock = threading.Lock()
        self._progress = {}

    def index(self, project, token, key, build):
        if token is None:
            return build()
        key = (id(project), token, key)
        with self._lock:
            if key not in self._indexes:
                self._indexes[key] = build()
                while len(self._indexes) > 8:
                    self._indexes.popitem(last=False)
            self._indexes.move_to_end(key)
            return self._indexes[key]

    @contextmanager
    def scan(self, token, index_for):
        """Record progress with a lazy view of the rows matched so far."""
        def report(done, total, found):
            self._progress[token] = (done, total, lambda: index_for(found()))

        try:
            yield report
        finally:
            self._progress.pop(token, None)

    def progress(self, token):
        return self._progress.get(token)
