"""Worker preload that makes distributed's P2P shuffle buffers safe under ``python -O``.

``ShardsBuffer._background_task`` in distributed (checked against 2026.x) drains a bucket with

    del self.sizes[part_id]
    assert not self.sizes_detail[part_id]
    del self.sizes_detail[part_id]

When a bucket is emptied before ``max_message_size`` is reached (every small data set), the loop runs once
more and recreates the bucket's ``shards`` entry, and only the ``assert`` expression (a defaultdict lookup) recreates
the matching ``sizes`` and ``sizes_detail`` entries that the following ``del`` needs. Under ``-O`` the assert is
stripped, ``del`` raises KeyError, the background task dies and the shuffle barrier waits forever.

The benchmarks run with ``-O`` (workers inherit it), so the buffers' three dicts are made tolerant of deleting a
missing key, which is what the original code does when asserts are enabled.
"""
from collections import defaultdict
from typing import Any, Hashable

from distributed.shuffle._buffer import ShardsBuffer


class _TolerantDefaultDict[K: Hashable, V](defaultdict[K, V]):
    def __delitem__(self, key: K) -> None:
        self.pop(key, None)


_original_init = ShardsBuffer.__init__


def _patched_init(self: ShardsBuffer, *args: Any, **kwargs: Any) -> None:
    _original_init(self, *args, **kwargs)
    for name in ("shards", "sizes", "sizes_detail"):
        current: defaultdict = getattr(self, name)
        setattr(self, name, _TolerantDefaultDict(current.default_factory, current))


ShardsBuffer.__init__ = _patched_init
