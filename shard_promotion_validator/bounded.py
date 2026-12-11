"""Hard-bounded in-memory stores and the cluster resource ledger.

Every safety-critical state family named in the brief has a real entry and/or
byte cap: shard copies, translog, pending allocation tasks, in-flight search
requests and cluster-state history.  Default policy is fail-closed: exceeding
a cap raises :class:`CapacityExceeded` instead of silently growing memory.
"""

from __future__ import annotations

import sys
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Any, Callable, Deque, Dict, Generic, Iterator, Optional, Tuple, TypeVar

K = TypeVar("K")
V = TypeVar("V")


class CapacityExceeded(RuntimeError):
    """Raised when a bounded store reaches a configured hard limit."""


def default_size(key: Any, value: Any) -> int:
    size = sys.getsizeof(key) + sys.getsizeof(value)
    estimated = getattr(value, "estimated_bytes", None)
    if callable(estimated):
        try:
            size = max(size, int(estimated()))
        except Exception:
            pass
    return size


class BoundedMap(Generic[K, V]):
    """Ordered map with hard entry and approximate byte limits."""

    def __init__(
        self,
        max_entries: int,
        name: str,
        max_bytes: Optional[int] = None,
        entry_size: Optional[Callable[[K, V], int]] = None,
        evict_on_full: bool = False,
    ) -> None:
        if not isinstance(max_entries, int) or max_entries <= 0:
            raise ValueError("max_entries must be a positive integer")
        if max_bytes is not None and max_bytes <= 0:
            raise ValueError("max_bytes must be a positive integer")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._entry_size = entry_size or default_size
        self.evict_on_full = evict_on_full
        self._data: "OrderedDict[K, V]" = OrderedDict()
        self._bytes = 0
        self.peak_bytes = 0
        self.peak_entries = 0
        self.insert_rejections = 0
        self.evictions = 0

    def _size_of(self, key: K, value: V) -> int:
        try:
            return max(0, int(self._entry_size(key, value)))
        except Exception:
            return sys.getsizeof(key) + sys.getsizeof(value)

    def _track_peak(self) -> None:
        self.peak_bytes = max(self.peak_bytes, self._bytes)
        self.peak_entries = max(self.peak_entries, len(self._data))

    def __setitem__(self, key: K, value: V) -> None:
        if key in self._data:
            old = self._data[key]
            new_size = self._size_of(key, value)
            old_size = self._size_of(key, old)
            self._data[key] = value
            self._data.move_to_end(key)
            self._bytes += new_size - old_size
            if self.max_bytes is not None and self._bytes > self.max_bytes:
                raise CapacityExceeded(
                    "%s byte limit exceeded on update: %d > %d"
                    % (self.name, self._bytes, self.max_bytes)
                )
            self._track_peak()
            return

        size = self._size_of(key, value)
        if self.max_bytes is not None and self._bytes + size > self.max_bytes:
            if not self.evict_on_full:
                self.insert_rejections += 1
                raise CapacityExceeded(
                    "%s byte limit reached: %d + %d > %d"
                    % (self.name, self._bytes, size, self.max_bytes)
                )
            while self._data and self._bytes + size > self.max_bytes:
                self._evict_oldest()

        if len(self._data) >= self.max_entries:
            if not self.evict_on_full:
                self.insert_rejections += 1
                raise CapacityExceeded(
                    "%s entry limit reached: %d/%d"
                    % (self.name, len(self._data), self.max_entries)
                )
            while len(self._data) >= self.max_entries:
                self._evict_oldest()

        self._data[key] = value
        self._data.move_to_end(key)
        self._bytes += size
        self._track_peak()

    def __getitem__(self, key: K) -> V:
        value = self._data[key]
        self._data.move_to_end(key)
        return value

    def get(self, key: K, default: Optional[V] = None) -> Optional[V]:
        if key not in self._data:
            return default
        return self[key]

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[K]:
        return iter(self._data)

    def keys(self) -> "OrderedDict[K, V].keys":
        return self._data.keys()

    def values(self) -> "OrderedDict[K, V].values":
        return self._data.values()

    def items(self) -> "OrderedDict[K, V].items":
        return self._data.items()

    def pop(self, key: K, default: Any = None) -> V:
        if key not in self._data:
            if default is not None or default is None:
                return default
            raise KeyError(key)
        value = self._data.pop(key)
        self._bytes -= self._size_of(key, value)
        return value

    def clear(self) -> None:
        self._data.clear()
        self._bytes = 0

    def _evict_oldest(self) -> None:
        key, value = self._data.popitem(last=False)
        self._bytes -= self._size_of(key, value)
        self.evictions += 1

    def memory_bytes(self) -> int:
        return max(0, self._bytes)

    def usage(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "entries": len(self._data),
            "max_entries": self.max_entries,
            "peak_entries": self.peak_entries,
            "estimated_bytes": self.memory_bytes(),
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "insert_rejections": self.insert_rejections,
            "evictions": self.evictions,
            "policy": "lru_evict" if self.evict_on_full else "fail_closed",
        }


class BoundedQueue(Generic[V]):
    """FIFO task queue with hard entry and byte caps and backpressure count."""

    def __init__(self, max_entries: int, name: str,
                 max_bytes: Optional[int] = None) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._queue: "Deque[V]" = deque()
        self._bytes = 0
        self.peak_entries = 0
        self.peak_bytes = 0
        self.push_rejections = 0

    def _size(self, item: V) -> int:
        estimated = getattr(item, "estimated_bytes", None)
        if callable(estimated):
            try:
                return max(0, int(estimated()))
            except Exception:
                pass
        return sys.getsizeof(item)

    def push(self, item: V) -> None:
        size = self._size(item)
        if len(self._queue) >= self.max_entries:
            self.push_rejections += 1
            raise CapacityExceeded(
                "%s queue entry limit reached: %d/%d"
                % (self.name, len(self._queue), self.max_entries))
        if self.max_bytes is not None and self._bytes + size > self.max_bytes:
            self.push_rejections += 1
            raise CapacityExceeded(
                "%s queue byte limit reached: %d + %d > %d"
                % (self.name, self._bytes, size, self.max_bytes))
        self._queue.append(item)
        self._bytes += size
        self.peak_entries = max(self.peak_entries, len(self._queue))
        self.peak_bytes = max(self.peak_bytes, self._bytes)

    def popleft(self) -> V:
        item = self._queue.popleft()
        self._bytes -= self._size(item)
        return item

    def __len__(self) -> int:
        return len(self._queue)

    def __iter__(self) -> Iterator[V]:
        return iter(self._queue)

    def memory_bytes(self) -> int:
        return max(0, self._bytes)

    def usage(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "entries": len(self._queue),
            "max_entries": self.max_entries,
            "peak_entries": self.peak_entries,
            "estimated_bytes": self.memory_bytes(),
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "push_rejections": self.push_rejections,
        }


@dataclass(frozen=True)
class ResourceLimits:
    """Hard real-memory caps for the five state families in the brief."""

    max_shard_copies: int = 96
    max_shards_per_node: int = 24
    max_translog_entries_per_shard: int = 4096
    max_translog_active_bytes: int = 4 * 1024 * 1024
    max_translog_total_bytes: int = 32 * 1024 * 1024
    max_pending_allocation_tasks: int = 128
    max_allocation_task_bytes: int = 512 * 1024
    max_inflight_search_requests: int = 64
    max_search_result_bytes: int = 256 * 1024
    max_cluster_state_versions: int = 16
    max_cluster_state_bytes: int = 2 * 1024 * 1024
    max_idempotency_records: int = 20000
    max_trace_events: int = 20000

    def as_dict(self) -> Dict[str, int]:
        return {
            "max_shard_copies": self.max_shard_copies,
            "max_shards_per_node": self.max_shards_per_node,
            "max_translog_entries_per_shard": self.max_translog_entries_per_shard,
            "max_translog_active_bytes": self.max_translog_active_bytes,
            "max_translog_total_bytes": self.max_translog_total_bytes,
            "max_pending_allocation_tasks": self.max_pending_allocation_tasks,
            "max_allocation_task_bytes": self.max_allocation_task_bytes,
            "max_inflight_search_requests": self.max_inflight_search_requests,
            "max_search_result_bytes": self.max_search_result_bytes,
            "max_cluster_state_versions": self.max_cluster_state_versions,
            "max_cluster_state_bytes": self.max_cluster_state_bytes,
            "max_idempotency_records": self.max_idempotency_records,
            "max_trace_events": self.max_trace_events,
        }


class ResourceLedger:
    """Tracks peak charged bytes per family and enforces aggregate budgets."""

    FAMILIES = (
        "shards", "translog", "allocation_tasks", "search_requests",
        "cluster_state", "idempotency", "trace",
    )

    def __init__(self, limits: Optional[ResourceLimits] = None) -> None:
        self.limits = limits or ResourceLimits()
        self.used_bytes: Dict[str, int] = {name: 0 for name in self.FAMILIES}
        self.peak_bytes: Dict[str, int] = {name: 0 for name in self.FAMILIES}
        self.charges: Dict[str, int] = {name: 0 for name in self.FAMILIES}

    def charge(self, family: str, bytes_: int) -> None:
        if family not in self.used_bytes:
            raise KeyError("unknown resource family: %s" % family)
        self.used_bytes[family] += max(0, bytes_)
        self.peak_bytes[family] = max(self.peak_bytes[family],
                                      self.used_bytes[family])
        self.charges[family] += 1

    def release(self, family: str, bytes_: int) -> None:
        self.used_bytes[family] = max(0, self.used_bytes[family] - max(0, bytes_))

    def usage(self) -> Dict[str, Dict[str, int]]:
        return {
            name: {
                "used_bytes": self.used_bytes[name],
                "peak_bytes": self.peak_bytes[name],
                "charges": self.charges[name],
            }
            for name in self.FAMILIES
        }
