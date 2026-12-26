"""Disk-backed regrouping of a table too large to be decoded at once."""

from __future__ import annotations

import importlib
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Iterable, Sequence
from pathlib import Path
from types import TracebackType
from typing import Any, Self


class TableSpill:
    """Regroup unordered Arrow tables into consecutive ranges of one string key.

    Everything goes to a single file with an in-memory index of byte ranges, so the number of
    ranges is bounded neither by memory nor by the open file limit.
    """

    def __init__(self, path: Path, key: str, bounds: Sequence[str]) -> None:
        self.key = key
        self.bounds = bounds
        self._chunks: dict[int, list[tuple[int, int]]] = defaultdict(list)
        self._pa = importlib.import_module("pyarrow")
        self._compute = importlib.import_module("pyarrow.compute")
        path.touch(mode=0o600)
        self._file = path.open("r+b")

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._file.close()

    def add(self, table: Any) -> None:
        """Append rows, each to the range its key falls in."""
        if not table.num_rows:
            return
        pa, pc = self._pa, self._compute
        keys = table.column(self.key).combine_chunks()
        if keys.null_count:
            raise ValueError(f"{self.key} must be a non-empty string")
        encoded = keys.dictionary_encode()
        ranges = pa.array(
            [bisect_right(self.bounds, key) for key in encoded.dictionary.to_pylist()],
            pa.int64(),
        ).take(encoded.indices)
        order = pc.sort_indices(ranges)
        ordered = table.take(order).combine_chunks()
        start = 0
        for run in pc.value_counts(ranges.take(order)).to_pylist():
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, table.schema) as writer:
                # Copy the slice: IPC would otherwise be free to keep unrelated rows alive.
                writer.write_table(ordered.slice(start, run["counts"]))
            start += run["counts"]
            data = sink.getvalue()
            offset = self._file.seek(0, 2)
            self._file.write(data)
            self._chunks[run["values"]].append((offset, data.size))

    def read(self, index: int) -> Any | None:
        """Return the rows of one range, in the order they were added."""
        tables = []
        for offset, size in self._chunks.get(index, ()):
            self._file.seek(offset)
            tables.append(self._pa.ipc.open_stream(self._file.read(size)).read_all())
        return self._pa.concat_tables(tables) if tables else None


def range_bounds(keys: Iterable[str], size: int) -> list[str]:
    """Split keys into ranges of at most ``size`` distinct values."""
    return sorted(set(keys))[size::size]
