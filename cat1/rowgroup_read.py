"""Read only the Parquet row groups of a pinned object that can hold wanted source_ids.

Owner permission 2026-12-11 (research/owner_answer_20261211_rowgroup_read_allowed.txt): EpochPhotometry
originals may be read by row group. The footer and the selected row-group byte spans are fetched with
generation-pinned ranged reads into a sparse local file. The returned file object raises on any read outside
the fetched spans, so a reader can never decode bytes that were not fetched (fail closed).
"""

from contextlib import contextmanager
from dataclasses import dataclass
import io
import os

import pyarrow.parquet as pq

from cat1 import fetch_esa_full as esa

# technical: first footer fetch size. A larger footer costs one more ranged read; the value cannot change a
# byte, because the footer length is read from the file's own last 8 bytes.
TAIL_BYTES = 1 << 16
MAGIC = b"PAR1"


class GuardedFile(io.RawIOBase):
    """Read-only view of a sparse file that allows reads only inside fetched spans."""

    def __init__(self, path, size, spans, name):
        super().__init__()
        self._fd, self._size, self._pos = os.open(path, os.O_RDONLY), size, 0
        self.spans, self.name = sorted(spans), name

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self._pos

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self._pos, io.SEEK_END: self._size}[whence]
        self._pos = base + offset
        return self._pos

    def readinto(self, buffer):
        end = min(self._pos + len(buffer), self._size)
        if end <= self._pos:
            return 0
        if not any(start <= self._pos and end <= stop for start, stop in self.spans):
            raise esa.IntegrityError(f"Read outside the fetched row-group spans of {self.name}: {self._pos}-{end}")
        data = os.pread(self._fd, end - self._pos, self._pos)
        buffer[:len(data)] = data
        self._pos += len(data)
        return len(data)

    def close(self):
        if not self.closed:
            os.close(self._fd)
        super().close()


@dataclass(frozen=True)
class RowGroupRead:
    file: GuardedFile
    row_groups: tuple
    bytes_read: int


def usable_statistics(parquet):
    """True only when every row group has int64 source_id min/max statistics."""
    names = [parquet.schema.column(i).path for i in range(len(parquet.schema))]
    if names.count("source_id") != 1:
        return False
    column = names.index("source_id")
    for i in range(parquet.num_row_groups):
        chunk = parquet.metadata.row_group(i).column(column)
        stats = chunk.statistics
        if (chunk.physical_type != "INT64" or stats is None or not stats.has_min_max
                or not stats.min <= stats.max):
            return False
    return True


def group_span(metadata, index):
    group = metadata.row_group(index)
    starts, ends = [], []
    for j in range(group.num_columns):
        chunk = group.column(j)
        start = chunk.dictionary_page_offset if chunk.has_dictionary_page else chunk.data_page_offset
        starts.append(start)
        ends.append(start + chunk.total_compressed_size)
    return min(starts), max(ends)


def merged(spans):
    out = []
    for start, stop in sorted(spans):
        if out and start <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], stop))
        else:
            out.append((start, stop))
    return out


@contextmanager
def rowgroup_read(copy_range, url, size, path, ids, name):
    """Yield a RowGroupRead, or None when source_id statistics are missing or unusable (caller reads whole).

    copy_range(url, start, end, sink) must write exactly bytes [start, end) of the pinned generation.
    """
    total = 0
    with open(path, "xb") as sparse:
        sparse.truncate(size)
        tail = min(size, TAIL_BYTES)
        sparse.seek(size - tail)
        total += copy_range(url, size - tail, size, sparse)
        sparse.flush()
        with open(path, "rb") as check:
            check.seek(size - 8)
            last = check.read(8)
        if last[4:] != MAGIC:
            raise esa.IntegrityError(f"No Parquet footer magic in {url}")
        footer = int.from_bytes(last[:4], "little") + 8
        if footer > size - len(MAGIC):
            raise esa.IntegrityError(f"Invalid Parquet footer length in {url}")
        if footer > tail:
            sparse.seek(size - footer)
            total += copy_range(url, size - footer, size - tail, sparse)
        footer_span = (size - max(footer, tail), size)
        with GuardedFile(path, size, [footer_span], name) as view, pq.ParquetFile(view) as parquet:
            if not usable_statistics(parquet):
                yield None
                return
            groups = tuple(esa.candidate_groups(parquet, sorted(ids)))
            spans = merged(group_span(parquet.metadata, i) for i in groups)
        for start, stop in spans:
            if not 0 <= start < stop <= size - footer:
                raise esa.IntegrityError(f"Row-group span outside the data pages of {url}")
            sparse.seek(start)
            total += copy_range(url, start, stop, sparse)
        sparse.flush()
    with GuardedFile(path, size, [*spans, footer_span], name) as view:
        yield RowGroupRead(view, groups, total)
