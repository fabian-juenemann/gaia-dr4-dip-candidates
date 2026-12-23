"""Gaia DR4 epoch radial velocities for the stars of a table.

python follow_up/fetch_rv.py STARS_V2.csv OUT_FOLDER [--files N] [--threads 12]
CAREFUL: this loads about 320 GB from the public Gaia archive. With --files 1 it stops after one file of each table. Needs pyarrow.

STARS_V2.csv needs only the columns star and source_id. Reads the public ESA files RvsEpochParametersSingle and RvsEpochParametersDouble.
Every request asks for whole columns of a file with 100,000 or more stars, never for one star, so nothing about your stars leaves your
computer. Writes one CSV per table, sorted by star and time, and done.json with the counts. A file that is done is not loaded again.
Nothing is judged here, invalid values stay in with their flag.
"""
import argparse, csv, io, json, re, sys, threading, time, urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import numpy as np, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

ROOT = "https://cdn.gea.esac.esa.int/Gaia/gdr4/Spectroscopy/"
SKIP = {"solution_id"}


def web(url, span=None):
    head = {"User-Agent": "python-urllib"} | ({"Range": f"bytes={span[0]}-{span[1]}"} if span else {})
    for turn in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=head), timeout=60) as r:
                data = r.read()
            if span and len(data) != span[1] - span[0] + 1:
                raise OSError("short answer")
            return data
        except OSError:
            if turn == 4:
                raise
            time.sleep(2 * (turn + 1))


class Remote(io.RawIOBase):
    """A file on the web, read by ranges. The last 256 kB are kept, they hold the table of contents."""
    def __init__(self, url, size):
        self.url, self.size, self.at, self.loaded = url, size, 0, 0
        self.tail_from = max(0, size - 262144)
        self.tail = web(url, (self.tail_from, size - 1))
    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.at
    def seek(self, to, whence=0):
        self.at = to + (0 if whence == 0 else self.at if whence == 1 else self.size)
        return self.at
    def read(self, n=-1):
        end = self.size if n is None or n < 0 else min(self.size, self.at + n)
        if end <= self.at:
            return b""
        data = self.tail[self.at - self.tail_from:end - self.tail_from] if self.at >= self.tail_from else web(self.url, (self.at, end - 1))
        self.loaded += len(data)
        self.at = end
        return data


def one(url, size, ids):
    """The rows of our stars in one file, or None when the range of the file holds none."""
    f = Remote(url, size)
    q = pq.ParquetFile(pa.PythonFile(f, "r"))
    at = q.schema_arrow.names.index("source_id")
    stat = [q.metadata.row_group(i).column(at).statistics for i in range(q.metadata.num_row_groups)]
    if all(s is not None and s.has_min_max for s in stat):
        lo, hi = min(s.min for s in stat), max(s.max for s in stat)
        if not ((ids >= lo) & (ids <= hi)).any():
            return None, q.metadata.num_rows, f.loaded
    mask = pc.is_in(q.read(columns=["source_id"]).column(0), value_set=pa.array(ids))
    if not pc.any(mask).as_py():
        return None, q.metadata.num_rows, f.loaded
    keep = pc.indices_nonzero(mask)
    cols = [c for c in q.schema_arrow.names if c not in SKIP]
    return pa.table({c: q.read(columns=[c]).column(0).take(keep) for c in cols}), q.metadata.num_rows, f.loaded


def main():
    a = argparse.ArgumentParser()
    a.add_argument("stars"), a.add_argument("out", type=Path), a.add_argument("--files", type=int), a.add_argument("--threads", type=int, default=12)
    a = a.parse_args()
    number = {int(r["source_id"]): int(r["star"]) for r in csv.DictReader(open(a.stars, encoding="utf-8", newline=""))}
    ids = np.array(sorted(number), dtype=np.int64)
    result = {}
    for name in ("RvsEpochParametersDouble", "RvsEpochParametersSingle"):
        parts = a.out / name
        parts.mkdir(parents=True, exist_ok=True)
        todo = [(m.group(1), int(m.group(2))) for l in web(ROOT + name + "/_data_file_sizes.txt").decode().splitlines() if (m := re.search(r"(data/\S+\.parquet)\s+(\d+)", l))][:a.files]
        have = set(json.loads((parts / "seen.json").read_text())) if (parts / "seen.json").exists() else set()
        begin, loaded, rows, n, lock = time.time(), 0, 0, 0, threading.Lock()
        with ThreadPoolExecutor(a.threads) as pool:
            jobs = {pool.submit(one, f"{ROOT}{name}/{p}", s, ids): p for p, s in todo if p not in have}
            for job in as_completed(jobs):
                table, count, size = job.result()
                p, loaded, rows, n = jobs[job], loaded + size, rows + count, n + 1
                if table is not None:
                    pq.write_table(table, parts / (p.rsplit("/", 1)[1]))
                have.add(p)
                if n % 100 == 0 or n == len(jobs):
                    (parts / "seen.json").write_text(json.dumps(sorted(have)))
                    print(time.strftime("%H:%M:%S"), name, n, "of", len(jobs), "files", round(loaded / 1e9, 1), "GB", round((time.time() - begin) / 60, 1), "min", flush=True)
        found = [pq.read_table(p) for p in sorted(parts.glob("*.parquet"))]
        if found:
            t = pa.concat_tables(found, promote_options="permissive").to_pylist()
            t.sort(key=lambda r: (number[r["source_id"]], r.get("obs_time_rv") or 0))
            with open(a.out / f"{name}.csv", "w", encoding="utf-8", newline="") as h:
                w = csv.writer(h, lineterminator="\n")
                w.writerow(["star"] + [c for c in t[0]])
                w.writerows([number[r["source_id"]], *r.values()] for r in t)
            result[name] = {"files": len(have), "rows": len(t), "stars": len({r["source_id"] for r in t})}
    (a.out / "done.json").write_text(json.dumps(result))
    print("RV DONE", result)


if __name__ == "__main__":
    main()
