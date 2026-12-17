"""Measure the fixed release run-list pilot, with DZA as the only archive route."""

if __name__ == "__main__":
    from cat1.fetch_dza_pilot import cli

    raise SystemExit(cli())

import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager, redirect_stdout
import json
import math
from pathlib import Path
import sys
import tarfile
from time import monotonic

import pyarrow as pa
import pyarrow.parquet as pq

from tools.backup_manifest import OutputMembers, staged_output
from . import AcquisitionProgress, dza_runlist, egress, fetch_bulk as bulk, fetch_dza as dza, fetch_esa as esa


PRODUCTS = tuple(sorted(egress.DZA_PRODUCTS))
ERRORS = (OSError, ValueError, TypeError, KeyError, tarfile.TarError, bulk.StreamError,
          egress.RequestException, pa.ArrowException)
OUTPUTS = OutputMembers(required=("summary.json", "log.parquet", "af.parquet", "ast.parquet"))
METRICS = ("duration_seconds", "bytes_read", "requests")
# PIPELINE.md, DZA pilot exit protocol, records the dated provenance for this code.
EXIT_ESTIMATE_UNAVAILABLE = 3


@contextmanager
def measure_overhead(ranges, overhead):
    before = ranges.session.dza_pilot_usage()
    start = monotonic()
    try:
        yield
    finally:
        overhead["duration_seconds"] += monotonic() - start
        after = ranges.session.dza_pilot_usage()
        for field in ("bytes_read", "requests"):
            overhead[field] += after[field] - before[field]


def collect(ranges, ids, progress):
    results = {}
    inventory_work = dict.fromkeys(METRICS, 0)
    index_work = {product: dict.fromkeys(METRICS, 0) for product in PRODUCTS}
    inventory, tiles_pilot = None, 0

    def save(product, sid, url, region, rows, error, traces, used):
        if error:
            rows = []
        log = dza.receipt(product, sid, url, region, rows, error, traces, used)
        results[product, sid] = log, [dict(row, endpoint="dza", source_url=url) for row in rows]
        progress.complete(failed=log["status"] == esa.FAILED)

    stopped = None
    try:
        ranges.select(PRODUCTS[0], ids)
        with measure_overhead(ranges, inventory_work):
            inventory = dza.regions(ranges)
        tiles = defaultdict(list)
        for sid in sorted(ids):
            tiles[bulk.longest_region(sid, inventory)].append(sid)
        unmatched = tiles.pop(None, [])
        tiles_pilot = len(tiles)
        for product in PRODUCTS:
            for sid in unmatched:
                save(product, sid, dza.REGIONS, None, [], "no region matches source_id", [], 0)
            for region, selected in sorted(tiles.items()):
                tile = dza.Tile(product, region)
                before = ranges.used
                ranges.select(product, selected)
                try:
                    with measure_overhead(ranges, index_work[product]):
                        total, members = dza.validate_index(dza.tar_index(ranges, tile), tile)
                        plans = [dza.member_plan(ranges, tile, total, member, selected) for member in members]
                    rows, errors, traces = dza.scan_tile(ranges, tile, total, plans, selected, {})
                except (esa.VolumeStop, egress.Denied):
                    raise
                except ERRORS as exc:
                    for sid in selected:
                        save(product, sid, tile.url, region, [], type(exc).__name__, [], ranges.used - before)
                    continue
                for sid in selected:
                    save(product, sid, tile.url, region, rows[sid], errors.get(sid), traces[sid], ranges.used - before)
    except ERRORS as exc:
        stopped = f"policy: {exc}" if isinstance(exc, (egress.Denied, esa.VolumeStop)) else type(exc).__name__
        for product in PRODUCTS:
            for sid in ids:
                if (product, sid) not in results:
                    save(product, sid, None, None, [], f"pilot stopped: {stopped}", [], 0)
    return results, stopped, inventory, tiles_pilot, inventory_work, index_work


def write_results(out, results, ids):
    logs = [results[product, sid][0] for product in PRODUCTS for sid in ids]
    science_rows = {}
    for product in PRODUCTS:
        schema = esa.SCHEMAS[product].append(pa.field("endpoint", pa.string(), nullable=False))
        schema = schema.append(pa.field("source_url", pa.string(), nullable=False))
        rows = []
        for sid in ids:
            log, selected = results[product, sid]
            if any(row["source_id"] != sid or row["source_url"] != log["url"] for row in selected):
                raise ValueError("Unexpected DZA pilot row identity or provenance")
            rows.extend(selected)
        path = out / f"{product}.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
        science_rows[product] = pq.read_metadata(path).num_rows
        if science_rows[product] != sum(results[product, sid][0]["rows"] for sid in ids):
            raise ValueError("DZA pilot science row count differs from receipts")
    path = out / "log.parquet"
    pq.write_table(pa.Table.from_pylist(logs, schema=esa.LOG_SCHEMA), path)
    stored = pq.read_table(path, columns=["product", "source_id", "status"])
    actual = stored.to_pylist()
    if stored.num_rows != len(logs) or {(r["product"], r["source_id"]) for r in actual} != results.keys():
        raise ValueError("DZA pilot receipt coverage differs from the selection")
    status = {product: Counter() for product in PRODUCTS}
    for row in actual:
        status[row["product"]][row["status"]] += 1
    return status, science_rows


def cost_eur(seconds, bytes_read, eur_per_hour, eur_per_gb):
    cost = seconds / 3600 * eur_per_hour + bytes_read / esa.GB * eur_per_gb
    if not math.isfinite(cost):
        raise ValueError("DZA pilot costing assumptions overflow")
    return cost


def extrapolate(inventory, indexes, source, sources, target, tiles_pilot, tiles_full, rates):
    def scale(work, numerator, denominator):
        factor = numerator / denominator
        seconds = work["duration_seconds"] * factor
        bytes_read = round(work["bytes_read"] * factor)
        # Python Language Reference, Binary arithmetic: "floor division of integers
        # results in an integer". Negating floor of the negated ratio gives ceiling.
        requests = -(-work["requests"] * numerator // denominator)
        return dict(duration_seconds=seconds, bytes_read=bytes_read, requests=requests,
                    cost_eur=cost_eur(seconds, bytes_read, *rates))

    source_full = scale(source, target, sources)
    tile_full = {p: dict(scale(indexes[p], tiles_full, tiles_pilot),
                         tiles_pilot=tiles_pilot, tiles_full=tiles_full) for p in PRODUCTS}
    totals = {metric: sum(part[metric] for part in (inventory, *tile_full.values(), source_full))
              for metric in (*METRICS, "cost_eur")}
    return dict(sources=target, region_inventory=inventory, tile_index=tile_full, source_work=source_full,
                **totals)


def run(mode, path, maximum, eur_per_hour, eur_per_gb):
    if mode == "full":
        egress.refuse_dza_full()
    if mode != "pilot":
        raise egress.Denied("Explicit DZA run-list pilot mode is required")
    if (type(maximum) is not int or maximum <= 0
            or any(not math.isfinite(rate) or rate < 0 for rate in (eur_per_hour, eur_per_gb))):
        raise ValueError("DZA pilot requires a positive byte cap and finite nonnegative rates")
    setup_started = monotonic()
    with egress.Session("dza_range", request_log=egress.DZA_REQUEST_LOG, dza_mode=mode,
                        dza_runlist=path) as session:
        ids, quotas, digest, raw_rows, full_ids = session.dza_pilot_selection()
        destination = egress.DZA_REQUEST_LOG.parent / "dza_pilot" / session.dza_pilot_usage()["run_id"]
        if any(parent.is_symlink() for parent in destination.parents):
            raise egress.Denied("DZA pilot output path cannot contain a symlink")
        with staged_output(destination, members=OUTPUTS) as out:
            out.mkdir(parents=True, mode=0o700)
            ranges = dza.Ranges(session, maximum)
            session._claim_dza_pilot_once()
            with redirect_stdout(sys.stderr), AcquisitionProgress("dza/run-list-pilot", len(ids) * len(PRODUCTS)) as progress:
                progress.interval = 10
                started = monotonic()
                results, stopped, inventory, tiles_pilot, inventory_work, index_work = collect(ranges, ids, progress)
                duration = monotonic() - started
            status, science_rows = write_results(out, results, ids)
            usage = session.dza_pilot_usage()
            rates = eur_per_hour, eur_per_gb
            measured = (inventory_work, *index_work.values())
            source = {key: value - sum(part[key] for part in measured)
                      for key, value in dict(duration_seconds=duration, bytes_read=usage["bytes_read"],
                                             requests=usage["requests"]).items()}
            # r269 LOW 2 and the prior clamp at b4fe4e7: elapsed work cannot
            # be negative. Independently rounded time sums can exceed the total.
            source["duration_seconds"] = max(0.0, source["duration_seconds"])
            for part in (*measured, source):
                part["cost_eur"] = cost_eur(part["duration_seconds"], part["bytes_read"], *rates)
            failed = sum(counts.get(esa.FAILED, 0) for counts in status.values())
            complete = failed == 0 and stopped is None and usage["requests"] > 0 and tiles_pilot > 0
            # Both products use the same observed region inventory. Resolve the
            # full roster locally, outside the measured pilot collection.
            regions = Counter(bulk.longest_region(sid, inventory) for sid in full_ids) if inventory is not None else None
            full_unmapped = regions.pop(None, 0) if regions is not None else None
            available = complete and full_unmapped == 0
            summary = dict(
                stage="dza_release_run_list_pilot", status="COMPLETE" if complete else "FAILED",
                duration_seconds=duration, setup_seconds=started - setup_started,
                cost_eur=cost_eur(duration, usage["bytes_read"], *rates),
                region_inventory=inventory_work, tile_index=index_work, full_sources_without_region=full_unmapped,
                source_work=source, **usage, charged_bytes=ranges.charged, max_bytes=maximum,
                sources=len(ids), source_product_slots=len(ids) * len(PRODUCTS),
                release_run_list_sources=len(full_ids),
                run_list_sha256=digest, run_list_raw_rows=raw_rows, seed=dza_runlist.PILOT_SEED,
                strata=[dict(sky_base_pixel=sky, g_bin=g, sources=slots)
                        for (sky, g), slots in sorted(quotas.items())],
                receipt_status_by_product=status, science_rows_by_product=science_rows,
                errors=dict(failed_source_products=failed, range_attempt_errors=dict(ranges.attempt_errors),
                            stop_reason=stopped),
                costing=dict(eur_per_hour=eur_per_hour, eur_per_decimal_gb_read=eur_per_gb,
                             method="estimate from one pilot, not an upper bound: fixed inventory, "
                                    "linear per product tile count for indexing and per source for source work"),
                estimate=None, estimate_status="AVAILABLE" if available else "UNAVAILABLE",
                estimate_unavailable_reason=None,
                request_log=egress.DZA_REQUEST_LOG.name + "/", request_log_base="work_out",
                source_product_log="log.parquet",
            )
            if complete:
                source.update(seconds_per_source=source["duration_seconds"] / len(ids),
                              cost_eur_per_source=source["cost_eur"] / len(ids))
            if available:
                summary["estimate"] = extrapolate(inventory_work, index_work, source, len(ids), len(full_ids),
                                                  tiles_pilot, len(regions), rates)
            else:
                summary["estimate_unavailable_reason"] = (
                    "Full run list has sources outside the observed inventory" if complete else "Pilot coverage incomplete")
            summary_path = out / "summary.json"
            summary_path.write_text(json.dumps(summary, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
            return json.loads(summary_path.read_bytes())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("pilot", "full"), required=True)
    parser.add_argument("--run-list", type=Path)
    parser.add_argument("--max-gb", type=float)
    parser.add_argument("--eur-per-hour", type=float)
    parser.add_argument("--eur-per-gb", type=float)
    args = parser.parse_args(argv)
    if args.mode == "full":
        egress.refuse_dza_full()
    if any(value is None for value in (args.run_list, args.max_gb, args.eur_per_hour, args.eur_per_gb)):
        parser.error("pilot needs --run-list, --max-gb, --eur-per-hour and --eur-per-gb")
    max_bytes = args.max_gb * esa.GB
    if not math.isfinite(max_bytes) or max_bytes < 1:
        parser.error("--max-gb must permit at least one byte")
    summary = run(args.mode, args.run_list, int(max_bytes), args.eur_per_hour, args.eur_per_gb)
    print(json.dumps(summary, sort_keys=True))
    if (summary["errors"]["stop_reason"] or "").startswith("policy: "):
        return 2
    if summary["status"] != "COMPLETE":
        return 1
    if summary["estimate_status"] == "UNAVAILABLE":
        return EXIT_ESTIMATE_UNAVAILABLE
    return int(summary["estimate_status"] != "AVAILABLE")


def cli():
    try:
        return main()
    except egress.Denied as exc:
        print(str(exc), file=sys.stderr)
        return 2
