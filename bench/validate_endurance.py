"""Check the two completed comparison files strictly before a release. Uses only Python's standard library."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate(directory, broker, seconds, separate_every, passes, expected_clients=None):
    require((directory / "completed").is_file(), f"{broker} has no completion marker")
    require(not (directory / "error.log").read_bytes(), f"{broker} reported errors")
    results = (directory / "results.jsonl").read_bytes()
    rows = [json.loads(line) for line in results.splitlines()]
    require(len(rows) >= 2 and rows[-1]["broker"] == broker, f"{broker} missing results")
    totals = rows.pop()["endurance"]
    require(totals["seconds_requested"] == seconds and math.isfinite(totals["seconds_observed"]) and
            totals["seconds_observed"] >= seconds, f"{broker} duration mismatch")
    require(len(rows) == totals["rounds"], f"{broker} round count mismatch")
    seen = set()
    requests = {}
    unique, reads, lags = 0, 0, 0
    clients = rows[0]["clients"]
    require(len(clients) == 2 and (expected_clients is None or clients == expected_clients), "client mismatch")
    for i, row in enumerate(rows, 1):
        where = f"{broker} round {i}"
        require(row["round"] == i and row["broker"] == broker and
                row["topic"] == f"remote-{totals['run']}-{i}", f"{where} sequence mismatch")
        require(row["replication_factor"] == 1 and row["clients"] == clients, f"{where} setup changed")
        require(row["verified_batches"] == 16 * 128 and re.fullmatch("[0-9a-f]{64}", row["verified_sha256"]),
                f"{where} missing verification data")
        expected = {"produce", "fetch"} if separate_every and i % separate_every == 0 else {"mixed"}
        require(row.keys() & {"produce", "fetch", "mixed"} == expected, f"{where} load mismatch")
        seen |= expected
        unique += row["verified_batches"] * 64
        for phase in expected:
            data = row[phase]
            scans = passes if phase == "fetch" else 1
            require(data["passes"] == scans and data["records"] == scans * row["verified_batches"] * 64,
                    f"{where} {phase} volume mismatch")
            require(all(math.isfinite(data[k]) and data[k] > 0 for k in ("seconds", "records_per_sec", "rss_peak_mib"))
                    and 0 <= data["broker_kernel_seconds"] <= data["broker_cpu_seconds"], f"{where} invalid sampling")
            for rtt in ("produce_rtt", "fetch_rtt") if phase == "mixed" else (phase + "_rtt",):
                p = data[rtt]
                field = phase + (".put_ns" if rtt == "produce_rtt" else ".pull_ns")
                require(p["requests"] > 0 and (rtt != "produce_rtt" or p["requests"] == row["verified_batches"]),
                        f"{where} request count mismatch")
                requests[field] = requests.get(field, 0) + p["requests"]
                require(0 <= p["p50_ms"] <= p["p95_ms"] <= p["p99_ms"] and math.isfinite(p["p99_ms"]),
                        f"{where} invalid latency")
            if phase != "produce":
                reads += data["records"]
            lags += data["watermark_lags"]
    require(unique == totals["verified_records"], f"{broker} record count mismatch")
    require(totals["latencies"].keys() == requests.keys(), f"{broker} missing latency histogram")
    for field, count in requests.items():
        p = totals["latencies"][field]
        require(p["requests"] == count and 0 <= p["p50_ms"] <= p["p95_ms"] <= p["p99_ms"] <= p["p999_ms"]
                <= p["max_ms"] and math.isfinite(p["max_ms"]), f"{broker} invalid histogram for {field}")
    if separate_every > 1:
        require(seen == {"produce", "fetch", "mixed"}, f"{broker} missing workloads")
    require(not lags or broker == "Kafka-4.4.0", f"{broker} watermark inconsistency")
    print(json.dumps(dict(broker=broker, seconds=totals["seconds_observed"], rounds=len(rows),
                          verified_records=unique, verified_reads=reads, watermark_lags=lags,
                          results_sha256=hashlib.sha256(results).hexdigest())))
    return clients


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    cli.add_argument("--tier", choices=["check", "10m", "long"], default="long")
    cli.add_argument("--seconds", type=int, default=86400)
    cli.add_argument("--separate-every", type=int, default=4)
    cli.add_argument("--fetch-passes", type=int, default=16)
    args = cli.parse_args()
    clients = None
    for folder, name in [("simdkafka", "SimdKafka"), ("kafka", "Kafka-4.4.0")]:
        clients = validate(args.root / f"{args.tier}-{folder}", name, args.seconds,
                           args.separate_every, args.fetch_passes, clients)


if __name__ == "__main__":
    main()
