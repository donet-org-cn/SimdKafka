"""Alternate two standalone .NET releases on Linux, using only fresh temporary data."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import json
import math
import os
from pathlib import Path
import socket
import statistics
import struct
import subprocess
import tempfile
import time

from distributed_kafka_bench import ProcessMonitor, digest, pull
from kafka_wire_bench import Peer, batch, create_topic, frame, wire_string

PARTS, RECORDS, SIZE = 8, 32, 1024
FIXTURE = 200_000


@contextmanager
def serve(dll, data):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    start = time.perf_counter()
    process = subprocess.Popen(["dotnet", dll, "--listen", f"127.0.0.1:{port}", "--data", data,
                                "--no-auto-create"], stdout=subprocess.DEVNULL)
    try:
        while True:
            if process.poll() is not None or time.perf_counter() - start > 60:
                raise RuntimeError(f"startup failure: {dll}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    break
            except ConnectionRefusedError:
                time.sleep(.002)
        yield port, process.pid, round((time.perf_counter() - start) * 1000, 2)
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                if process.wait(timeout=15):
                    raise RuntimeError("broker exited unsuccessfully")
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise


def measure(pid, count, run):
    monitor = ProcessMonitor(pid)
    start = time.perf_counter()
    try:
        samples = run()
    finally:
        elapsed = time.perf_counter() - start
        metrics = monitor.finish()
    samples.sort()
    return dict(rate=round(count / elapsed), cpu_s=metrics["cpu_seconds"], rss_mib=metrics["rss_peak_mib"],
                p95_ms=round(samples[math.ceil(.95 * len(samples)) - 1] / 1e6, 3))


def write(port, topic, partitions, variants, iterations):
    name = wire_string(topic)
    header = struct.pack("!hhii", -1, -1, 10000, 1) + name + struct.pack("!i", len(partitions))
    frames = [frame(0, 8, header + b"".join(struct.pack("!ii", p, len(items[p])) + items[p]
                                           for p in partitions)) for items in variants]
    samples = []
    with closing(Peer(port)) as peer:
        for i in range(iterations):
            start = time.perf_counter_ns()
            response = peer.call(frames[i % len(frames)])
            samples.append(time.perf_counter_ns() - start)
            for j, p in enumerate(partitions):
                if struct.unpack_from("!ihq", response, 8 + len(name) + 36 * j) != (p, 0, i * RECORDS):
                    raise RuntimeError(f"unexpected Produce result for partition {p} request {i}")
    return samples


def read(port, topic, hashes, iterations):
    def worker(p):
        rows, samples, _ = pull(port, "127.0.0.1", topic, p, iterations * RECORDS)
        expected = [(p, i * RECORDS, hashes[i % len(hashes)][p]) for i in range(iterations)]
        if rows != expected:
            raise RuntimeError(f"offset or digest mismatch in {topic!r} partition {p}")
        return samples

    with ThreadPoolExecutor(max_workers=PARTS) as pool:
        return [s for result in pool.map(worker, range(PARTS)) for s in result]


def empty_fetch(port, pid):
    topic = b"idle"
    fields = struct.pack("!iiiib", -1, 0, 0, 1048576, 0)
    parts = b"".join(struct.pack("!iqqi", p, 0, -1, 65536) for p in range(64))
    full = frame(1, 7, fields + struct.pack("!iii", 0, 0, 1) + wire_string(topic) +
                 struct.pack("!i", 64) + parts + struct.pack("!i", 0))
    with closing(Peer(port)) as peer:
        create_topic(peer, topic, 64)
        _, error, session, topics = struct.unpack_from("!ihii", peer.call(full))
        if error or topics != 1:
            raise RuntimeError("initial Fetch failed")
        volume = 0

        def poll():
            nonlocal volume
            samples = []
            for i in range(1, 5001):
                request = frame(1, 7, fields + struct.pack("!iiii", session, i, 0, 0)) if session else full
                start = time.perf_counter_ns()
                response = peer.call(request)
                samples.append(time.perf_counter_ns() - start)
                if struct.unpack_from("!ihii", response) != (0, 0, session, 0 if session else 1):
                    raise RuntimeError("unexpected incremental Fetch response")
                volume += len(request) + len(response) + 8
            return samples

        result = measure(pid, 5000, poll)
        result["bytes_per_poll"] = volume // 5000
        return result


def exercise(dll, root, variants, iterations):
    hashes = [[digest(b) for b in v] for v in variants]
    output = {}
    with serve(dll, root) as (port, pid, _):
        for topic in [b"warm", b"multi", b"concurrent"]:
            with closing(Peer(port)) as peer:
                create_topic(peer, topic, PARTS)
        write(port, b"warm", range(PARTS), variants, 24)
        read(port, b"warm", hashes, 24)
        count = iterations * PARTS * RECORDS
        output["multi"] = measure(pid, count, lambda: write(port, b"multi", range(PARTS), variants, iterations))

        def independent():
            with ThreadPoolExecutor(max_workers=PARTS) as pool:
                jobs = [pool.submit(write, port, b"concurrent", [p], variants, iterations) for p in range(PARTS)]
                return [s for job in jobs for s in job.result()]

        output["concurrent"] = measure(pid, count, independent)
        output["verified_fetch"] = measure(pid, count * 2, lambda:
                                           read(port, b"multi", hashes, iterations) +
                                           read(port, b"concurrent", hashes, iterations))
        output["idle"] = empty_fetch(port, pid)
    with serve(dll, root) as (port, _, _):
        for topic in [b"multi", b"concurrent"]:
            read(port, topic, hashes, iterations)
    return output


def fixture(dll, root):
    with serve(dll, root) as (port, _, _), closing(Peer(port)) as peer:
        create_topic(peer, b"fixture", 1)
    path, = root.glob("*/0.log")
    if path.stat().st_size:
        raise RuntimeError("fixture requires a new empty log")
    # Synthetic startup-only fixture. Batch CRC excludes the offset and leader epoch.
    item = bytearray(batch(1, 128))
    with path.open("ab", buffering=1024 * 1024) as f:
        for i in range(FIXTURE):
            struct.pack_into("!q", item, 0, i)
            struct.pack_into("!i", item, 12, 0)
            f.write(item)
        f.flush()
        os.fsync(f.fileno())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--iterations", type=int, default=192)
    args = parser.parse_args()
    versions = [("baseline", args.baseline), ("candidate", args.candidate)]
    variants = [[batch(RECORDS, SIZE, struct.pack("!ii", i, p) + b"x" * (SIZE - 8))
                 for p in range(PARTS)] for i in range(8)]
    results = {key: [] for key, _ in versions}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "startup"
        fixture(args.baseline, path)
        for i in range(args.rounds):
            for key, dll in versions:
                with tempfile.TemporaryDirectory() as data:
                    output = exercise(dll, Path(data), variants, args.iterations)
                with serve(dll, path) as (port, _, ms):
                    with closing(Peer(port)) as client:
                        name = wire_string(b"fixture")
                        body = struct.pack("!ibi", -1, 0, 1) + name + struct.pack("!iiiq", 1, 0, -1, -1)
                        if struct.unpack_from("!h8xq", client.call(frame(2, 5, body)), 16 + len(name)) != (0, FIXTURE):
                            raise RuntimeError("startup log end mismatch")
                    output["startup"] = {"ms": ms}
                results[key].append(output)
                print(json.dumps(dict(round=i + 1, version=key, **output)), flush=True)
            versions.reverse()
    for key, rows in results.items():
        medians = {phase: {metric: statistics.median(r[phase][metric] for r in rows)
                           for metric in metrics} for phase, metrics in rows[0].items()}
        print(json.dumps(dict(version=key, median=medians)), flush=True)


if __name__ == "__main__":
    main()
