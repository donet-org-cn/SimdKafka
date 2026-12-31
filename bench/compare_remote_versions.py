"""Compare isolated SimdKafka builds on Linux with two remote load generators.

Run control on the broker host with --clients IP1 IP2 --builds DIR1 DIR2 DIR2 DIR1.
Run work --node 0 and work --node 1 on the clients. Pass --host BROKER_IP to all.
All builds must be trusted directories containing SimdKafka.dll. Use a private network.
"""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, ExitStack
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

from distributed_kafka_bench import Link, ProcessMonitor, connect, digest, pull, put, stats, verify
from kafka_wire_bench import Peer, batch, create_topic, wait_for_leaders


def work(args):
    with closing(connect(args)) as link:
        link.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        link.send({"node": args.node})
        plan = link.receive()
        n, parts, size = plan["workers"], plan["partitions"], plan["size"]
        data = []
        for w in range(n):
            values = [batch(plan["records"], size, struct.pack("!iii", args.node, w, i).ljust(size, b"X"))
                      for i in range(plan["batches"])]
            data.append((values, list(map(digest, values))))
        link.send({"ready": True})
        with ThreadPoolExecutor(max_workers=n + parts // 2) as pool:
            while True:
                cmd = link.receive()
                mode = cmd["phase"]
                if mode == "stop":
                    return
                topic, count = cmd["topic"].encode(), cmd["count"]
                target = 2 * n // parts * count * plan["records"]
                tasks = []
                if mode != "fetch":
                    tasks.extend((True, w, (args.node * n + w) % parts) for w in range(n))
                if mode != "produce":
                    tasks.extend((False, 0, p) for p in range(args.node, parts, 2))
                ready = threading.Barrier(len(tasks) + 1, timeout=30)
                go = threading.Event()

                def execute(writer, w, p):
                    with closing(Peer(args.port, args.host)) as peer:
                        ready.wait()
                        if not go.wait(60):
                            raise TimeoutError("no start signal")
                        marks = [] if mode == "mixed" else None
                        if writer:
                            encoded, checksums = data[w]
                            written, times = put(args.port, args.host, topic, p, encoded[:count], checksums[:count],
                                                 peer=peer, starts=marks)
                            return written, times, marks, 0
                        started = time.thread_time_ns()
                        first, times = None, []
                        for _ in range(cmd["passes"]):
                            rows, samples, _ = pull(args.port, args.host, topic, p, target,
                                                    mixed=mode == "mixed", peer=peer, whole_batches=True, arrivals=marks)
                            if first is None:
                                first = rows
                            elif first != rows:
                                raise RuntimeError(f"partition {p} changed between scans")
                            times.extend(samples)
                        return first, times, marks, time.thread_time_ns() - started

                jobs = [(writer, pool.submit(execute, writer, w, p)) for writer, w, p in tasks]
                ready.wait()
                link.send({"ready": True})
                if not link.receive().get("go"):
                    raise RuntimeError("missing start signal")
                go.set()
                results = [(writer, job.result()) for writer, job in jobs]
                link.send({"done": True})
                if not link.receive().get("end"):
                    raise RuntimeError("missing finish signal")
                reply = {"reader_cpu_ns": sum(cpu for _, (_, _, _, cpu) in results)}
                for write, key in [(True, "write"), (False, "read")]:
                    reply[key] = [row for writer, (rows, _, _, _) in results if writer == write for row in rows]
                    reply[key + "_ns"] = [t for writer, (_, times, _, _) in results if writer == write for t in times]
                if mode == "mixed":
                    # Only compare clocks on the same client. A reader can observe a
                    # committed batch before the writer gets its acknowledgement.
                    arrivals = {(p, offset): t for writer, (_, _, marks, _) in results if not writer
                                for p, offset, t in marks}
                    delays = [arrivals[p, offset] - t for writer, (_, _, marks, _) in results if writer
                              for p, offset, t in marks if p % 2 == args.node]
                    if any(t < 0 for t in delays):
                        raise RuntimeError("negative delivery latency")
                    reply["delivery_ns"] = delays
                link.send(reply)


def cpu(line):
    fields = line.rsplit(")", 1)[1].split()
    return [int(fields[i]) / os.sysconf("SC_CLK_TCK") for i in (11, 12)]


def sample(pid, device):
    proc = Path(f"/proc/{pid}")
    threads = {}
    for stat in (proc / "task").glob("*/stat"):
        try:
            line = stat.read_text()
            threads[stat.parent.name] = (line.split("(", 1)[1].rsplit(")", 1)[0], cpu(line))
        except (FileNotFoundError, ProcessLookupError):
            pass
    counters = {}
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if parts[2] == device and len(parts) >= 20:
            counters.update(writes=int(parts[7]), write_ms=int(parts[10]), flushes=int(parts[18]),
                            flush_ms=int(parts[19]), busy_ms=int(parts[12]))
    snmp = Path("/proc/net/snmp").read_text().splitlines()
    tcp = [line.split() for line in snmp if line.startswith("Tcp:")]
    counters["retransmits"] = int(tcp[1][tcp[0].index("RetransSegs")])
    return threads, counters, cpu((proc / "stat").read_text())


def phase(args, links, pid, topic, mode, count, passes=1):
    for link in links:
        link.send(dict(phase=mode, topic=topic, count=count, passes=passes))
    for link in links:
        if not link.receive().get("ready"):
            raise RuntimeError("worker failed to initialize")
    monitor = ProcessMonitor(pid)
    try:
        before, counters, (user, system) = sample(pid, args.device)
        start = time.monotonic()
        for link in links:
            link.send({"go": True})
        for link in links:
            if not link.receive().get("done"):
                raise RuntimeError("worker failed")
        elapsed = time.monotonic() - start
        after, current, (u, s) = sample(pid, args.device)
    finally:
        mem = monitor.finish()
    for link in links:
        link.send({"end": True})
    replies = [link.receive() for link in links]
    by_thread = defaultdict(lambda: [0, 0])
    for tid, (name, times) in after.items():
        for i, value in enumerate(times):
            by_thread[name][i] += value - before.get(tid, (None, (0, 0)))[1][i]
    records = 2 * args.workers * count * args.records * passes
    result = dict(phase=mode, seconds=round(elapsed, 6), records=records, rps=round(records / elapsed),
                  user=round(u - user, 3), system=round(s - system, 3), rss=mem["rss_peak_mib"],
                  threads={k: [round(t, 3) for t in v] for k, v in by_thread.items() if sum(v) > 0},
                  peak_kernel_1s_cores=mem["kernel_peak_1s_cores"],
                  reader_cpu_seconds=round(sum(reply["reader_cpu_ns"] for reply in replies) / 1e9, 5),
                  host={k: v - counters[k] for k, v in current.items()})
    for key in ("write", "read", "delivery"):
        times = [t for reply in replies for t in reply.get(key + "_ns", [])]
        if times:
            result[key] = dict(stats(times), max_ms=round(max(times) / 1e6, 3), requests=len(times),
                               sum_seconds=round(sum(times) / 1e9, 5))
    return result, [r for node in replies for r in node["write"]], [r for node in replies for r in node["read"]]


@contextmanager
def broker(args, build):
    with tempfile.TemporaryDirectory(dir=".") as root, tempfile.TemporaryFile() as log:
        with socket.socket() as check:
            check.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            check.bind((args.host, args.port))
        proc = subprocess.Popen(["dotnet", str(Path(build) / "SimdKafka.dll"),
                                 "--listen", f"{args.host}:{args.port}", "--data", root, "--no-auto-create"],
                                stdout=log, stderr=log)
        try:
            for _ in range(150):
                if proc.poll() is not None:
                    break
                try:
                    with socket.create_connection((args.host, args.port), 1):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise TimeoutError("broker startup")
            if proc.poll() is not None:
                raise RuntimeError("broker exited")
            yield proc.pid
        except BaseException:
            log.seek(0)
            print(log.read().decode(errors="replace"), file=sys.stderr)
            raise
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def control(args):
    with ExitStack() as stack:
        server = stack.enter_context(socket.socket())
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((args.host, args.control_port))
        server.listen(2)
        server.settimeout(120)
        clients = {}
        for _ in range(2):
            sock, address = server.accept()
            sock.settimeout(360)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            link = stack.enter_context(closing(Link(sock)))
            node = link.receive()["node"]
            if node not in (0, 1) or node in clients or address[0] != args.clients[node]:
                raise RuntimeError("unexpected load generator")
            clients[node] = link
            link.send(dict(workers=args.workers, partitions=args.partitions, batches=args.batches,
                           records=args.records, size=args.size))
        links = list(clients.values())
        for link in links:
            if not link.receive().get("ready"):
                raise RuntimeError("data preparation failed")
        for run, build in enumerate(args.builds, 1):
            with broker(args, build) as pid:
                for i in range(args.rounds + 1):
                    count = args.batches if i else min(args.batches, 32)
                    for mixed in (False, True):
                        if (i == 0 and mixed) or (i and args.mode not in ("both", "mixed" if mixed else "separate")):
                            continue
                        topic = f"verify-{i}-{int(mixed)}"
                        with closing(Peer(args.port, args.host)) as admin:
                            create_topic(admin, topic.encode(), args.partitions)
                            wait_for_leaders(admin, topic.encode(), args.partitions)
                        if mixed:
                            result, written, read = phase(args, links, pid, topic, "mixed", count)
                            measurements = [result]
                        else:
                            write, written, _ = phase(args, links, pid, topic, "produce", count)
                            fetch, _, read = phase(args, links, pid, topic, "fetch", count, args.passes if i else 1)
                            measurements = [write, fetch]
                        verify(args, count, written, read)
                        print(json.dumps(dict(build=Path(build).name, run=run, iteration=i, batches_verified=len(read),
                                              results=measurements)), flush=True)
        for link in links:
            link.send({"phase": "stop"})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("role", choices=("control", "work"))
    cli.add_argument("--host", required=True)
    cli.add_argument("--port", type=int, default=29166)
    cli.add_argument("--control-port", type=int, default=29167)
    cli.add_argument("--clients", nargs=2)
    cli.add_argument("--node", type=int, choices=(0, 1))
    cli.add_argument("--builds", nargs="+")
    cli.add_argument("--device", default="sda")
    cli.add_argument("--workers", type=int, default=8)
    cli.add_argument("--partitions", type=int, default=4)
    cli.add_argument("--batches", type=int, default=128)
    cli.add_argument("--records", type=int, default=64)
    cli.add_argument("--size", type=int, default=1024)
    cli.add_argument("--passes", type=int, default=32)
    cli.add_argument("--rounds", type=int, default=1)
    cli.add_argument("--mode", choices=("both", "separate", "mixed"), default="both")
    cli.set_defaults(connect_timeout_seconds=90)
    options = cli.parse_args()
    if options.role == "work":
        if options.node is None:
            cli.error("work requires --node")
        work(options)
    else:
        if not options.clients or not options.builds or options.size < 12 or options.records * options.size > 900000 or (
                min(options.partitions, options.workers, options.batches, options.records, options.rounds, options.passes) < 1
                or options.partitions % 2 or 2 * options.workers % options.partitions):
            cli.error("invalid settings or missing --clients/--builds")
        control(options)
