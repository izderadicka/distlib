#!/usr/bin/env python3
"""A group of `distlib run` processes on loopback, for measuring a large
catalogue: found, seed, restart one member, admit a newcomer, idle, and API
latency. Samples every process's CPU and memory from /proc every 5 s.

    bench/scale.py --binary target/release/distlib --dir ~/bench-scale --items 100000
"""

import argparse
import atexit
import concurrent.futures
import json
import os
import shutil
import signal
import subprocess
import threading
import time
import urllib.request
from pathlib import Path

FOUNDERS = 3
PLEDGE = 100_000_000_000
TICK = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")


class Node:
    def __init__(self, args, index: int):
        self.index = index
        self.binary = args.binary
        self.dir = args.dir / f"node{index}"
        self.net_port = 11500 + index
        self.api_port = 11600 + index
        self.process: subprocess.Popen | None = None
        self.token = ""
        self.member = ""
        self.log = None

    @property
    def name(self) -> str:
        return f"node{self.index}"

    def env(self) -> dict:
        return {
            **os.environ,
            "DISTLIB_DATA_DIR": str(self.dir),
            "DISTLIB_API__BIND_ADDR": f"127.0.0.1:{self.api_port}",
            "DISTLIB_NET__BIND_ADDR_V4": f"127.0.0.1:{self.net_port}",
            "DISTLIB_NET__RELAY_MODE": "disabled",
            "RUST_LOG": os.environ.get("RUST_LOG", "info"),
            # As the Docker image and the systemd unit set it.
            "MALLOC_ARENA_MAX": "2",
        }

    def cli(self, *args: str) -> str:
        done = subprocess.run(
            [str(self.binary), *args], env=self.env(), capture_output=True, text=True
        )
        if done.returncode != 0:
            raise RuntimeError(f"{self.name} {args}: {done.stderr.strip()[-2000:]}")
        return done.stdout

    def start(self, *args: str) -> float:
        self.log = open(self.dir / "node.log", "a")
        asked = time.monotonic()
        self.process = subprocess.Popen(
            [str(self.binary), "run", *args],
            env=self.env(),
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        return asked

    def stop(self, within: float = 120) -> float:
        """SIGTERM and wait; answers how long the shutdown took."""
        asked = time.monotonic()
        self.process.send_signal(signal.SIGTERM)
        try:
            self.process.wait(within)
        except subprocess.TimeoutExpired:
            print(f"  {self.name}: shutdown hung past {within} s; killed", flush=True)
            self.process.kill()
            self.process.wait()
        self.log.close()
        return time.monotonic() - asked

    def call(self, method: str, params: dict | None = None, timeout: float = 60):
        body = {"jsonrpc": "2.0", "id": 1, "method": method}
        if params is not None:
            body["params"] = params
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.api_port}/rpc",
            data=json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:
            answer = json.load(response)
        if "error" in answer:
            raise RuntimeError(f"{self.name} {method}: {answer['error']}")
        return answer["result"]

    def wait_api(self, within: float = 900) -> None:
        def answers():
            token = self.dir / "api.token"
            if not token.exists():
                return False
            self.token = token.read_text().strip()
            return self.call("node.status", timeout=5)

        until(f"{self.name}'s API", answers, within)

    def total(self) -> int:
        return self.call("library.list", {"limit": 1})["total"]


def until(what: str, check, within: float = 300, every: float = 0.5):
    deadline = time.monotonic() + within
    last = None
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except Exception as error:  # noqa: BLE001 - polled until it answers
            last = error
        time.sleep(every)
    raise TimeoutError(f"{what} within {within} s; last error: {last}")


class Sampler(threading.Thread):
    """Every 5 s: each running node's CPU (% of one core since the last
    sample), RSS and anonymous memory, written as JSON lines."""

    def __init__(self, nodes: list[Node], out: Path):
        super().__init__(daemon=True)
        self.nodes, self.out = nodes, open(out, "a")
        self.last: dict[int, tuple[float, int]] = {}
        self.phase = "start"

    def run(self):
        while True:
            now = time.monotonic()
            row = {"t": round(time.time()), "phase": self.phase}
            for node in self.nodes:
                if node.process is None or node.process.poll() is not None:
                    continue
                pid = node.process.pid
                try:
                    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
                    ticks = int(stat[11]) + int(stat[12])
                    status = dict(
                        line.split(":", 1) for line in Path(f"/proc/{pid}/status").read_text().splitlines()
                    )
                except (FileNotFoundError, ProcessLookupError):
                    continue
                if "VmRSS" not in status:  # exited, not yet reaped
                    continue
                previous = self.last.get(pid)
                self.last[pid] = (now, ticks)
                cpu = None
                if previous:
                    cpu = round(100 * (ticks - previous[1]) / TICK / (now - previous[0]), 1)
                row[node.name] = {
                    "cpu": cpu,
                    "rss_mib": int(status["VmRSS"].split()[0]) // 1024,
                    "anon_mib": int(status["RssAnon"].split()[0]) // 1024,
                }
            self.out.write(json.dumps(row) + "\n")
            self.out.flush()
            time.sleep(5)


def du_mib(path: Path) -> int:
    return int(subprocess.run(["du", "-sm", str(path)], capture_output=True, text=True).stdout.split()[0])


def prepare(nodes: list[Node], settle: int) -> None:
    for node in nodes:
        node.dir.mkdir(parents=True)
        node.cli("init")
        node.member = next(
            line.split()[1] for line in node.cli("whoami").splitlines() if line.startswith("identity")
        )
    core = ", ".join(
        f'{{ member = "{n.member}", name = "{n.name}", addrs = ["127.0.0.1:{n.net_port}"] }}'
        for n in nodes[:FOUNDERS]
    )
    for node in nodes[:FOUNDERS]:
        config = node.dir / "config.toml"
        text = config.read_text()
        assert text.count("\ncore = []\n") == 1, "init's config has an empty core"
        text = text.replace("\ncore = []\n", f"\ncore = [{core}]\n")
        if node.index == 0:
            text += f"\n[group]\nsettle_secs = {settle}\n"
        config.write_text(text)


def pledged(node: Node) -> bool:
    """Whether `node`'s pledge is in the log; asks for it when not. A pledge
    proposed while another change commits is rejected by the log."""
    if any(m["member"] == node.member and m["pledge_bytes"] == PLEDGE for m in node.call("group.members")["members"]):
        return True
    node.call("group.pledge_set", {"bytes": PLEDGE})
    time.sleep(1)
    return False


def admit(founder: Node, node: Node) -> None:
    founder.call("group.propose_add", {"member": node.member, "name": node.name})
    ticket = founder.call("group.ticket")["ticket"]
    node.cli("join", ticket)


def seed(founder: Node, files: Path, items: int, workers: int) -> dict:
    files.mkdir(exist_ok=True)
    for n in range(items):
        path = files / f"book-{n}.epub"
        if not path.exists():
            path.write_bytes(f"book {n}\n".encode() * 400)  # ~4 KB, distinct
    failures, started = [], time.monotonic()
    done = [0]
    lock = threading.Lock()

    def add(n: int):
        for attempt in range(5):
            try:
                founder.call(
                    "library.add",
                    {"kind": "ebook", "files": [str(files / f"book-{n}.epub")], "title": f"Book {n}"},
                    timeout=120,
                )
                with lock:
                    done[0] += 1
                    if done[0] % 5000 == 0:
                        rate = done[0] / (time.monotonic() - started)
                        print(f"  seeded {done[0]} ({rate:.0f}/s)", flush=True)
                return attempt
            except Exception as error:  # noqa: BLE001 - counted and retried
                last = error
                time.sleep(1)
        failures.append((n, str(last)))
        return 5

    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        retries = sum(r for r in pool.map(add, range(items)) if r < 5)
    seconds = time.monotonic() - started
    return {"seconds": round(seconds), "rate": round(items / seconds, 1), "retries": retries, "failed": len(failures)}


def latency(node: Node) -> dict:
    def ms(method, params):
        started = time.monotonic()
        node.call(method, params)
        return round(1000 * (time.monotonic() - started), 1)

    first = node.call("library.list", {"limit": 1})
    item = node.call("library.list", {"offset": 50_000 if first["total"] > 50_000 else 0, "limit": 1})["results"][0]
    item_id = item.get("item_id") or item.get("id")
    out = {}
    for name, method, params in [
        ("list first page", "library.list", {"limit": 50}),
        ("list deep page", "library.list", {"offset": max(first["total"] - 50, 0), "limit": 50}),
        ("search word", "library.search", {"query": "Book 77777"}),
        ("search common", "library.search", {"query": "Book"}),
        ("item read", "library.item", {"item_id": item_id}),
        ("node.status", "node.status", None),
    ]:
        samples = sorted(ms(method, params) for _ in range(5))
        out[name] = samples[2]
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--dir", type=Path, required=True)
    parser.add_argument("--items", type=int, default=100_000)
    parser.add_argument("--members", type=int, default=5)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--settle", type=int, default=10)
    parser.add_argument("--idle", type=int, default=900, help="idle seconds to sample")
    args = parser.parse_args()
    args.binary, args.dir = args.binary.resolve(), args.dir.resolve()
    if args.dir.exists():
        shutil.rmtree(args.dir)
    args.dir.mkdir(parents=True)
    nodes = [Node(args, i) for i in range(args.members + 1)]  # the last one joins later
    group, newcomer = nodes[:-1], nodes[-1]
    # A run that fails leaves no node running.
    atexit.register(lambda: [n.process.kill() for n in nodes if n.process and n.process.poll() is None])
    sampler = Sampler(nodes, args.dir / "samples.jsonl")
    sampler.start()
    results: dict = {}
    t0 = time.monotonic()

    def phase(name):
        sampler.phase = name
        print(f"[{round(time.monotonic() - t0)} s] {name}", flush=True)

    phase("found")
    prepare(nodes, args.settle)
    founder = group[0]
    founder.start("--found-group")
    for node in group[1:FOUNDERS]:
        node.start()
    for node in group[:FOUNDERS]:
        node.wait_api()
    until("the group", lambda: founder.call("node.status")["group"])
    for node in group[FOUNDERS:]:
        admit(founder, node)
        node.start()
        node.wait_api()
    for node in group:
        until(f"{node.name} pledges", lambda node=node: pledged(node))
    until("every member seen", lambda: all(n.call("node.status")["members"] == len(group) for n in group))

    phase("seed")
    results["seed"] = seed(founder, args.dir / "files", args.items, args.workers)
    print(f"  {results['seed']}", flush=True)
    phase("converge")
    started = time.monotonic()
    until("every member lists every item", lambda: all(n.total() == args.items for n in group), within=3600, every=5)
    results["converge_s"] = round(time.monotonic() - started)
    print(f"  converged in {results['converge_s']} s", flush=True)
    results["latency"] = latency(group[-1])
    print(f"  latency {results['latency']}", flush=True)

    phase("restart")
    target = group[-1]
    results["restart"] = {"shutdown_s": round(target.stop(), 1)}
    asked = target.start()
    target.wait_api()
    results["restart"]["api_s"] = round(time.monotonic() - asked, 1)
    until("restarted member lists every item", lambda: target.total() == args.items, within=3600, every=1)
    results["restart"]["listed_s"] = round(time.monotonic() - asked, 1)
    print(f"  {results['restart']}", flush=True)

    phase("join")
    asked = time.monotonic()
    admit(founder, newcomer)
    newcomer.start()
    newcomer.wait_api(within=1800)
    results["join"] = {"api_s": round(time.monotonic() - asked, 1)}
    until("newcomer lists every item", lambda: newcomer.total() == args.items, within=3600, every=5)
    results["join"]["listed_s"] = round(time.monotonic() - asked, 1)
    until("everyone sees the newcomer", lambda: all(n.call("node.status")["members"] == len(nodes) for n in nodes), within=600)
    results["join"]["members_s"] = round(time.monotonic() - asked, 1)
    print(f"  {results['join']}", flush=True)

    phase("idle")
    time.sleep(args.idle)
    results["latency_after"] = latency(newcomer)
    results["disk_mib"] = {
        node.name: {sub: du_mib(node.dir / sub) for sub in ("docs", "blobs", "db", "index", "raft.redb") if (node.dir / sub).exists()}
        for node in nodes
    }
    results["exited"] = {n.name: n.process.poll() for n in nodes if n.process.poll() is not None}
    phase("stop")
    results["shutdown_s"] = {node.name: round(node.stop(), 1) for node in nodes}
    (args.dir / "results.json").write_text(json.dumps(results, indent=2))
    print(json.dumps(results, indent=2), flush=True)


if __name__ == "__main__":
    main()
