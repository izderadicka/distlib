#!/usr/bin/env python3
"""A measured distlib group in containers (phase 6's 6f-1).

Starts N release nodes with Docker Compose on one network, founds a group of
the first three, admits the rest by ticket, seeds a catalogue through the API,
waits for its copies to be placed, and measures each phase: idle, a member
joining, restarting and expelled, the copies placed again, a bulk import,
concurrent downloads, and a partition and its heal. Prints a markdown table and
writes the numbers as JSON. `--churn SECONDS` runs restarts and one partition
instead, then compares every catalogue and counts every item's holders (6h-1).

    python3 bench/harness.py --members 10 --build

Standard library only. Needs Docker with Compose v2. See bench/README.md.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
FOUNDERS = 3
NODE_PORT = 11204
API_PORT = 11280
PLEDGE = 100_000_000_000
PROJECT = "distlib-bench"
MAX_PAGE = 500
# The release image with iptables, for the partition.
BENCH_IMAGE = """FROM {image}
USER root
RUN apt-get update && apt-get install -y --no-install-recommends iptables \\
    && rm -rf /var/lib/apt/lists/*
USER distlib
"""


@dataclass
class Node:
    index: int
    ip: str
    api_port: int
    member: str = ""
    token: str = ""

    @property
    def service(self) -> str:
        return f"node{self.index}"


@dataclass
class Group:
    nodes: list[Node]
    compose_file: Path
    image: str

    def compose(self, *args: str, check: bool = True) -> str:
        done = subprocess.run(
            ["docker", "compose", "-p", PROJECT, "-f", str(self.compose_file), *args],
            capture_output=True,
            text=True,
            check=False,
        )
        if check and done.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args)}: {done.stderr.strip()}")
        return done.stdout

    def call(self, node: Node, method: str, params: dict | None = None, timeout: float = 30):
        """One JSON-RPC call; the result, or raises with the error."""
        body = {"jsonrpc": "2.0", "id": 1, "method": method}
        if params is not None:
            body["params"] = params
        request = urllib.request.Request(
            f"http://127.0.0.1:{node.api_port}/rpc",
            data=json.dumps(body).encode(),
            headers={
                "Authorization": f"Bearer {node.token}",
                "Content-Type": "application/json",
            },
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:
            answer = json.load(response)
        if "error" in answer:
            raise RuntimeError(f"{node.service} {method}: {answer['error']}")
        return answer["result"]

    def upload(self, node: Node, filename: str, data: bytes) -> str:
        request = urllib.request.Request(
            f"http://127.0.0.1:{node.api_port}/upload?filename={urllib.parse.quote(filename)}",
            data=data,
            headers={"Authorization": f"Bearer {node.token}"},
        )
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)["upload"]


def compose_file(nodes: list[Node], image: str, subnet: str, founding: bool) -> str:
    """The compose file: one service per node, the first founding if asked."""
    services = []
    for node in nodes:
        command = '["run", "--found-group"]' if founding and node.index == 0 else '["run"]'
        services.append(
            f"""  {node.service}:
    image: {image}
    command: {command}
    cap_add: [NET_ADMIN]
    environment:
      DISTLIB_NET__RELAY_MODE: disabled
    volumes:
      - {node.service}:/data
    ports:
      - "127.0.0.1:{node.api_port}:{API_PORT}"
    networks:
      bench:
        ipv4_address: {node.ip}
"""
        )
    volumes = "".join(f"  {node.service}:\n" for node in nodes)
    return (
        "services:\n"
        + "".join(services)
        + f"networks:\n  bench:\n    ipam:\n      config:\n        - subnet: {subnet}\n"
        + f"volumes:\n{volumes}"
    )


def until(what: str, check, within: float = 300, every: float = 0.5):
    """Waits for `check()` to be truthy; returns it, or raises after `within`."""
    deadline = time.monotonic() + within
    last_error = None
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except (OSError, RuntimeError, urllib.error.URLError) as error:
            last_error = error
        time.sleep(every)
    raise TimeoutError(f"{what} within {within} s; last error: {last_error}")


def read_token(group: Group, node: Node) -> None:
    node.token = until(
        f"{node.service}'s API token",
        lambda: group.compose("exec", "-T", node.service, "cat", "/data/api.token").strip(),
    )
    until(f"{node.service}'s API", lambda: group.call(node, "node.status"))


def prepare(group: Group, settle_secs: int) -> None:
    """Creates every identity, gives the founders their core group, and the
    group its settle time."""
    for node in group.nodes:
        out = group.compose("run", "--rm", "--no-deps", node.service, "whoami")
        node.member = next(
            line.split()[1] for line in out.splitlines() if line.startswith("identity")
        )
    core = ", ".join(
        f'{{ member = "{node.member}", name = "{node.service}", addrs = ["{node.ip}:{NODE_PORT}"] }}'
        for node in group.nodes[:FOUNDERS]
    )
    for node in group.nodes[:FOUNDERS]:
        # Only the founding node's `[group]` is read.
        settings = f"\\n[group]\\nsettle_secs = {settle_secs}" if node.index == 0 else ""
        group.compose(
            "run",
            "--rm",
            "--no-deps",
            "--entrypoint",
            "sh",
            node.service,
            "-c",
            f"printf '\\n[consensus]\\ncore = [{core}]{settings}\\n' >> /data/config.toml",
        )


def found(group: Group, subnet: str) -> None:
    founders = group.nodes[:FOUNDERS]
    group.compose("up", "-d", *(node.service for node in founders))
    founder = founders[0]
    read_token(group, founder)
    until("the group", lambda: group.call(founder, "node.status")["group"])
    # From now on the founder starts as any node does: founding twice fails.
    group.compose_file.write_text(
        compose_file(group.nodes, group.image, subnet, founding=False)
    )
    group.compose("up", "-d", founder.service)
    for node in founders:
        read_token(group, node)
        pledge(group, node)


def pledge(group: Group, node: Node) -> None:
    until(
        f"{node.service} pledges",
        lambda: group.call(node, "group.pledge_set", {"bytes": PLEDGE}) is not None,
    )


def admit(group: Group, node: Node) -> None:
    """Admits `node` through the founder, and has it join on the ticket."""
    founder = group.nodes[0]
    group.call(founder, "group.propose_add", {"member": node.member, "name": node.service})
    ticket = group.call(founder, "group.ticket")["ticket"]
    group.compose("run", "--rm", "--no-deps", node.service, "join", ticket)


def start(group: Group, node: Node) -> float:
    """Starts `node`'s container; answers when it was asked to, once its API
    answers."""
    asked = time.monotonic()
    group.compose("up", "-d", node.service)
    read_token(group, node)
    return asked


def seed(group: Group, numbers: range, on: Node | None = None) -> None:
    """Small books, one per number, added through the upload API on `on`, the
    founder if not given."""
    for n in numbers:
        add(group, on or group.nodes[0], f"Book {n}", f"book {n}\n".encode() * 1_000)


def add(group: Group, node: Node, title: str, data: bytes) -> str:
    """One ebook of `data` added on `node`; answers its item id."""
    upload = group.upload(node, f"{title}.epub", data)
    added = group.call(node, "library.add", {"kind": "ebook", "uploads": [upload], "title": title})
    return added["item_id"]


def library_total(group: Group, node: Node) -> int:
    return group.call(node, "library.list", {"limit": 1})["total"]


def members_seen(group: Group, node: Node) -> int:
    return group.call(node, "node.status")["members"]


def short_of_copies(group: Group, node: Node, replicas: int) -> int:
    """The items with fewer than `replicas` online holders as `node` sees
    them, itself included, or with holders it cannot count yet."""
    short, offset = 0, 0
    while True:
        page = group.call(node, "library.list", {"offset": offset, "limit": MAX_PAGE})
        short += sum(
            hit["providers"] is None or hit["providers"] + hit["held"] < replicas
            for hit in page["results"]
        )
        offset += len(page["results"])
        if offset >= page["total"] or not page["results"]:
            return short


def holds(group: Group, node: Node, item: str) -> bool:
    return group.call(node, "library.item", {"item_id": item})["availability"]["held"]


def every_copy_placed(group: Group, node: Node, replicas: int) -> None:
    until(
        f"every item has {replicas} copies",
        lambda: short_of_copies(group, node, replicas) == 0,
        within=900,
        every=2,
    )


def every_node_has(group: Group, nodes: list[Node], items: int, what: str) -> None:
    until(
        what,
        lambda: all(library_total(group, node) == items for node in nodes),
        within=900,
    )


# --- measurement ------------------------------------------------------------

COUNTERS = (
    "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/io.stat /sys/fs/cgroup/memory.stat; "
    "cat /proc/net/dev"
)


def counters(group: Group, node: Node) -> dict[str, float]:
    """The node's container's cumulative CPU, block IO and network counters,
    and `at`, when they were read."""
    asked = time.monotonic()
    out = group.compose("exec", "-T", node.service, "sh", "-c", COUNTERS, check=False)
    values = {"at": (asked + time.monotonic()) / 2, "cpu_usec": 0, "io_ops": 0, "net_bytes": 0}
    for line in out.splitlines():
        words = line.split()
        if not words:
            continue
        if words[0] == "usage_usec":
            values["cpu_usec"] = int(words[1])
        elif "=" in line and words[0].count(":") == 1:
            # io.stat: "<major>:<minor> … rios=… wios=…"
            fields = dict(word.split("=") for word in words[1:] if "=" in word)
            values["io_ops"] += int(fields.get("rios", 0)) + int(fields.get("wios", 0))
        elif words[0] == "eth0:":
            values["net_bytes"] += int(words[1]) + int(words[9])
    return values


@dataclass
class Phase:
    """One phase's numbers; the rates are per second of each node's own
    interval between its two counter readings."""

    name: str
    members: str
    seconds: float = 0
    catch_up: float | None = None
    cpu_percent: dict[str, float] = field(default_factory=dict)
    iops: dict[str, float] = field(default_factory=dict)
    net_kb_per_second: dict[str, float] = field(default_factory=dict)
    memory_peak: dict[str, int] = field(default_factory=dict)
    api_ms: list[float] = field(default_factory=list)
    api_errors: int = 0


class Measuring:
    """Measures one phase: counters before and after, memory sampled with
    `docker stats`, and `node.status` asked of every running node each
    second for its latency."""

    def __init__(self, group: Group, name: str, members: str, nodes: list[Node]):
        self.group = group
        self.nodes = nodes
        self.phase = Phase(name, members)
        self.stop = threading.Event()
        self.before = {node.service: counters(group, node) for node in nodes}
        self.started = time.monotonic()
        self.threads = [
            threading.Thread(target=self.sample_memory, daemon=True),
            threading.Thread(target=self.sample_api, daemon=True),
        ]
        for thread in self.threads:
            thread.start()

    def sample_memory(self) -> None:
        while not self.stop.is_set():
            containers = [f"{PROJECT}-{node.service}-1" for node in self.nodes]
            out = subprocess.run(
                ["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}", *containers],
                capture_output=True,
                text=True,
                check=False,
            ).stdout
            for line in out.splitlines():
                name, usage = line.split(" ", 1)
                service = name.removeprefix(f"{PROJECT}-").rsplit("-", 1)[0]
                used = parse_size(usage.split("/")[0].strip())
                peak = self.phase.memory_peak.get(service, 0)
                self.phase.memory_peak[service] = max(peak, used)

    def sample_api(self) -> None:
        while not self.stop.is_set():
            for node in self.nodes:
                asked = time.monotonic()
                try:
                    self.group.call(node, "node.status", timeout=10)
                    self.phase.api_ms.append((time.monotonic() - asked) * 1e3)
                except (OSError, RuntimeError, urllib.error.URLError):
                    self.phase.api_errors += 1
            self.stop.wait(1)

    def started_afresh(self, node: Node, since: float) -> None:
        """`node`'s container started during the phase, no earlier than
        `since`, with new counters: measured from zero at `since`, and asked
        for its latency from now on."""
        self.before[node.service] = {"at": since, "cpu_usec": 0, "io_ops": 0, "net_bytes": 0}
        if node not in self.nodes:
            self.nodes = [*self.nodes, node]

    def end(self, catch_up: float | None = None) -> Phase:
        self.stop.set()
        for thread in self.threads:
            thread.join()
        self.phase.seconds = time.monotonic() - self.started
        self.phase.catch_up = catch_up
        for node in self.nodes:
            after = counters(self.group, node)
            before = self.before[node.service]
            seconds = after["at"] - before["at"]
            cpu = (after["cpu_usec"] - before["cpu_usec"]) / 1e6
            self.phase.cpu_percent[node.service] = cpu / seconds * 100
            self.phase.iops[node.service] = (after["io_ops"] - before["io_ops"]) / seconds
            net = (after["net_bytes"] - before["net_bytes"]) / 1e3
            self.phase.net_kb_per_second[node.service] = net / seconds
        return self.phase


def parse_size(text: str) -> int:
    units = {"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "kB": 1e3, "MB": 1e6, "GB": 1e9}
    for unit, scale in sorted(units.items(), key=lambda pair: -len(pair[0])):
        if text.endswith(unit):
            return int(float(text[: -len(unit)]) * scale)
    return 0


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    return ordered[round((len(ordered) - 1) * fraction)]


def row(phase: Phase) -> str:
    cpu = phase.cpu_percent.values()
    net = phase.net_kb_per_second.values()
    memory = phase.memory_peak.values()
    catch_up = "–" if phase.catch_up is None else f"{phase.catch_up:.1f}"
    return (
        f"| {phase.members} | {phase.name} | {phase.seconds:.0f} | {catch_up} "
        f"| {sum(cpu):.0f} / {max(cpu, default=0):.0f} "
        f"| {max(phase.iops.values(), default=0):.0f} "
        f"| {sum(net):.0f} / {max(net, default=0):.0f} "
        f"| {max(memory, default=0) / (1 << 20):.0f} "
        f"| {percentile(phase.api_ms, 0.5):.0f} / {percentile(phase.api_ms, 0.95):.0f} "
        f"| {phase.api_errors} |"
    )


HEADER = (
    "| Members | Phase | Seconds | Catch-up s | CPU % all / busiest node | IOPS busiest node "
    "| Network kB/s all / busiest | Memory MiB busiest | `node.status` ms p50 / p95 | API errors |\n"
    "|---|---|---|---|---|---|---|---|---|---|"
)


# --- phases -------------------------------------------------------------------


def idle(group: Group, running: list[Node], seconds: float) -> Phase:
    measuring = Measuring(group, "idle", str(len(running)), running)
    time.sleep(seconds)
    return measuring.end()


def join(group: Group, running: list[Node], newcomer: Node, items: int) -> Phase:
    """`newcomer` admitted and started; caught up once it has every member and
    every item."""
    measuring = Measuring(group, "join", f"{len(running)} → {len(running) + 1}", running)
    started = time.monotonic()
    admit(group, newcomer)
    measuring.started_afresh(newcomer, start(group, newcomer))
    until(
        "the newcomer catches up",
        lambda: members_seen(group, newcomer) == len(running) + 1
        and library_total(group, newcomer) == items,
        within=900,
    )
    caught_up = time.monotonic() - started
    pledge(group, newcomer)
    return measuring.end(caught_up)


def restart(group: Group, running: list[Node], member: Node, items: int) -> Phase:
    """`member` stopped, one book added while it is down, and started again;
    caught up, counted from the start, once it has that book too."""
    others = [node for node in running if node is not member]
    measuring = Measuring(group, "restart", str(len(running)), others)
    group.compose("stop", member.service)
    seed(group, range(items, items + 1))
    started = start(group, member)
    measuring.started_afresh(member, started)
    until(
        "the restarted member catches up",
        lambda: library_total(group, member) == items + 1,
        within=900,
    )
    return measuring.end(time.monotonic() - started)


def expel(group: Group, running: list[Node], member: Node) -> tuple[Phase, float]:
    """`member` expelled; done once every other node counts one member fewer.
    Answers the phase and when the expulsion was proposed."""
    others = [node for node in running if node is not member]
    measuring = Measuring(group, "expel", f"{len(running)} → {len(others)}", others)
    proposed = time.monotonic()
    group.call(group.nodes[0], "group.propose_expel", {"member": member.member, "reason": "bench"})
    until(
        "every node counts the expulsion",
        lambda: all(members_seen(group, node) == len(others) for node in others),
        within=900,
    )
    return measuring.end(time.monotonic() - proposed), proposed


def copies_placed_again(group: Group, running: list[Node], replicas: int, since: float) -> Phase:
    """After a member left: done once every item has `replicas` copies again,
    counted from `since`, the expulsion."""
    measuring = Measuring(group, "replicas", str(len(running)), running)
    every_copy_placed(group, group.nodes[0], replicas)
    return measuring.end(time.monotonic() - since)


def bulk_import(group: Group, running: list[Node], member: Node, items: int, count: int) -> Phase:
    """`count` books added on `member` one after another, as fast as its API
    takes them; done once every node has them."""
    measuring = Measuring(group, f"bulk {count}", str(len(running)), running)
    started = time.monotonic()
    seed(group, range(items, items + count), on=member)
    every_node_has(group, running, items + count, "every node has the import")
    return measuring.end(time.monotonic() - started)


def downloads(group: Group, running: list[Node], downloaders: list[Node], item: str) -> Phase:
    """`downloaders` ask for `item` at once; done once every download has
    finished."""
    measuring = Measuring(group, f"downloads × {len(downloaders)}", str(len(running)), running)
    started = time.monotonic()
    tasks = {node.service: group.call(node, "library.download", {"item_id": item})["task_id"] for node in downloaders}

    def finished() -> bool:
        states = [group.call(node, "library.task", {"task_id": tasks[node.service]}) for node in downloaders]
        failed = [state["error"] for state in states if state["state"] == "failed"]
        if failed:
            raise SystemExit(f"a download failed: {failed[0]}")
        return all(state["state"] == "finished" for state in states)

    until("every download finishes", finished, within=900)
    return measuring.end(time.monotonic() - started)


def firewall(group: Group, nodes: list[Node], rules: str) -> None:
    for node in nodes:
        group.compose("exec", "-T", "-u", "root", node.service, "sh", "-c", rules)


def cut_from(majority: list[Node]) -> str:
    """The iptables rules that cut a node off from `majority`."""
    return "; ".join(
        f"iptables -A INPUT -s {node.ip} -j DROP; iptables -A OUTPUT -d {node.ip} -j DROP"
        for node in majority
    )


def partition(
    group: Group, running: list[Node], minority: list[Node], items: int, seconds: float
) -> list[Phase]:
    """`minority` cut off from the rest for `seconds`, a book added on each
    side; then healed, and done once every node has both books."""
    majority = [node for node in running if node not in minority]
    members = f"{len(majority)} + {len(minority)}"
    measuring = Measuring(group, "split", members, running)
    firewall(group, minority, cut_from(majority))
    add(group, majority[0], "Written on the majority", b"majority\n" * 1_000)
    add(group, minority[0], "Written on the minority", b"minority\n" * 1_000)
    time.sleep(seconds)
    split = measuring.end()

    measuring = Measuring(group, "heal", f"{members} → {len(running)}", running)
    healed = time.monotonic()
    firewall(group, minority, "iptables -F")
    every_node_has(group, running, items + 2, "every node has both sides' books")
    return [split, measuring.end(time.monotonic() - healed)]


# --- churn (6h-1) ---------------------------------------------------------------


def book(group: Group, node: Node, number: int) -> None:
    add(group, node, f"Book {number}", f"book {number}\n".encode() * 1_000)


def churn(group: Group, nodes: list[Node], items: int, seconds: float, split: float, rng: random.Random) -> int:
    """For `seconds`, one member at a time stopped for 5–30 s with a book added
    elsewhere meanwhile, and once, halfway, a third of the members, none of the
    founders, cut off for `split` seconds with a book added on each side.
    Answers how many books were added."""
    started = time.monotonic()
    deadline, halfway = started + seconds, started + seconds / 2
    added, partitioned = 0, False
    # Until the partition has run too: one restart can outlast a short run.
    while not partitioned or time.monotonic() < deadline:
        if not partitioned and time.monotonic() >= halfway:
            minority = rng.sample(nodes[FOUNDERS:], len(nodes) // 3)
            majority = [node for node in nodes if node not in minority]
            print(f"churn: cutting off {[node.service for node in minority]} for {split:.0f} s", flush=True)
            firewall(group, minority, cut_from(majority))
            book(group, rng.choice(majority), items + added)
            book(group, rng.choice(minority), items + added + 1)
            added += 2
            time.sleep(split)
            firewall(group, minority, "iptables -F")
            partitioned = True
            continue
        member = rng.choice(nodes)
        print(f"churn: restarting {member.service}", flush=True)
        group.compose("stop", "-t", "60", member.service)
        book(group, rng.choice([node for node in nodes if node is not member]), items + added)
        added += 1
        time.sleep(rng.uniform(5, 30))
        start(group, member)
        time.sleep(rng.uniform(5, 30))
    return added


def catalogue(group: Group, node: Node) -> tuple[str, set[str]]:
    """`node`'s catalogue as a digest of every item's summary, and the items it
    holds."""
    summaries, held, offset = [], set(), 0
    while True:
        page = group.call(node, "library.list", {"offset": offset, "limit": MAX_PAGE})
        for hit in page["results"]:
            if hit.pop("held"):
                held.add(hit["item_id"])
            hit.pop("providers")
            summaries.append(hit)
        offset += len(page["results"])
        if offset >= page["total"] or not page["results"]:
            break
    summaries.sort(key=lambda hit: hit["item_id"])
    digest = hashlib.sha256(json.dumps(summaries, sort_keys=True).encode()).hexdigest()
    return digest, held


def check_after_churn(group: Group, nodes: list[Node], items: int, replicas: int) -> dict:
    """Every node's catalogue digest, and every item's holders counted by member."""
    catalogues = {node.service: catalogue(group, node) for node in nodes}
    digests = {service: digest for service, (digest, _) in catalogues.items()}
    holders: dict[str, int] = {}
    for _, held in catalogues.values():
        for item in held:
            holders[item] = holders.get(item, 0) + 1
    # Items nobody holds are in no `held`, so they are counted as the rest.
    counts = list(holders.values()) + [0] * (items - len(holders))
    return {
        "items": items,
        "digests": digests,
        "catalogues_agree": len(set(digests.values())) == 1,
        "fewest_holders": min(counts),
        "most_holders": max(counts),
        "items_short_of_replicas": sum(count < replicas for count in counts),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--members", type=int, default=10, help="nodes in the group, at least 5")
    parser.add_argument("--items", type=int, default=500, help="books seeded before the phases")
    parser.add_argument("--idle", type=float, default=60, help="seconds of the idle phase")
    parser.add_argument("--bulk", type=int, default=200, help="books in the bulk import")
    parser.add_argument("--download-mb", type=int, default=64, help="size of the downloaded item")
    parser.add_argument("--downloaders", type=int, default=5, help="members downloading it at once")
    parser.add_argument("--split", type=float, default=60, help="seconds the partition lasts")
    parser.add_argument("--settle", type=int, default=10, help="the group's settle_secs")
    parser.add_argument("--image", default="distlib-bench", help="the image to run")
    parser.add_argument("--build", action="store_true", help="build the image from this checkout")
    parser.add_argument("--subnet", default="10.231.0.0/24", help="the compose network's subnet")
    parser.add_argument("--out", type=Path, help="where to write the numbers as JSON")
    parser.add_argument("--keep", action="store_true", help="leave the group running")
    parser.add_argument("--churn", type=float, help="seconds of churn instead of the measured phases (6h-1)")
    parser.add_argument("--seed", type=int, default=1, help="the churn's random seed")
    args = parser.parse_args()
    if args.members < 5:
        parser.error("--members needs at least 5: three founders, one to join, one to expel")

    if args.build:
        subprocess.run(["docker", "build", "-t", args.image, str(REPO)], check=True)
    image = f"{args.image}-iptables"
    subprocess.run(
        ["docker", "build", "-q", "-t", image, "-"],
        input=BENCH_IMAGE.format(image=args.image),
        text=True,
        check=True,
        stdout=subprocess.DEVNULL,
    )
    prefix = args.subnet.rsplit(".", 1)[0]
    nodes = [Node(index, f"{prefix}.{10 + index}", 12280 + index) for index in range(args.members)]
    workdir = Path(tempfile.mkdtemp(prefix="distlib-bench-"))
    group = Group(nodes, workdir / "compose.yaml", image)
    group.compose_file.write_text(compose_file(nodes, image, args.subnet, founding=True))

    phases: list[Phase] = []
    try:
        prepare(group, args.settle)
        found(group, args.subnet)
        founder, newcomer = nodes[0], nodes[-1]
        # The measured phases keep the last node back, to join.
        running = nodes if args.churn else nodes[:-1]
        for node in running[FOUNDERS:]:
            admit(group, node)
            start(group, node)
            pledge(group, node)
        items = args.items
        seed(group, range(items))
        every_node_has(group, running, items, "every node has the catalogue")
        replicas = group.call(founder, "node.status")["settings"]["replicas"]
        every_copy_placed(group, founder, replicas)

        if args.churn:
            items += churn(group, running, items, args.churn, args.split, random.Random(args.seed))
            every_node_has(group, running, items, "every node has every book")
            every_copy_placed(group, founder, replicas)
            report = check_after_churn(group, running, items, replicas)
            print(json.dumps(report, indent=2))
            if args.out:
                args.out.write_text(json.dumps(report, indent=2))
            return 0 if report["catalogues_agree"] and not report["items_short_of_replicas"] else 1

        phases.append(idle(group, running, args.idle))
        phases.append(join(group, running, newcomer, items))
        running = nodes
        phases.append(restart(group, running, nodes[FOUNDERS], items))
        items += 1
        expelled = nodes[FOUNDERS + 1]
        phase, proposed = expel(group, running, expelled)
        phases.append(phase)
        running = [node for node in running if node is not expelled]
        phases.append(copies_placed_again(group, running, replicas, proposed))

        phases.append(bulk_import(group, running, nodes[FOUNDERS], items, args.bulk))
        items += args.bulk

        large = add(group, founder, "Large", os.urandom(args.download_mb << 20))
        items += 1
        every_node_has(group, running, items, "every node has the large item")
        every_copy_placed(group, founder, replicas)
        downloaders = [node for node in running if not holds(group, node, large)][-args.downloaders :]
        phases.append(downloads(group, running, downloaders, large))

        minority = running[-max(1, len(running) // 3) :]
        phases.extend(partition(group, running, minority, items, args.split))
    finally:
        if not args.churn:
            print(HEADER)
            for phase in phases:
                print(row(phase))
        if args.out and not args.churn:
            args.out.write_text(
                json.dumps(
                    {"members": args.members, "items": args.items, "phases": [vars(p) for p in phases]},
                    indent=2,
                )
            )
        if not args.keep:
            group.compose("down", "-v", "--timeout", "30", check=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
