#!/usr/bin/env python3
"""A measured distlib group in containers (phase 6's 6f-1).

Starts N release nodes with Docker Compose on one network, founds a group of
the first three, admits the rest by ticket, seeds a catalogue through the API,
and measures each phase: idle, a member joining, a member restarting, a member
expelled. Prints a markdown table and writes the numbers as JSON.

    python3 bench/harness.py --members 10 --build

Standard library only. Needs Docker with Compose v2. See bench/README.md.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
FOUNDERS = 3
NODE_PORT = 11204
API_PORT = 11280
PLEDGE = 100_000_000_000
PROJECT = "distlib-bench"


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
            f"http://127.0.0.1:{node.api_port}/upload?filename={filename}",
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


def prepare(group: Group) -> None:
    """Creates every identity and gives the founders their core group."""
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
        group.compose(
            "run",
            "--rm",
            "--no-deps",
            "--entrypoint",
            "sh",
            node.service,
            "-c",
            f"printf '\\n[consensus]\\ncore = [{core}]\\n' >> /data/config.toml",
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


def seed(group: Group, numbers: range) -> None:
    """Small books, one per number, added on the founder through the upload API."""
    founder = group.nodes[0]
    for n in numbers:
        data = f"book {n}\n".encode() * 1_000
        upload = group.upload(founder, f"book-{n}.epub", data)
        group.call(
            founder,
            "library.add",
            {"kind": "ebook", "uploads": [upload], "title": f"Book {n}"},
        )


def library_total(group: Group, node: Node) -> int:
    return group.call(node, "library.list", {"limit": 1})["total"]


def members_seen(group: Group, node: Node) -> int:
    return group.call(node, "node.status")["members"]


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


def expel(group: Group, running: list[Node], member: Node) -> Phase:
    """`member` expelled; done once every other node counts one member fewer."""
    others = [node for node in running if node is not member]
    measuring = Measuring(group, "expel", f"{len(running)} → {len(others)}", others)
    started = time.monotonic()
    group.call(group.nodes[0], "group.propose_expel", {"member": member.member, "reason": "bench"})
    until(
        "every node counts the expulsion",
        lambda: all(members_seen(group, node) == len(others) for node in others),
        within=900,
    )
    done = time.monotonic() - started
    return measuring.end(done)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--members", type=int, default=10, help="nodes in the group, at least 5")
    parser.add_argument("--items", type=int, default=500, help="books seeded before the phases")
    parser.add_argument("--idle", type=float, default=60, help="seconds of the idle phase")
    parser.add_argument("--image", default="distlib-bench", help="the image to run")
    parser.add_argument("--build", action="store_true", help="build the image from this checkout")
    parser.add_argument("--subnet", default="10.231.0.0/24", help="the compose network's subnet")
    parser.add_argument("--out", type=Path, help="where to write the numbers as JSON")
    parser.add_argument("--keep", action="store_true", help="leave the group running")
    args = parser.parse_args()
    if args.members < 5:
        parser.error("--members needs at least 5: three founders, one to join, one to expel")

    if args.build:
        subprocess.run(["docker", "build", "-t", args.image, str(REPO)], check=True)
    prefix = args.subnet.rsplit(".", 1)[0]
    nodes = [Node(index, f"{prefix}.{10 + index}", 12280 + index) for index in range(args.members)]
    workdir = Path(tempfile.mkdtemp(prefix="distlib-bench-"))
    group = Group(nodes, workdir / "compose.yaml", args.image)
    group.compose_file.write_text(compose_file(nodes, args.image, args.subnet, founding=True))

    phases: list[Phase] = []
    try:
        prepare(group)
        found(group, args.subnet)
        newcomer = nodes[-1]
        for node in nodes[FOUNDERS:-1]:
            admit(group, node)
            start(group, node)
            pledge(group, node)
        running = nodes[:-1]
        seed(group, range(args.items))
        for node in running:
            until(f"{node.service} has the catalogue", lambda node=node: library_total(group, node) == args.items, within=900)

        phases.append(idle(group, running, args.idle))
        phases.append(join(group, running, newcomer, args.items))
        running = nodes
        phases.append(restart(group, running, nodes[FOUNDERS], args.items))
        expelled = nodes[FOUNDERS + 1]
        phases.append(expel(group, running, expelled))
    finally:
        print(HEADER)
        for phase in phases:
            print(row(phase))
        if args.out:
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
