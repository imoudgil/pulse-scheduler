#!/usr/bin/env python3
"""pulse-scheduler end-to-end chaos driver.

Drives a real multi-process deployment (2 schedulers on PostgreSQL 16 + etcd, 3 workers) through the public
HTTP/JSON RPC API while injecting real faults, then proves 0 lost jobs and 0 duplicate final commits from the
database itself and prints a structured failover report.

Modes
  docker  (default) against chaos/docker-compose.chaos.yml:
          docker kill (leader + random workers), docker pause/unpause (frozen zombie leader), docker network
          disconnect of the leader from the etcd-only network (live zombie that can still reach Postgres and
          workers → split-brain), tc netem "delay 300ms 50ms loss 5%" inside containers (CAP_NET_ADMIN).
  local   against locally spawned bin/scheduler + bin/worker processes (needs a PostgreSQL DSN and etcd):
          SIGKILL (leader + random workers), SIGSTOP/SIGCONT (frozen zombie leader), respawn.
          tc netem and network partitions are Linux/container-only and are skipped.

Split-brain verification: for every zombie the driver records its fencing token before the fault, waits for the
replacement leader, then proves against the live database that SELECT pulse_fence(<zombie token>) is rejected and
that the zombie stepped down. The zombie's own pulse_stale_fencing_rejections_total is reported as well (it is
non-zero whenever the zombie attempted a write before etcd told it that it was deposed).

Standard library only.
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures as cf
import json
import os
import random
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Dict, List, Optional

RPC = "/pulse.v1.SchedulerService/"
TERMINAL = {"SUCCEEDED", "DEAD_LETTER", "CANCELLED"}


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ----------------------------------------------------------------------------------------------------------------
# RPC client with failover across scheduler endpoints
# ----------------------------------------------------------------------------------------------------------------
class RPCError(Exception):
    def __init__(self, code: str, message: str, status: int):
        super().__init__(f"{code}: {message}")
        self.code, self.status = code, status


class Client:
    RETRYABLE = {"NOT_LEADER", "STALE_FENCING_TOKEN", "UNAVAILABLE"}

    def __init__(self, endpoints: List[str], timeout: float = 5.0):
        self.endpoints = endpoints
        self.timeout = timeout
        self._preferred = 0
        self._lock = threading.Lock()

    def _post(self, endpoint: str, method: str, body: dict) -> dict:
        data = json.dumps(body).encode()
        req = urllib.request.Request(endpoint + RPC + method, data=data, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            try:
                payload = json.loads(e.read() or b"{}")
            except ValueError:
                payload = {}
            raise RPCError(payload.get("code", "UNAVAILABLE"), payload.get("message", str(e)), e.code) from None
        except (urllib.error.URLError, ConnectionError, TimeoutError, OSError) as e:
            raise RPCError("UNAVAILABLE", str(e), 0) from None

    def call(self, method: str, body: dict, deadline: float = 60.0) -> dict:
        end = time.monotonic() + deadline
        attempt = 0
        while True:
            with self._lock:
                idx = self._preferred
            try:
                return self._post(self.endpoints[idx % len(self.endpoints)], method, body)
            except RPCError as e:
                if e.code not in self.RETRYABLE or time.monotonic() > end:
                    raise
                with self._lock:
                    if self._preferred == idx:
                        self._preferred = (idx + 1) % len(self.endpoints)
                attempt += 1
                time.sleep(min(0.05 * (2 ** min(attempt, 5)), 1.0) * random.random())


def http_get(url: str, timeout: float = 1.0) -> Optional[str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.read().decode()
    except Exception:  # noqa: BLE001 - any failure means "unreachable"
        return None


def scrape_counter(metrics: Optional[str], name: str) -> float:
    if not metrics:
        return 0.0
    m = re.search(rf"^{re.escape(name)}\s+([0-9.eE+-]+)$", metrics, re.MULTILINE)
    return float(m.group(1)) if m else 0.0


# ----------------------------------------------------------------------------------------------------------------
# Environments
# ----------------------------------------------------------------------------------------------------------------
@dataclass
class Node:
    name: str
    endpoint: str  # host-reachable base URL ("" for workers)


class Env:
    schedulers: List[Node]
    workers: List[Node]
    supports_netem = False
    supports_partition = False

    def kill(self, node: Node) -> None: ...
    def restart(self, node: Node) -> None: ...
    def freeze(self, node: Node) -> None: ...
    def thaw(self, node: Node) -> None: ...
    def netem_on(self, node: Node, spec: str) -> bool: return False
    def netem_off(self, node: Node) -> None: ...
    def partition(self, node: Node) -> None: ...
    def heal(self, node: Node) -> None: ...
    def fence_accepts(self, token: int) -> bool: ...
    def duplicate_commits(self) -> int: ...
    def job_count(self, key_prefix: str) -> int: ...
    def teardown(self) -> None: ...


class DockerEnv(Env):
    supports_netem = True
    supports_partition = True

    def __init__(self, compose_file: str, project: str, build: bool, keep: bool):
        self.base = ["docker", "compose", "-f", compose_file, "-p", project]
        self.coord_net = f"{project}_coord"
        self.keep = keep
        self.schedulers = [Node("scheduler-1", "http://127.0.0.1:8081"), Node("scheduler-2", "http://127.0.0.1:8082")]
        self.workers = [Node(f"worker-{i}", "") for i in (1, 2, 3)]
        up = self.base + ["up", "-d", "--wait"] + (["--build"] if build else [])
        log("starting docker compose stack: " + " ".join(up))
        subprocess.run(up, check=True)

    def _cid(self, node: Node) -> str:
        out = subprocess.run(self.base + ["ps", "-q", node.name], check=True, capture_output=True, text=True)
        return out.stdout.strip()

    def kill(self, node):
        subprocess.run(["docker", "kill", self._cid(node)], check=True, capture_output=True)

    def restart(self, node):
        subprocess.run(self.base + ["start", node.name], check=True, capture_output=True)

    def freeze(self, node):
        subprocess.run(["docker", "pause", self._cid(node)], check=True, capture_output=True)

    def thaw(self, node):
        subprocess.run(["docker", "unpause", self._cid(node)], check=True, capture_output=True)

    def netem_on(self, node, spec):
        r = subprocess.run(["docker", "exec", "-u", "0", self._cid(node), "sh", "-c",
                            f"tc qdisc replace dev eth0 root netem {spec}"], capture_output=True, text=True)
        if r.returncode != 0:
            log(f"netem on {node.name} failed: {r.stderr.strip()}")
        return r.returncode == 0

    def netem_off(self, node):
        subprocess.run(["docker", "exec", "-u", "0", self._cid(node), "tc", "qdisc", "del", "dev", "eth0", "root"],
                       capture_output=True)

    def partition(self, node):
        subprocess.run(["docker", "network", "disconnect", self.coord_net, self._cid(node)], check=True, capture_output=True)

    def heal(self, node):
        subprocess.run(["docker", "network", "connect", self.coord_net, self._cid(node)], check=True, capture_output=True)

    def fence_accepts(self, token):
        return self._psql(f"SELECT pulse_fence({int(token)})") == "t"

    def _psql(self, sql: str) -> str:
        out = subprocess.run(self.base + ["exec", "-T", "postgres", "psql", "-U", "pulse", "-d", "pulse", "-tAc", sql],
                             check=True, capture_output=True, text=True)
        return out.stdout.strip()

    def duplicate_commits(self):
        return int(self._psql(DUP_SQL) or 0)

    def job_count(self, key_prefix):
        return int(self._psql(count_sql(key_prefix)) or 0)

    def teardown(self):
        if not self.keep:
            subprocess.run(self.base + ["down", "-v"], capture_output=True)


class LocalEnv(Env):
    def __init__(self, bin_dir: str, dsn: str, etcd: str, psql: str, base_port: int):
        self.bin_dir, self.dsn, self.etcd, self.psql = bin_dir, dsn, etcd, psql
        self.logdir = tempfile.mkdtemp(prefix="pulse-chaos-")
        self.procs: Dict[str, subprocess.Popen] = {}
        self.schedulers = [Node(f"scheduler-{i}", f"http://127.0.0.1:{base_port + i}") for i in (1, 2)]
        self.workers = [Node(f"worker-{i}", "") for i in (1, 2, 3)]
        self.prefix = f"/pulse-chaos/{int(time.time())}"
        for n in self.schedulers + self.workers:
            self._spawn(n)
        log(f"local processes started; logs in {self.logdir}")

    def _spawn(self, node: Node) -> None:
        env = dict(os.environ)
        if node.name.startswith("scheduler"):
            port = node.endpoint.rsplit(":", 1)[1]
            env.update(PULSE_NODE_ID=node.name, PULSE_LISTEN=f"127.0.0.1:{port}", PULSE_ADVERTISE_ADDR=node.endpoint,
                       PULSE_STORE="postgres", PULSE_POSTGRES_DSN=self.dsn, PULSE_ELECTOR="etcd",
                       PULSE_ETCD_ENDPOINTS=self.etcd, PULSE_ELECTION_PREFIX=self.prefix, PULSE_ELECTION_TTL="2s",
                       PULSE_LEASE_TTL="4s", PULSE_SWEEP_INTERVAL="200ms", PULSE_RETRY_BASE="100ms",
                       PULSE_RETRY_MAX="2s")
            binary = os.path.join(self.bin_dir, "scheduler")
        else:
            idx = int(node.name.rsplit("-", 1)[1])
            env.update(PULSE_WORKER_ID=f"{node.name}-{int(time.time() * 1000) % 100000}",
                       PULSE_SCHEDULER_ENDPOINTS=",".join(s.endpoint for s in self.schedulers),
                       PULSE_CONCURRENCY="8", PULSE_POLL_WAIT="1s", PULSE_LISTEN=f"127.0.0.1:{19090 + idx}")
            binary = os.path.join(self.bin_dir, "worker")
        out = open(os.path.join(self.logdir, node.name + ".log"), "ab")
        self.procs[node.name] = subprocess.Popen([binary], env=env, stdout=out, stderr=subprocess.STDOUT)

    def kill(self, node):
        p = self.procs[node.name]
        p.send_signal(signal.SIGKILL)
        p.wait()

    def restart(self, node):
        self._spawn(node)

    def freeze(self, node):
        self.procs[node.name].send_signal(signal.SIGSTOP)

    def thaw(self, node):
        self.procs[node.name].send_signal(signal.SIGCONT)

    def _psql_exec(self, sql: str) -> str:
        out = subprocess.run([self.psql, self.dsn, "-tAc", sql], check=True, capture_output=True, text=True)
        return out.stdout.strip()

    def fence_accepts(self, token):
        return self._psql_exec(f"SELECT pulse_fence({int(token)})") == "t"

    def duplicate_commits(self):
        return int(self._psql_exec(DUP_SQL) or 0)

    def job_count(self, key_prefix):
        return int(self._psql_exec(count_sql(key_prefix)) or 0)

    def teardown(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.send_signal(signal.SIGCONT)
                p.terminate()
        for p in self.procs.values():
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()


def count_sql(key_prefix: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", key_prefix):
        raise ValueError("unsafe key prefix")
    return f"SELECT count(*) FROM jobs WHERE idempotency_key LIKE '{key_prefix}-%'"


# A job with more than one SUCCEEDED attempt, or a SUCCEEDED job whose committed attempt is not that attempt.
DUP_SQL = """
SELECT count(*) FROM (
  SELECT job_id FROM job_attempts WHERE status = 'SUCCEEDED' GROUP BY job_id HAVING count(*) > 1
  UNION ALL
  SELECT j.id FROM jobs j JOIN job_attempts a ON a.job_id = j.id AND a.status = 'SUCCEEDED'
   WHERE j.status = 'SUCCEEDED' AND j.current_attempt_id <> a.id
) d
"""


# ----------------------------------------------------------------------------------------------------------------
# Chaos run
# ----------------------------------------------------------------------------------------------------------------
@dataclass
class Report:
    mode: str
    seed: int
    jobs: int = 0
    stored_jobs: int = 0
    succeeded: int = 0
    dead_lettered: int = 0
    poison_jobs: int = 0
    lost_jobs: int = 0
    duplicate_final_commits: int = 0
    stale_fencing_rejections_observed: float = 0
    zombie_fencing_checks: List[dict] = field(default_factory=list)
    leader_kills: int = 0
    leader_freezes: int = 0
    leader_partitions: int = 0
    worker_kills: int = 0
    netem_injections: int = 0
    failover_recovery_ms: List[float] = field(default_factory=list)
    freeze_failover_recovery_ms: List[float] = field(default_factory=list)
    partition_failover_recovery_ms: List[float] = field(default_factory=list)
    throughput_jobs_per_sec: float = 0
    latency_p50_ms: float = 0
    latency_p95_ms: float = 0
    latency_p99_ms: float = 0
    wall_clock_sec: float = 0
    passed: bool = False


def find_leader(env: Env, exclude: Optional[Node] = None) -> Optional[Node]:
    for n in env.schedulers:
        if n is exclude:
            continue
        body = http_get(n.endpoint + "/statusz", timeout=0.5)
        if body and json.loads(body).get("leader"):
            return n
    return None


def wait_leader(env: Env, exclude: Optional[Node], timeout: float = 60) -> Optional[Node]:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        n = find_leader(env, exclude)
        if n:
            return n
        time.sleep(0.02)
    return None


def plan_jobs(rng: random.Random, n: int, run_id: str) -> List[dict]:
    jobs = []
    for i in range(n):
        r = rng.random()
        if r < 0.70:
            p, max_att = {"kind": "fast", "sleep_ms": rng.randint(1, 5)}, 12
        elif r < 0.85:
            p, max_att = {"kind": "slow", "sleep_ms": rng.randint(50, 150)}, 12
        elif r < 0.95:
            p, max_att = {"kind": "flaky", "sleep_ms": rng.randint(1, 10), "fail_attempts": rng.randint(1, 2)}, 12
        else:
            p, max_att = {"kind": "poison", "sleep_ms": 1, "poison": True}, 3
        jobs.append({"idempotency_key": f"{run_id}-{i:05d}", "type": "sim", "max_attempts": max_att,
                     "payload": base64.b64encode(json.dumps(p).encode()).decode(), "_poison": p.get("poison", False)})
    return jobs


class Chaos(threading.Thread):
    def __init__(self, env: Env, rng: random.Random, report: Report, stop: threading.Event):
        super().__init__(daemon=True)
        self.env, self.rng, self.report, self.stop_evt = env, rng, report, stop
        self.stale_seen = 0.0
        self.errors: List[str] = []

    def leader_kill(self):
        old = wait_leader(self.env, None, 30)
        if not old:
            return
        t0 = time.monotonic()
        log(f"chaos: docker-kill/SIGKILL leader {old.name}")
        self.env.kill(old)
        self.report.leader_kills += 1
        new = wait_leader(self.env, old, 60)
        if new:
            ms = (time.monotonic() - t0) * 1000
            self.report.failover_recovery_ms.append(round(ms, 1))
            log(f"chaos: {new.name} took over in {ms:.0f} ms")
        else:
            self.errors.append(f"no leader after killing {old.name}")
        time.sleep(self.rng.uniform(1.0, 2.0))
        self.env.restart(old)

    def _zombie(self, kind: str, isolate, restore, samples: List[float]):
        old = wait_leader(self.env, None, 30)
        if not old:
            return
        status = http_get(old.endpoint + "/statusz")
        token = json.loads(status).get("fencing_token", 0) if status else 0
        stale_before = scrape_counter(http_get(old.endpoint + "/metrics"), "pulse_stale_fencing_rejections_total")
        t0 = time.monotonic()
        log(f"chaos: {kind} leader {old.name} (token {token}) → zombie / split-brain attempt")
        isolate(old)
        new = wait_leader(self.env, old, 60)
        if not new:
            restore(old)
            self.errors.append(f"no leader after {kind} of {old.name}")
            return
        ms = (time.monotonic() - t0) * 1000
        samples.append(round(ms, 1))
        log(f"chaos: {new.name} took over from {kind} {old.name} in {ms:.0f} ms")
        time.sleep(self.rng.uniform(0.5, 1.5))
        db_rejected = not self.env.fence_accepts(token)
        restore(old)
        stepped_down, stale = False, 0.0
        end = time.monotonic() + 30
        while time.monotonic() < end:
            st = http_get(old.endpoint + "/statusz")
            stale = scrape_counter(http_get(old.endpoint + "/metrics"), "pulse_stale_fencing_rejections_total") - stale_before
            if st and not json.loads(st).get("leader"):
                stepped_down = True
                break
            time.sleep(0.05)
        self.stale_seen += max(stale, 0)
        self.report.zombie_fencing_checks.append({"node": old.name, "fault": kind, "zombie_token": token,
                                                  "db_rejected_zombie_token": db_rejected,
                                                  "zombie_stepped_down": stepped_down,
                                                  "zombie_stale_write_rejections": max(stale, 0)})
        log(f"chaos: zombie {old.name}: db rejected token {token}={db_rejected}, stepped down={stepped_down}, "
            f"stale write rejections={stale:.0f}")
        if not db_rejected or not stepped_down:
            self.errors.append(f"zombie {old.name} not fenced (db_rejected={db_rejected}, stepped_down={stepped_down})")

    def leader_freeze(self):
        self.report.leader_freezes += 1
        self._zombie("frozen", self.env.freeze, self.env.thaw, self.report.freeze_failover_recovery_ms)

    def leader_partition(self):
        if not self.env.supports_partition:
            return self.leader_freeze()
        self.report.leader_partitions += 1
        self._zombie("partitioned from etcd", self.env.partition, self.env.heal, self.report.partition_failover_recovery_ms)

    def worker_kill(self):
        victim = self.rng.choice(self.env.workers)
        log(f"chaos: killing worker {victim.name}")
        self.env.kill(victim)
        self.report.worker_kills += 1
        time.sleep(self.rng.uniform(0.5, 1.5))
        self.env.restart(victim)

    def netem(self):
        if not self.env.supports_netem:
            return
        targets = [self.rng.choice(self.env.workers), self.rng.choice(self.env.schedulers)]
        spec = "delay 300ms 50ms loss 5%"
        applied = [t for t in targets if self.env.netem_on(t, spec)]
        if applied:
            self.report.netem_injections += len(applied)
            log(f"chaos: tc netem '{spec}' on {[t.name for t in applied]}")
            time.sleep(self.rng.uniform(3, 6))
            for t in applied:
                self.env.netem_off(t)

    def run(self):
        script = [self.netem, self.leader_kill, self.worker_kill, self.leader_partition, self.leader_freeze,
                  self.worker_kill]
        i = 0
        while not self.stop_evt.is_set() or i < len(script):
            try:
                if i < len(script):
                    script[i]()
                else:
                    self.rng.choice([self.worker_kill, self.leader_kill, self.leader_freeze, self.leader_partition,
                                     self.netem])()
            except Exception as e:  # noqa: BLE001
                self.errors.append(f"fault {i}: {e!r}")
            i += 1
            if i >= len(script) and self.stop_evt.is_set():
                break
            self.stop_evt.wait(self.rng.uniform(1.0, 2.5))


def percentile(sorted_vals: List[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = max(0, min(len(sorted_vals) - 1, int(-(-q * len(sorted_vals) // 1)) - 1))
    return sorted_vals[idx]


def parse_ts(s: str) -> float:
    # RFC 3339 with up to nanoseconds → epoch seconds (stdlib-only, Python 3.9 compatible).
    m = re.match(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})", s)
    if not m:
        return 0.0
    base = time.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S")
    secs = float(__import__("calendar").timegm(base)) + float("0." + (m.group(2) or "0"))
    tz = m.group(3)
    if tz != "Z":
        sign = 1 if tz[0] == "+" else -1
        secs -= sign * (int(tz[1:3]) * 3600 + int(tz[4:6]) * 60)
    return secs


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["docker", "local"], default="docker")
    ap.add_argument("--jobs", type=int, default=1000)
    ap.add_argument("--seed", type=int, default=int(time.time()))
    ap.add_argument("--timeout", type=float, default=600)
    ap.add_argument("--report", help="write the JSON report to this path")
    ap.add_argument("--compose-file", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "docker-compose.chaos.yml"))
    ap.add_argument("--project", default="pulse-chaos")
    ap.add_argument("--no-build", action="store_true")
    ap.add_argument("--keep", action="store_true", help="leave the docker stack running")
    ap.add_argument("--bin-dir", default="bin")
    ap.add_argument("--postgres-dsn", default=os.environ.get("PULSE_POSTGRES_DSN", ""))
    ap.add_argument("--etcd-endpoints", default=os.environ.get("PULSE_ETCD_ENDPOINTS", "http://127.0.0.1:2379"))
    ap.add_argument("--psql", default="psql")
    ap.add_argument("--base-port", type=int, default=18080)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    report = Report(mode=args.mode, seed=args.seed, jobs=args.jobs)
    if args.mode == "docker":
        env: Env = DockerEnv(args.compose_file, args.project, not args.no_build, args.keep)
    else:
        if not args.postgres_dsn:
            ap.error("--postgres-dsn (or PULSE_POSTGRES_DSN) is required in local mode")
        env = LocalEnv(args.bin_dir, args.postgres_dsn, args.etcd_endpoints, args.psql, args.base_port)
    try:
        return run(env, args, rng, report)
    finally:
        env.teardown()


def run(env: Env, args, rng: random.Random, report: Report) -> int:
    client = Client([n.endpoint for n in env.schedulers])
    if not wait_leader(env, None, 120):
        log("no leader elected; aborting")
        return 2
    run_id = f"chaos-{args.seed}"
    jobs = plan_jobs(rng, args.jobs, run_id)
    report.poison_jobs = sum(j["_poison"] for j in jobs)
    stop = threading.Event()
    chaos = Chaos(env, rng, report, stop)
    start = time.monotonic()
    chaos.start()

    ids: Dict[str, str] = {}

    def submit(job: dict) -> None:
        body = {k: v for k, v in job.items() if not k.startswith("_")}
        while True:
            try:
                ids[job["idempotency_key"]] = client.call("SubmitJob", body, deadline=120)["job"]["id"]
                return
            except RPCError as e:
                if e.code == "QUEUE_FULL":
                    time.sleep(0.2)
                    continue
                raise

    log(f"submitting {len(jobs)} jobs (seed {args.seed})")
    with cf.ThreadPoolExecutor(max_workers=16) as pool:
        futures = []
        for j in jobs:
            futures.append(pool.submit(submit, j))
            time.sleep(0.004)
        for f in futures:
            f.result()
    log(f"all {len(ids)} jobs accepted after {time.monotonic() - start:.1f}s; waiting for convergence")

    final: Dict[str, dict] = {}
    deadline = time.monotonic() + args.timeout
    pending = set(ids.values())
    while pending and time.monotonic() < deadline:
        def get(jid: str):
            try:
                return client.call("GetJob", {"job_id": jid}, deadline=10)["job"]
            except RPCError:
                return None
        with cf.ThreadPoolExecutor(max_workers=16) as pool:
            for job in pool.map(get, list(pending)):
                if job and job["status"] in TERMINAL:
                    final[job["id"]] = job
                    pending.discard(job["id"])
        if pending:
            log(f"{len(pending)} jobs still in flight")
            time.sleep(1)
    stop.set()
    chaos.join(timeout=120)
    report.wall_clock_sec = round(time.monotonic() - start, 2)

    poison_keys = {j["idempotency_key"] for j in jobs if j["_poison"]}
    lost = []
    latencies, created, finished = [], [], []
    for key, jid in ids.items():
        job = final.get(jid)
        want = "DEAD_LETTER" if key in poison_keys else "SUCCEEDED"
        if not job or job["status"] != want:
            lost.append(f"{key}={job['status'] if job else 'NOT_TERMINAL'}")
            continue
        report.succeeded += job["status"] == "SUCCEEDED"
        report.dead_lettered += job["status"] == "DEAD_LETTER"
        c, f = parse_ts(job["created_at"]), parse_ts(job["finished_at"])
        created.append(c)
        finished.append(f)
        latencies.append((f - c) * 1000)
    report.lost_jobs = len(lost)
    report.duplicate_final_commits = env.duplicate_commits()
    report.stored_jobs = env.job_count(run_id)
    report.stale_fencing_rejections_observed = chaos.stale_seen
    latencies.sort()
    report.latency_p50_ms = round(percentile(latencies, 0.50), 1)
    report.latency_p95_ms = round(percentile(latencies, 0.95), 1)
    report.latency_p99_ms = round(percentile(latencies, 0.99), 1)
    if created and finished:
        report.throughput_jobs_per_sec = round(len(latencies) / max(max(finished) - min(created), 1e-9), 1)

    failures = list(chaos.errors)
    if lost:
        failures.append(f"{len(lost)} lost jobs, e.g. {lost[:5]}")
    if report.duplicate_final_commits:
        failures.append(f"{report.duplicate_final_commits} duplicate final commits")
    if report.stored_jobs != len(ids) or len(ids) != len(jobs):
        failures.append(f"idempotency/accounting mismatch: {report.stored_jobs} stored, {len(ids)} accepted")
    if (report.leader_freezes or report.leader_partitions) and not report.zombie_fencing_checks:
        failures.append("split-brain faults ran but no zombie fencing check completed")
    report.passed = not failures

    out = json.dumps(report.__dict__, indent=2)
    print("\n===== pulse-scheduler chaos report =====\n" + out)
    if args.report:
        with open(args.report, "w") as fh:
            fh.write(out + "\n")
    for f in failures:
        log("FAIL: " + f)
    log("PASS" if report.passed else "FAILED")
    return 0 if report.passed else 1


if __name__ == "__main__":
    sys.exit(main())
