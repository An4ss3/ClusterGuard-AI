"""ClusterGuard metrics collector.

Every CG_PERIOD_S seconds (aligned on wall-clock multiples) it scrapes:
  docker  - Engine API through the read-only proxy (container state, CPU, memory, network, block IO)
  hdfs    - NameNode JMX (cluster state, blocks, capacity, per-DataNode liveness) and DataNode JMX
  yarn    - ResourceManager REST cluster metrics
  spark   - master /json/ and each worker /json/
  kafka   - end offsets vs committed offsets of the monitored consumer groups
and publishes one cg.metric.v1 event per measurement to Kafka topic cg.metrics.raw.

Missing measurements are never replaced by 0. Every scrape target also emits
`endpoint_up` (1/0) with a `status` that separates service unavailability
(unavailable, timeout) from collection failures (http_error, malformed, collector_error).
"""
from __future__ import annotations

import json
import logging
import re
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import requests

from cg.common import (STATUS_COLLECTOR_ERROR, STATUS_HTTP_ERROR, STATUS_MALFORMED, STATUS_OK,
                       STATUS_TIMEOUT, STATUS_UNAVAILABLE, TOPIC_RAW, env, env_float, env_int,
                       make_event, rate)

log = logging.getLogger("collector")

MB = 1024 * 1024
TEMP_NAME = re.compile(r"^[0-9a-f]{12}_")


class ScrapeError(Exception):
    def __init__(self, status: str, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def classify_exception(exc: Exception) -> str:
    if isinstance(exc, ScrapeError):
        return exc.status
    if isinstance(exc, requests.Timeout):
        return STATUS_TIMEOUT
    if isinstance(exc, requests.ConnectionError):
        return STATUS_UNAVAILABLE
    if isinstance(exc, requests.HTTPError):
        return STATUS_HTTP_ERROR
    if isinstance(exc, (ValueError, KeyError, TypeError, IndexError)):
        return STATUS_MALFORMED
    return STATUS_COLLECTOR_ERROR


# --------------------------------------------------------------------------- parsers
# Each parser takes decoded JSON and returns a list of (entity, metric, value, unit).
# They raise KeyError/TypeError/ValueError on malformed payloads (-> status "malformed").

def parse_nn_fsnamesystem(bean: dict) -> list[tuple]:
    e = "namenode"
    out = [
        (e, "live_datanodes", bean["NumLiveDataNodes"], "count"),
        (e, "dead_datanodes", bean["NumDeadDataNodes"], "count"),
        (e, "stale_datanodes", bean["StaleDataNodes"], "count"),
        (e, "under_replicated_blocks", bean["UnderReplicatedBlocks"], "count"),
        (e, "missing_blocks", bean["MissingBlocks"], "count"),
        (e, "corrupt_blocks", bean["CorruptBlocks"], "count"),
        (e, "pending_reconstruction_blocks", bean.get("PendingReconstructionBlocks"), "count"),
        (e, "blocks_total", bean["BlocksTotal"], "count"),
        (e, "files_total", bean["FilesTotal"], "count"),
        (e, "capacity_used_bytes", bean["CapacityUsed"], "bytes"),
        (e, "capacity_remaining_bytes", bean["CapacityRemaining"], "bytes"),
        (e, "total_load", bean.get("TotalLoad"), "count"),
        (e, "volume_failures", bean.get("VolumeFailuresTotal"), "count"),
        (e, "expired_heartbeats", bean.get("ExpiredHeartbeats"), "count"),
    ]
    total = bean["CapacityTotal"]
    if total:
        out.append((e, "capacity_used_pct", 100.0 * bean["CapacityUsed"] / total, "percent"))
    return out


def parse_nn_datanode_view(bean: dict, expected: list[str]) -> list[tuple]:
    """Per-DataNode state as seen by the NameNode (NameNodeInfo LiveNodes/DeadNodes JSON strings)."""
    live = json.loads(bean["LiveNodes"])
    dead = json.loads(bean["DeadNodes"])
    by_host = {}
    for key, info in live.items():
        by_host[key.split(":")[0]] = ("live", info)
    for key, info in dead.items():
        by_host[key.split(":")[0]] = ("dead", info)
    out = []
    for host in sorted(set(expected) | set(by_host)):
        state, info = by_host.get(host, ("unknown", {}))
        if state == "unknown":
            out.append((host, "nn_registered", 0, "bool"))
            continue
        out.append((host, "nn_registered", 1, "bool"))
        out.append((host, "nn_live", 1 if state == "live" else 0, "bool"))
        if "lastContact" in info:
            out.append((host, "nn_last_contact_s", info["lastContact"], "seconds"))
        if state == "live":
            out.append((host, "nn_num_blocks", info.get("numBlocks"), "count"))
            out.append((host, "nn_used_bytes", info.get("used"), "bytes"))
    return out


def parse_dn_activity(entity: str, bean: dict, now: float, prev: dict) -> list[tuple]:
    out = []
    for field, metric, unit, scale in (("BytesWritten", "write_kbps", "kB/s", 1 / 1024),
                                       ("BytesRead", "read_kbps", "kB/s", 1 / 1024),
                                       ("BlocksWritten", "blocks_written_per_s", "1/s", 1),
                                       ("BlocksRead", "blocks_read_per_s", "1/s", 1)):
        cur = float(bean[field])
        r = rate(prev.get((entity, field)), cur, now)
        prev[(entity, field)] = (cur, now)
        if r is not None:
            out.append((entity, metric, r * scale, unit))
    out.append((entity, "volume_failures", bean.get("VolumeFailures"), "count"))
    return out


def parse_yarn(cm: dict) -> list[tuple]:
    e = "resourcemanager"
    return [
        (e, "active_nodes", cm["activeNodes"], "count"),
        (e, "lost_nodes", cm["lostNodes"], "count"),
        (e, "unhealthy_nodes", cm["unhealthyNodes"], "count"),
        (e, "apps_running", cm["appsRunning"], "count"),
        (e, "apps_pending", cm["appsPending"], "count"),
        (e, "apps_failed", cm["appsFailed"], "count"),
        (e, "containers_allocated", cm["containersAllocated"], "count"),
        (e, "allocated_mb", cm["allocatedMB"], "MB"),
        (e, "available_mb", cm["availableMB"], "MB"),
        (e, "allocated_vcores", cm["allocatedVirtualCores"], "count"),
        (e, "available_vcores", cm["availableVirtualCores"], "count"),
    ]


def parse_spark_master(m: dict, now_ms: int) -> tuple[list[tuple], dict]:
    """Returns metrics and a map worker_id -> master-side worker record."""
    e = "spark-master"
    workers = m["workers"]
    alive = [w for w in workers if w["state"] == "ALIVE"]
    apps = m["activeapps"]
    out = [
        (e, "alive_workers", len(alive), "count"),
        (e, "registered_workers", len(workers), "count"),
        (e, "cores_total", m["cores"], "count"),
        (e, "cores_used", m["coresused"], "count"),
        (e, "cores_free", m["cores"] - m["coresused"], "count"),
        (e, "memory_total_mb", m["memory"], "MB"),
        (e, "memory_used_mb", m["memoryused"], "MB"),
        (e, "active_apps", len(apps), "count"),
        (e, "waiting_apps", sum(1 for a in apps if a.get("state") == "WAITING"), "count"),
        (e, "master_alive", 1 if m["status"] == "ALIVE" else 0, "bool"),
    ]
    by_id = {w["id"]: w for w in workers}
    return out, by_id


def parse_spark_worker(entity: str, w: dict, master_view: dict | None, now_ms: int) -> list[tuple]:
    out = [
        (entity, "cores", w["cores"], "count"),
        (entity, "cores_used", w["coresused"], "count"),
        (entity, "memory_mb", w["memory"], "MB"),
        (entity, "memory_used_mb", w["memoryused"], "MB"),
        (entity, "executors", len(w["executors"]), "count"),
    ]
    if master_view is None:
        out.append((entity, "master_alive_state", 0, "bool"))
    else:
        out.append((entity, "master_alive_state", 1 if master_view["state"] == "ALIVE" else 0, "bool"))
        hb = master_view.get("lastheartbeat")
        if hb:
            out.append((entity, "heartbeat_age_s", max(0.0, (now_ms - hb) / 1000.0), "seconds"))
    return out


def docker_container_metrics(name: str, stats: dict, now: float, prev: dict, nano_cpus: int) -> list[tuple]:
    """CPU/mem/net/IO from one one-shot stats sample. Rates use the previous sample of the
    same container (first sample after (re)start yields no rate)."""
    out = []
    cpu = stats["cpu_stats"]
    total = float(cpu["cpu_usage"]["total_usage"])
    system = cpu.get("system_cpu_usage")
    ncpu = cpu.get("online_cpus") or len(cpu["cpu_usage"].get("percpu_usage") or []) or 1
    p = prev.get((name, "cpu"))
    if system is not None:
        system = float(system)
        if p is not None and total >= p[0] and system > p[1]:
            cpu_pct = (total - p[0]) / (system - p[1]) * ncpu * 100.0   # % of one core (docker stats)
            out.append((name, "cpu_pct", cpu_pct, "percent_core"))
            limit_cores = nano_cpus / 1e9 if nano_cpus else float(ncpu)
            out.append((name, "cpu_limit_pct", cpu_pct / limit_cores, "percent"))
        prev[(name, "cpu")] = (total, system)

    mem = stats["memory_stats"]
    if "usage" in mem:
        inactive = (mem.get("stats") or {}).get("inactive_file", 0)
        used = max(0.0, float(mem["usage"]) - float(inactive))
        out.append((name, "mem_mb", used / MB, "MB"))
        if mem.get("limit"):
            out.append((name, "mem_pct", 100.0 * used / float(mem["limit"]), "percent"))

    nets = stats.get("networks") or {}
    if nets:
        rx = float(sum(n["rx_bytes"] for n in nets.values()))
        tx = float(sum(n["tx_bytes"] for n in nets.values()))
        for key, cur, metric in (("rx", rx, "net_rx_kbps"), ("tx", tx, "net_tx_kbps")):
            r = rate(prev.get((name, key)), cur, now)
            prev[(name, key)] = (cur, now)
            if r is not None:
                out.append((name, metric, r / 1024.0, "kB/s"))

    entries = (stats.get("blkio_stats") or {}).get("io_service_bytes_recursive") or []
    if entries:
        rd = float(sum(x["value"] for x in entries if x["op"].lower() == "read"))
        wr = float(sum(x["value"] for x in entries if x["op"].lower() == "write"))
        for key, cur, metric in (("blk_r", rd, "blk_read_kbps"), ("blk_w", wr, "blk_write_kbps")):
            r = rate(prev.get((name, key)), cur, now)
            prev[(name, key)] = (cur, now)
            if r is not None:
                out.append((name, metric, r / 1024.0, "kB/s"))

    pids = (stats.get("pids_stats") or {}).get("current")
    if pids is not None:
        out.append((name, "pids", pids, "count"))
    return out


def cpu_limit_nano(labels: dict) -> int:
    """CPU limit in nano-CPUs from label cg.cpu_limit (e.g. "2.0"); 0 = no limit / unknown."""
    try:
        v = float((labels or {}).get("cg.cpu_limit", "0"))
    except ValueError:
        return 0
    return int(v * 1e9) if v > 0 else 0


def kafka_lag(end_offsets: dict, committed: dict) -> dict | None:
    """end_offsets/committed: partition -> offset. Returns None when the group has no
    committed offset at all (lag undefined, not 0). Partitions without a commit count
    their full end offset as lag (Kafka semantics for auto.offset.reset=earliest)."""
    if not end_offsets or all(committed.get(p) is None for p in end_offsets):
        return None
    lags = {}
    for p, end in end_offsets.items():
        c = committed.get(p)
        lags[p] = max(0, end - (c if c is not None else 0))
    return {"lag_total": sum(lags.values()), "lag_max_partition": max(lags.values()),
            "end_offset_total": sum(end_offsets.values()),
            "committed_total": sum(c for c in committed.values() if c is not None)}


# --------------------------------------------------------------------------- collector

class Collector:
    def __init__(self):
        self.period = env_int("CG_PERIOD_S", 5)
        self.timeout = env_float("CG_SCRAPE_TIMEOUT_S", 2.5)
        self.docker_url = env("CG_DOCKER_API", "http://docker-proxy:2375")
        self.project = env("CG_COMPOSE_PROJECT", "clusterguard")
        self.nn_url = env("CG_NAMENODE_URL", "http://namenode:9870")
        self.datanodes = env("CG_DATANODES", "datanode1,datanode2").split(",")
        self.yarn_enabled = env("CG_YARN_ENABLED", "true").lower() == "true"
        self.rm_url = env("CG_RM_URL", "http://resourcemanager:8088")
        self.spark_url = env("CG_SPARK_MASTER_URL", "http://spark-master:8080")
        self.spark_workers = env("CG_SPARK_WORKERS", "spark-worker-1,spark-worker-2").split(",")
        self.kafka_bs = env("CG_KAFKA_BOOTSTRAP", "kafka:29092")
        # group:topic pairs whose lag is measured
        self.kafka_groups = [g.split(":") for g in env(
            "CG_KAFKA_GROUPS",
            "cg-workload-consumer:cg.workload.events,cg-mongo-writer:cg.features,cg-mongo-writer:cg.metrics.raw",
        ).split(",")]
        self.http = requests.Session()
        self.prev: dict = {}
        self.prev_lock = threading.Lock()
        self.limits_cache: dict = {}
        self.pool = ThreadPoolExecutor(max_workers=6)          # one task per source
        self.docker_pool = ThreadPoolExecutor(max_workers=8)   # per-container stats
        self.producer = None
        self.kafka_end_consumer = None
        self.kafka_group_consumers: dict = {}
        self.seq = 0
        self.dropped = 0
        self.stop = threading.Event()

    # ---- helpers
    def get_json(self, url: str, params=None):
        r = self.http.get(url, params=params, timeout=self.timeout)
        if r.status_code >= 400:
            raise ScrapeError(STATUS_HTTP_ERROR, f"HTTP {r.status_code}")
        try:
            return r.json()
        except ValueError as exc:
            raise ScrapeError(STATUS_MALFORMED, f"invalid JSON: {exc}") from exc

    def jmx_bean(self, base: str, qry: str) -> dict:
        data = self.get_json(f"{base}/jmx", params={"qry": qry})
        beans = data.get("beans") if isinstance(data, dict) else None
        if not beans:
            raise ScrapeError(STATUS_MALFORMED, f"no bean {qry}")
        return beans[0]

    def scrape(self, source: str, entity: str, fn):
        """Run fn() -> list of metric tuples; add endpoint_up/scrape_ms with a status."""
        t0 = time.monotonic()
        try:
            metrics = fn()
            status, detail = STATUS_OK, ""
        except Exception as exc:  # classified below, never crashes the cycle
            metrics, status, detail = [], classify_exception(exc), f"{type(exc).__name__}: {exc}"
        ms = (time.monotonic() - t0) * 1000.0
        if status != STATUS_OK:
            log.warning("scrape %s/%s %s %s", source, entity, status, detail[:160])
        return source, entity, metrics, status, ms

    # ---- sources
    def docker_metrics(self) -> list:
        """Returns a list of scrape results (one per container plus one for the API)."""
        now = time.time()
        results = []
        t0 = time.monotonic()
        try:
            filt = json.dumps({"label": [f"com.docker.compose.project={self.project}"]})
            containers = self.get_json(f"{self.docker_url}/containers/json",
                                       params={"all": "1", "filters": filt})
        except Exception as exc:
            st = classify_exception(exc)
            log.warning("docker api %s %s", st, exc)
            return [("docker", "docker-api", [], st, (time.monotonic() - t0) * 1000.0)]
        results.append(("docker", "docker-api", [], STATUS_OK, (time.monotonic() - t0) * 1000.0))

        def one(c):
            name = c["Names"][0].lstrip("/")
            labels = c.get("Labels") or {}
            if labels.get("cg.monitor") == "false" or TEMP_NAME.match(name):   # compose recreate: <id>_<name>
                return None
            state = c.get("State")
            ms = []
            ms.append((name, "up", 1 if state == "running" else 0, "bool"))
            ms.append((name, "paused", 1 if state == "paused" else 0, "bool"))
            st = c.get("Status", "")
            if "(healthy)" in st:
                ms.append((name, "healthy", 1, "bool"))
            elif "(unhealthy)" in st:
                ms.append((name, "healthy", 0, "bool"))
            if state != "running":
                with self.prev_lock:   # rates restart from scratch after the container comes back
                    for k in [k for k in self.prev if k[0] == name]:
                        self.prev.pop(k, None)
                return ("docker", name, ms, STATUS_OK, None)   # not scraped: no endpoint_up

            # CPU limit comes from the compose label cg.cpu_limit (part of the list response),
            # so the collector never needs /containers/{id}/json (which exposes Env / config).
            nano = cpu_limit_nano(labels)

            def fetch():
                stats = self.get_json(f"{self.docker_url}/containers/{c['Id']}/stats",
                                      params={"stream": "false", "one-shot": "true"})
                with self.prev_lock:
                    m = docker_container_metrics(name, stats, now, self.prev, nano)
                return ms + m
            return self.scrape("docker", name, fetch)

        for r in self.docker_pool.map(one, containers):
            if r is not None:
                results.append(r)
        return results

    def hdfs_metrics(self) -> list:
        res = [self.scrape("hdfs", "namenode", lambda: parse_nn_fsnamesystem(
                   self.jmx_bean(self.nn_url, "Hadoop:service=NameNode,name=FSNamesystem")))]
        res.append(self.scrape("hdfs", "namenode-dn-view", lambda: parse_nn_datanode_view(
            self.jmx_bean(self.nn_url, "Hadoop:service=NameNode,name=NameNodeInfo"), self.datanodes)))
        now = time.time()
        for dn in self.datanodes:
            def f(dn=dn):
                bean = self.jmx_bean(f"http://{dn}:9864", "Hadoop:service=DataNode,name=DataNodeActivity-*")
                with self.prev_lock:
                    return parse_dn_activity(dn, bean, now, self.prev)
            res.append(self.scrape("hdfs", dn, f))
        return res

    def yarn_metrics(self) -> list:
        if not self.yarn_enabled:
            return []
        return [self.scrape("yarn", "resourcemanager", lambda: parse_yarn(
            self.get_json(f"{self.rm_url}/ws/v1/cluster/metrics")["clusterMetrics"]))]

    def spark_metrics(self, now_ms: int) -> list:
        holder = {}

        def master():
            out, by_id = parse_spark_master(self.get_json(f"{self.spark_url}/json/"), now_ms)
            holder["by_id"] = by_id
            return out
        res = [self.scrape("spark", "spark-master", master)]
        for w in self.spark_workers:
            def f(w=w):
                wj = self.get_json(f"http://{w}:8081/json/")
                by_id = holder.get("by_id")
                view = by_id.get(wj["id"]) if by_id is not None else None
                out = parse_spark_worker(w, wj, view, now_ms)
                if by_id is None:   # master unreachable: do not claim the worker is unregistered
                    out = [m for m in out if m[1] != "master_alive_state"]
                return out
            res.append(self.scrape("spark", w, f))
        return res

    def _kafka_clients(self):
        from kafka import KafkaConsumer
        if self.kafka_end_consumer is None:
            self.kafka_end_consumer = KafkaConsumer(
                bootstrap_servers=self.kafka_bs, enable_auto_commit=False,
                request_timeout_ms=int(self.timeout * 1000) + 3000, bootstrap_timeout_ms=3000)
        return self.kafka_end_consumer

    def kafka_metrics(self) -> list:
        from kafka import KafkaConsumer, TopicPartition
        res = []
        now = time.time()

        def broker():
            c = self._kafka_clients()
            topics = c.topics()
            if not topics:
                raise ScrapeError(STATUS_MALFORMED, "no topics in metadata")
            return [("broker-1", "topics", len(topics), "count")]
        res.append(self.scrape("kafka", "broker-1", broker))
        if res[0][3] != STATUS_OK:
            self.reset_kafka()
            return res
        for group, topic in self.kafka_groups:
            entity = f"{group}/{topic}"

            def f(group=group, topic=topic, entity=entity):
                c = self._kafka_clients()
                parts = c.partitions_for_topic(topic)
                if not parts:
                    raise ScrapeError(STATUS_MALFORMED, f"topic {topic} has no partitions")
                tps = [TopicPartition(topic, p) for p in sorted(parts)]
                ends = c.end_offsets(tps)
                gc = self.kafka_group_consumers.get(group)
                if gc is None:   # reads committed offsets only; never subscribes / joins the group
                    gc = KafkaConsumer(bootstrap_servers=self.kafka_bs, group_id=group,
                                       enable_auto_commit=False, request_timeout_ms=6000)
                    self.kafka_group_consumers[group] = gc
                committed = {tp.partition: gc.committed(tp) for tp in tps}
                lag = kafka_lag({tp.partition: ends[tp] for tp in tps}, committed)
                out = []
                end_total = float(sum(ends.values()))
                with self.prev_lock:
                    pr = rate(self.prev.get((entity, "end")), end_total, now)
                    self.prev[(entity, "end")] = (end_total, now)
                    if pr is not None:
                        out.append((entity, "produce_rate", pr, "msg/s"))
                    if lag is not None:
                        cr = rate(self.prev.get((entity, "committed")), float(lag["committed_total"]), now)
                        self.prev[(entity, "committed")] = (float(lag["committed_total"]), now)
                        if cr is not None:
                            out.append((entity, "consume_rate", cr, "msg/s"))
                out.append((entity, "end_offset_total", end_total, "count"))
                if lag is not None:
                    out += [(entity, "lag", lag["lag_total"], "messages"),
                            (entity, "lag_max_partition", lag["lag_max_partition"], "messages"),
                            (entity, "committed_total", lag["committed_total"], "count")]
                else:
                    out.append((entity, "has_committed_offsets", 0, "bool"))
                return out
            res.append(self.scrape("kafka", entity, f))
        return res

    def reset_kafka(self):
        for c in [self.kafka_end_consumer, *self.kafka_group_consumers.values()]:
            try:
                if c is not None:
                    c.close(autocommit=False)
            except Exception:
                pass
        self.kafka_end_consumer = None
        self.kafka_group_consumers = {}

    # ---- publishing
    def producer_(self):
        from kafka import KafkaProducer
        if self.producer is None:
            self.producer = KafkaProducer(
                bootstrap_servers=self.kafka_bs, acks=1, linger_ms=50, retries=3,
                max_block_ms=2000, request_timeout_ms=10000, delivery_timeout_ms=30000,
                key_serializer=lambda k: k.encode(),
                value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode())
        return self.producer

    def publish(self, events: list[dict]) -> int:
        try:
            p = self.producer_()
        except Exception as exc:
            self.dropped += len(events)
            log.error("kafka producer unavailable, dropped %d events: %s", len(events), exc)
            return 0
        sent = 0
        for ev in events:
            try:
                p.send(TOPIC_RAW, key=ev["entity"], value=ev)
                sent += 1
            except Exception as exc:
                self.dropped += 1
                log.debug("send failed %s", exc)
        try:
            p.flush(timeout=max(1.0, self.period - 1.0))
        except Exception as exc:
            log.error("flush failed: %s", exc)
        return sent

    def cycle(self, tick_ms: int):
        self.seq += 1
        t0 = time.monotonic()
        futures = [self.pool.submit(self.docker_metrics), self.pool.submit(self.hdfs_metrics),
                   self.pool.submit(self.yarn_metrics), self.pool.submit(self.spark_metrics, tick_ms),
                   self.pool.submit(self.kafka_metrics)]
        results = []
        for f in futures:
            try:
                results += f.result(timeout=self.period * 2)
            except Exception as exc:
                log.error("source task failed: %s", exc)
                results.append(("collector", "source-task", [], STATUS_COLLECTOR_ERROR, 0.0))
        events, failures = [], 0
        for source, entity, metrics, status, ms in results:
            for (ent, metric, value, unit) in metrics:
                ev = make_event(tick_ms, source, ent, metric, value, unit, seq=self.seq)
                if ev is not None:
                    events.append(ev)
            if ms is not None:
                events.append(make_event(tick_ms, source, entity, "endpoint_up",
                                         1 if status == STATUS_OK else 0, "bool", status=status, seq=self.seq))
                events.append(make_event(tick_ms, source, entity, "scrape_ms", ms, "ms", status=status, seq=self.seq))
            failures += status != STATUS_OK
        cycle_ms = (time.monotonic() - t0) * 1000.0
        for metric, value, unit in (("cycle_ms", cycle_ms, "ms"), ("events", len(events) + 4, "count"),
                                    ("failed_targets", failures, "count"),
                                    ("dropped_events_total", self.dropped, "count")):
            events.append(make_event(tick_ms, "collector", "cg-collector", metric, value, unit, seq=self.seq))
        sent = self.publish(events)
        if self.seq % 12 == 1:
            log.info("cycle seq=%d events=%d sent=%d failed_targets=%d cycle_ms=%.0f dropped_total=%d",
                     self.seq, len(events), sent, failures, cycle_ms, self.dropped)

    def run(self):
        log.info("collector started period=%ss docker=%s yarn=%s", self.period, self.docker_url, self.yarn_enabled)
        while not self.stop.is_set():
            now = time.time()
            next_tick = (int(now) // self.period + 1) * self.period
            if self.stop.wait(next_tick - now):
                break
            try:
                self.cycle(int(next_tick * 1000))
            except Exception:
                log.exception("cycle failed")
        if self.producer:
            self.producer.flush(5)
            self.producer.close(5)
        log.info("collector stopped")


def main():
    logging.basicConfig(level=env("CG_LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.ERROR)
    c = Collector()
    signal.signal(signal.SIGTERM, lambda *_: c.stop.set())
    signal.signal(signal.SIGINT, lambda *_: c.stop.set())
    c.run()


if __name__ == "__main__":
    main()
