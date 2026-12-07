"""Collector parsers, tested on payloads shaped like the real endpoints (captured 2026-12-07)."""
import json

import pytest
import requests

from cg import collector as col
from cg.common import STATUS_HTTP_ERROR, STATUS_MALFORMED, STATUS_TIMEOUT, STATUS_UNAVAILABLE

FSN = {"NumLiveDataNodes": 1, "NumDeadDataNodes": 1, "StaleDataNodes": 0, "UnderReplicatedBlocks": 17,
       "MissingBlocks": 0, "CorruptBlocks": 0, "PendingReconstructionBlocks": 0, "BlocksTotal": 61,
       "FilesTotal": 87, "CapacityUsed": 359682048, "CapacityRemaining": 2018998919168,
       "CapacityTotal": 2162202353664, "TotalLoad": 0, "VolumeFailuresTotal": 0, "ExpiredHeartbeats": 0}


def as_dict(metrics):
    return {(e, m): (v, u) for e, m, v, u in metrics}


def test_namenode_fsnamesystem():
    d = as_dict(col.parse_nn_fsnamesystem(FSN))
    assert d[("namenode", "live_datanodes")] == (1, "count")
    assert d[("namenode", "under_replicated_blocks")] == (17, "count")
    assert abs(d[("namenode", "capacity_used_pct")][0] - 0.016635) < 1e-4


def test_namenode_fsnamesystem_malformed_raises():
    with pytest.raises(KeyError):
        col.parse_nn_fsnamesystem({"NumLiveDataNodes": 2})


def test_datanode_view_live_dead_and_missing():
    bean = {"LiveNodes": json.dumps({"datanode1:9866": {"lastContact": 1, "numBlocks": 61, "used": 10}}),
            "DeadNodes": json.dumps({"datanode2:9866": {"lastContact": 64}})}
    d = as_dict(col.parse_nn_datanode_view(bean, ["datanode1", "datanode2", "datanode3"]))
    assert d[("datanode1", "nn_live")][0] == 1
    assert d[("datanode2", "nn_live")][0] == 0
    assert d[("datanode2", "nn_last_contact_s")][0] == 64
    assert d[("datanode3", "nn_registered")][0] == 0
    assert ("datanode3", "nn_live") not in d          # unknown, not "dead"


def test_datanode_activity_rates_need_two_samples():
    prev = {}
    bean = {"BytesWritten": 1024 * 100, "BytesRead": 0, "BlocksWritten": 1, "BlocksRead": 0, "VolumeFailures": 0}
    first = as_dict(col.parse_dn_activity("datanode1", bean, 100.0, prev))
    assert ("datanode1", "write_kbps") not in first
    bean2 = {**bean, "BytesWritten": 1024 * 600}
    second = as_dict(col.parse_dn_activity("datanode1", bean2, 105.0, prev))
    assert second[("datanode1", "write_kbps")] == (100.0, "kB/s")


def test_yarn():
    cm = {"activeNodes": 1, "lostNodes": 0, "unhealthyNodes": 0, "appsRunning": 1, "appsPending": 0,
          "appsFailed": 0, "containersAllocated": 2, "allocatedMB": 768, "availableMB": 512,
          "allocatedVirtualCores": 2, "availableVirtualCores": 0}
    d = as_dict(col.parse_yarn(cm))
    assert d[("resourcemanager", "active_nodes")] == (1, "count")
    assert d[("resourcemanager", "allocated_mb")] == (768, "MB")


MASTER = {"url": "spark://spark-master:7077", "status": "ALIVE", "cores": 4, "coresused": 4, "memory": 2048,
          "memoryused": 2048, "workers": [
              {"id": "worker-A", "state": "ALIVE", "lastheartbeat": 1_000_000},
              {"id": "worker-B", "state": "DEAD", "lastheartbeat": 900_000}],
          "activeapps": [{"name": "cg-spark-workload", "state": "RUNNING"}, {"name": "x", "state": "WAITING"}]}


def test_spark_master_and_worker():
    out, by_id = col.parse_spark_master(MASTER, 1_004_000)
    d = as_dict(out)
    assert d[("spark-master", "alive_workers")][0] == 1
    assert d[("spark-master", "registered_workers")][0] == 2
    assert d[("spark-master", "cores_free")][0] == 0
    assert d[("spark-master", "waiting_apps")][0] == 1
    w = {"id": "worker-A", "cores": 2, "coresused": 2, "memory": 1024, "memoryused": 1024, "executors": [{}, {}]}
    wd = as_dict(col.parse_spark_worker("spark-worker-1", w, by_id["worker-A"], 1_004_000))
    assert wd[("spark-worker-1", "heartbeat_age_s")][0] == 4.0
    assert wd[("spark-worker-1", "executors")][0] == 2
    assert wd[("spark-worker-1", "master_alive_state")][0] == 1


def _stats(total, system, usage_mb, rx, tx):
    return {"cpu_stats": {"cpu_usage": {"total_usage": total}, "system_cpu_usage": system, "online_cpus": 20},
            "memory_stats": {"usage": usage_mb * 1048576, "limit": 1024 * 1048576,
                             "stats": {"inactive_file": 0}},
            "networks": {"eth0": {"rx_bytes": rx, "tx_bytes": tx}},
            "blkio_stats": {"io_service_bytes_recursive": [{"op": "read", "value": 0}, {"op": "write", "value": 0}]},
            "pids_stats": {"current": 42}}


def test_docker_cpu_is_delta_based_and_relative_to_limit():
    prev = {}
    first = as_dict(col.docker_container_metrics("w1", _stats(0, 0, 512, 0, 0), 0.0, prev, 2_000_000_000))
    assert ("w1", "cpu_pct") not in first          # no previous sample -> no value (not 0)
    assert first[("w1", "mem_pct")][0] == 50.0
    # 2 cores fully busy for 5 s on a 20-CPU host: total += 10e9 ns, system += 20 * 5e9 ns
    second = as_dict(col.docker_container_metrics("w1", _stats(10e9, 100e9, 512, 5120, 0), 5.0, prev, 2_000_000_000))
    assert abs(second[("w1", "cpu_pct")][0] - 200.0) < 1e-6
    assert abs(second[("w1", "cpu_limit_pct")][0] - 100.0) < 1e-6
    assert second[("w1", "net_rx_kbps")][0] == 1.0
    assert second[("w1", "pids")][0] == 42


def test_kafka_lag():
    assert col.kafka_lag({0: 100, 1: 50}, {0: None, 1: None}) is None      # undefined, not 0
    lag = col.kafka_lag({0: 100, 1: 50, 2: 10}, {0: 90, 1: 50, 2: None})
    assert lag["lag_total"] == 10 + 0 + 10 and lag["lag_max_partition"] == 10
    assert lag["committed_total"] == 140


@pytest.mark.parametrize("exc,status", [
    (requests.ConnectionError("refused"), STATUS_UNAVAILABLE),
    (requests.Timeout("slow"), STATUS_TIMEOUT),
    (col.ScrapeError(STATUS_HTTP_ERROR, "500"), STATUS_HTTP_ERROR),
    (KeyError("NumLiveDataNodes"), STATUS_MALFORMED),
    (ValueError("bad json"), STATUS_MALFORMED),
])
def test_classify_exception(exc, status):
    assert col.classify_exception(exc) == status
