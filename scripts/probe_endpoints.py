"""Print the scalar fields actually exposed by the monitored endpoints (schema discovery).

Usage (host): python scripts/probe_endpoints.py
"""
import json
import sys
import urllib.request

ENDPOINTS = {
    "nn_fsnamesystem": "http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem",
    "nn_fsstate": "http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState",
    "nn_activity": "http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeActivity",
    "nn_info": "http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo",
    "yarn_metrics": "http://127.0.0.1:8088/ws/v1/cluster/metrics",
    "yarn_nodes": "http://127.0.0.1:8088/ws/v1/cluster/nodes",
    "spark_master": "http://127.0.0.1:8090/json/",
}


def short(v):
    s = json.dumps(v)
    return s if len(s) < 90 else s[:90] + "..."


for name, url in ENDPOINTS.items():
    print(f"===== {name}  {url}")
    try:
        data = json.load(urllib.request.urlopen(url, timeout=5))
    except Exception as exc:  # discovery tool: report and continue
        print("  ERROR", type(exc).__name__, exc)
        continue
    if "beans" in data:
        data = data["beans"][0] if data["beans"] else {}
    for k, v in (data.items() if isinstance(data, dict) else []):
        print(f"  {k} = {short(v)}")
sys.exit(0)
