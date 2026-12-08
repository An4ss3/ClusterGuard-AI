# train-01 dataset quality summary

- Source: run `train-01`, 2026-12-07T15:20:40.934882+00:00 → 2026-12-07T16:05:43.071971+00:00 (45.0 min), 213,563 raw measurements, 105,732 feature rows, 267 windows, 396 series.
- Excluded windows (collector gap, Docker API timeout at 15:59:45): 15:59:20, 15:59:30, 15:59:40.
- Clean dataset: **264 windows**, 104,544 feature rows (396 per window), 0 contaminated, 0 missing values in the model matrices.
- One ML observation = one window. Windows overlap by 20 s, so they are not independent samples.

| Subsystem | Feature | mean | std | min | p99 | max |
|---|---|---|---|---|---|---|
| compute | `docker/cg-spark-worker-1/cpu_limit_pct/avg` | 2.87 | 2.84 | 1.11 | 15.59 | 27.57 |
| compute | `docker/cg-spark-worker-1/cpu_limit_pct/min` | 0.26 | 0.24 | 0.14 | 0.79 | 3.48 |
| compute | `docker/cg-spark-worker-2/cpu_limit_pct/avg` | 2.63 | 1.92 | 1.05 | 11.89 | 14.37 |
| compute | `docker/cg-spark-worker-2/cpu_limit_pct/min` | 0.21 | 0.14 | 0.13 | 0.70 | 1.65 |
| hdfs | `hdfs/datanode1/nn_last_contact_s/max` | 2.00 | 0.00 | 2.00 | 2.00 | 2.00 |
| hdfs | `hdfs/datanode2/nn_last_contact_s/max` | 2.01 | 0.11 | 2.00 | 2.37 | 3.00 |
| hdfs | `hdfs/namenode/under_replicated_blocks/max` | 0.14 | 0.50 | 0.00 | 2.00 | 2.00 |
| hdfs | `hdfs/namenode/total_load/avg` | 0.14 | 0.34 | 0.00 | 1.62 | 2.33 |
| hdfs | `docker/cg-namenode/cpu_pct/avg` | 1.82 | 2.08 | 0.72 | 10.36 | 17.61 |
| kafka | `kafka/cg-workload-consumer/cg.workload.events/lag/max` | 22.06 | 10.11 | 0.00 | 42.00 | 42.00 |
| kafka | `kafka/cg-workload-consumer/cg.workload.events/lag/change` | -0.20 | 16.08 | -42.00 | 40.37 | 42.00 |
| kafka | `derived/cg-workload-consumer/cg.workload.events/consume_minus_produce_rate/avg` | -0.00 | 0.56 | -1.37 | 1.38 | 1.40 |
| kafka | `kafka/cg-workload-consumer/cg.workload.events/produce_rate/avg` | 21.95 | 9.58 | 8.97 | 41.70 | 42.00 |
