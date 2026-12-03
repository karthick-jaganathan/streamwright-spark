<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://docs.streamwright.net/img/readme/logo-dark-mode.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://docs.streamwright.net/img/readme/logo.svg">
    <img alt="StreamWright" src="https://docs.streamwright.net/img/readme/logo-tile.svg" height="92">
  </picture>
</div>
<p align="center">
  <a href="https://pypi.org/project/streamwright-spark/"><img src="https://img.shields.io/pypi/v/streamwright-spark.svg" alt="PyPI"></a>
  <a href="https://pypi.org/project/streamwright-spark/"><img src="https://img.shields.io/pypi/pyversions/streamwright-spark.svg" alt="Python"></a>
  <a href="https://pypi.org/project/streamwright-spark/"><img src="https://img.shields.io/pypi/l/streamwright-spark.svg" alt="License"></a>
  <a href="https://docs.streamwright.net/spark/overview/"><img src="https://img.shields.io/badge/docs-streamwright.net-brightgreen.svg" alt="Docs"></a>
</p>
<p align="center">
  <a href="https://streamwright.net">streamwright.net</a>
  ·
  <a href="https://docs.streamwright.net/spark/overview/">Spark documentation</a>
  ·
  <a href="https://pypi.org/project/streamwright/">StreamWright</a>
  ·
  <a href="https://github.com/karthick-jaganathan/streamwright-spark">GitHub</a>
</p>

# StreamWright Spark

`kind: SparkJob` for [StreamWright](https://pypi.org/project/streamwright/): declarative batch pipelines on Apache Spark.

- **Read and write** object storage, Delta Lake, databases, Kafka and SQS with StreamWright connectors.
- **Exactly-once batches**: batch state, leases and output receipts; replay-safe writes.
- **Any source connector** (REST APIs, ads platforms) through driver-side call steps.
- **Runs** locally, on Spark standalone and on AWS EMR on EC2.

## Install

```bash
pip install "streamwright-spark[spark]"    # with PySpark, to run Spark on your machine (Java 11+)
sw connectors -i files
```

## Example

```yaml
# orders.yaml
kind: SparkJob
version: 1
name: daily_orders
connections:
  lake: {provider: files, roots: ["/data/lake/"]}
steps:
  - name: orders
    connection: lake
    operation:
      service: object
      method: read
      arguments: {path: "raw/orders/*.csv", format: csv, options: {header: true}}
  - name: daily_totals
    sql: SELECT CAST(ordered_at AS DATE) AS day, COUNT(*) AS orders FROM orders GROUP BY 1
outputs:
  - name: save_totals
    connection: lake
    operation:
      service: object
      method: write
      arguments: {path: "/data/lake/curated/daily_totals/", format: parquet, mode: overwrite}
    sql: SELECT * FROM daily_totals
runtime:
  state: {sqlite: /data/state/daily_orders.db}
  platform: {type: local}
```

```bash
sw spark validate orders.yaml
sw spark run orders.yaml --once
```

## Links

[Documentation](https://docs.streamwright.net/spark/overview/) ·
[StreamWright](https://github.com/karthick-jaganathan/streamwright)
