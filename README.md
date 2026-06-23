# Web Server Log Analytics

End-to-end log analytics pipeline built with Linux, HDFS, Hive, and PySpark.
Raw Apache access logs are loaded into HDFS, parsed into structured fields
using a Hive RegexSerDe (not just string-matched), and analyzed with both
HiveQL and PySpark.

## Tools Used

- Linux
- HDFS
- Hive (RegexSerDe for structured log parsing)
- PySpark

## Project Flow

```
Raw access.log
    -> HDFS
    -> Hive external table (parsed into ip, time, method, url, status, size, etc.)
    -> HiveQL analysis
    -> PySpark analysis (log_analysis.py, top_ip.py, status_code_analysis.py)
    -> Reports written back to HDFS
```

## Setup

```bash
hdfs dfs -mkdir -p /user/cloudera/logs
hdfs dfs -mkdir -p /user/cloudera/logs/lookup
hdfs dfs -put /home/cloudera/logs/raw/access.log /user/cloudera/logs/
hdfs dfs -put /home/cloudera/logs/raw/client_hostname.csv /user/cloudera/logs/lookup/
```

> Note: `client_hostname.csv` lives in its own `lookup/` subfolder, separate
> from `access.log`. The Hive `web_logs` table location points only at the
> log file's folder, so mixing the two would break the RegexSerDe parsing.

```bash
hive -f hive/create_external_table.hql
hive -f hive/analysis_queries.hql
```

```bash
spark-submit pyspark/log_analysis.py
spark-submit pyspark/top_ip.py
spark-submit pyspark/status_code_analysis.py
```

## Features

- Structured parsing of raw logs (client IP, timestamp, HTTP method, URL,
  protocol, status code, response size) instead of LIKE-based string matching
- HTTP method breakdown (GET vs POST vs others)
- Status code distribution and 2xx/3xx/4xx/5xx categorization
- Top 20 client IPs by traffic, resolved to hostnames via `client_hostname.csv`
- Top requested URLs and top error-generating URLs
- Traffic-by-hour analysis
- Overall error rate calculation

## Screenshots

### HDFS Upload
![HDFS Upload](screenshots/1_hdfs_upload.png)

### Hive Table Creation
![Hive Table](screenshots/2_hive_table_creation.png)

### Hive Query Output
![Hive Query](screenshots/3_hive_query_output.png)

### PySpark Log Analysis
![Log Analysis](screenshots/4_pyspark_log_analysis.png)

### Top Client IPs
![Top IPs](screenshots/5_pyspark_top_ip.png)

### Status Code Analysis
![Status Codes](screenshots/6_pyspark_status_code.png)

## Possible Extensions

- Use Sqoop to pull a small reference table (e.g. status code descriptions)
  from MySQL into Hive, to round out the toolset
- Partition the Hive table by date for larger log files
- Schedule the pipeline with Oozie or Airflow
