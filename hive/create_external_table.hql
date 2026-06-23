-- ============================================================
-- web_logs: structured external table over raw access.log
-- ============================================================
-- This replaces the old "one giant STRING column" version.
-- It uses Hive's RegexSerDe to split each Apache combined-log
-- line into real columns (ip, time, request, status, etc.)
-- so you can run normal SQL instead of LIKE '%GET%' string matching.
--
-- Expected log line format (Apache "combined" log format):
-- 127.0.0.1 - - [10/Oct/2023:13:55:36 -0700] "GET /index.html HTTP/1.1" 200 2326 "-" "Mozilla/5.0"
--
-- If your log lines look different, check a few sample lines first
-- (hdfs dfs -cat /user/cloudera/logs/access.log | head -5) and adjust
-- the regex below to match.

CREATE DATABASE IF NOT EXISTS logdb;
USE logdb;

DROP TABLE IF EXISTS web_logs;

CREATE EXTERNAL TABLE web_logs (
    host        STRING,
    identity    STRING,
    user_id     STRING,
    time        STRING,
    request     STRING,
    status      STRING,
    size        STRING,
    referer     STRING,
    agent       STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES (
    "input.regex" = "([^ ]*) ([^ ]*) ([^ ]*) (-|\\[[^\\]]*\\]) ([^ \"]*|\"[^\"]*\") (-|[0-9]*) (-|[0-9]*)(?: ([^ \"]*|\".*\") ([^ \"]*|\".*\"))?",
    "output.format.string" = "%1$s %2$s %3$s %4$s %5$s %6$s %7$s %8$s %9$s"
)
STORED AS TEXTFILE
LOCATION '/user/cloudera/logs';

-- ============================================================
-- web_logs_parsed: a view that pulls method / url / protocol /
-- hour out of the raw "request" and "time" fields so every
-- downstream query works with clean columns.
-- ============================================================
DROP VIEW IF EXISTS web_logs_parsed;

CREATE VIEW web_logs_parsed AS
SELECT
    host AS client_ip,
    regexp_extract(time, '\\[(.*?):', 1)                  AS request_date,
    regexp_extract(time, ':(\\d{2}):\\d{2}:\\d{2}', 1)     AS request_hour,
    regexp_extract(request, '^"(\\S+)', 1)                 AS http_method,
    regexp_extract(request, '^"\\S+\\s(\\S+)', 1)           AS url,
    regexp_extract(request, '(HTTP/\\S+)"?$', 1)            AS protocol,
    CAST(status AS INT)                                    AS status_code,
    CASE WHEN size = '-' THEN 0 ELSE CAST(size AS BIGINT) END AS response_size,
    referer,
    agent AS user_agent
FROM web_logs;
