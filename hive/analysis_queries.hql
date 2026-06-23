-- ============================================================
-- Analysis queries — run these against web_logs_parsed
-- (created in create_external_table.hql)
-- ============================================================
USE logdb;

-- 1. Total requests
SELECT COUNT(*) AS total_requests
FROM web_logs_parsed;

-- 2. Requests by HTTP method (replaces the old LIKE '%GET%' counts)
SELECT http_method, COUNT(*) AS request_count
FROM web_logs_parsed
GROUP BY http_method
ORDER BY request_count DESC;

-- 3. Status code distribution
SELECT status_code, COUNT(*) AS occurrences
FROM web_logs_parsed
GROUP BY status_code
ORDER BY occurrences DESC;

-- 4. Status category breakdown (2xx/3xx/4xx/5xx)
SELECT
    CASE
        WHEN status_code BETWEEN 200 AND 299 THEN '2xx Success'
        WHEN status_code BETWEEN 300 AND 399 THEN '3xx Redirect'
        WHEN status_code BETWEEN 400 AND 499 THEN '4xx Client Error'
        WHEN status_code BETWEEN 500 AND 599 THEN '5xx Server Error'
        ELSE 'Other'
    END AS status_category,
    COUNT(*) AS request_count
FROM web_logs_parsed
GROUP BY
    CASE
        WHEN status_code BETWEEN 200 AND 299 THEN '2xx Success'
        WHEN status_code BETWEEN 300 AND 399 THEN '3xx Redirect'
        WHEN status_code BETWEEN 400 AND 499 THEN '4xx Client Error'
        WHEN status_code BETWEEN 500 AND 599 THEN '5xx Server Error'
        ELSE 'Other'
    END;

-- 5. Top 20 client IPs by request volume
SELECT client_ip, COUNT(*) AS request_count
FROM web_logs_parsed
GROUP BY client_ip
ORDER BY request_count DESC
LIMIT 20;

-- 6. Top 20 most-requested URLs
SELECT url, COUNT(*) AS hits
FROM web_logs_parsed
GROUP BY url
ORDER BY hits DESC
LIMIT 20;

-- 7. Traffic by hour of day (useful for spotting peak load)
SELECT request_hour, COUNT(*) AS request_count
FROM web_logs_parsed
GROUP BY request_hour
ORDER BY request_hour;

-- 8. URLs generating the most errors (4xx/5xx)
SELECT url, status_code, COUNT(*) AS error_count
FROM web_logs_parsed
WHERE status_code >= 400
GROUP BY url, status_code
ORDER BY error_count DESC
LIMIT 20;

-- 9. Average response size by status code
SELECT status_code, AVG(response_size) AS avg_response_size
FROM web_logs_parsed
GROUP BY status_code
ORDER BY status_code;

-- 10. Join with client_hostname.csv (resolve IP -> hostname)
-- First, create an external table over the lookup file:
CREATE EXTERNAL TABLE IF NOT EXISTS client_hostname (
    client_ip STRING,
    hostname  STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
LOCATION '/user/cloudera/logs/lookup'
TBLPROPERTIES ("skip.header.line.count"="1");

SELECT w.client_ip, h.hostname, COUNT(*) AS request_count
FROM web_logs_parsed w
LEFT JOIN client_hostname h
    ON w.client_ip = h.client_ip
GROUP BY w.client_ip, h.hostname
ORDER BY request_count DESC
LIMIT 20;
