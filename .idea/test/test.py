from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.appName("test").master("local[*]").getOrCreate()
LOG_PATTERN = (
    r'^(\S+) (\S+) (\S+) \[([^\]]+)\]'
    r'"(\S+) (\S+) (\S+)" (\d{3}) (\S+)'
    r'(?: "([^"]*)" "([^"]*)")?$'
)

raw_df = spark.read.text("E://web-server-log-analytics//data//access.log")
logs_df = raw_df.select(
    regexp_extract("value", LOG_PATTERN,1).alias("client_ip"),
    regexp_extract("value", LOG_PATTERN, 4).alias("timestamp"),
    regexp_extract("value", LOG_PATTERN, 5).alias("http_method"),
    regexp_extract("value", LOG_PATTERN, 6).alias("url"),
    regexp_extract("value", LOG_PATTERN, 7).alias("protocol"),
    regexp_extract("value", LOG_PATTERN, 8).alias("status_code"),
    regexp_extract("value", LOG_PATTERN, 9).alias("response_size"),
).filter(col("client_ip") != '')

logs_df.show()