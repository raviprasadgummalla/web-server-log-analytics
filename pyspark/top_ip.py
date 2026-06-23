from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

if 'spark' in globals() and spark.sparkContext._jsc.sc().isStopped() == False:
    spark.stop()

spark = SparkSession.builder \
    .appName("pyspark") \
    .master("local[*]") \
    .config("spark.driver.host", "localhost") \
    .config("spark.driver.allowMultipleContexts", "true") \
    .getOrCreate()

sc = spark.sparkContext


logs_rdd = sc.textFile("/user/cloudera/logs/access.log")
def parse_log_line(line):
  try:
    parts = line.split()
    ip = parts[0]
    url = parts[6]
    return (ip, url)
  except:
    return None
parsed_rdd = logs_rdd.map(parse_log_line).filter(lambda x: x is not None)


schema = StructType([
    StructField("client_ip", StringType(), True),
    StructField("url", StringType(), True),
  ])

df = spark.createDataFrame(parsed_rdd, schema)
df.createOrReplaceTempView("ip_logs")
df.show()


print("=== Top 20 Client IPs ===")
top_Ip = df.groupBy(col("client_ip")).agg(count("*").alias("request_count")).orderBy(col("request_count").desc())
top_Ip.show(20)

print("=== Top 20 Most Visited URLs ===")
most_visit = df.groupBy(col("url")).agg(count("*").alias("hits")).orderBy(col("hits").desc())
most_visit.show(20, truncate= False)