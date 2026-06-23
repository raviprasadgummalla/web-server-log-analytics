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
    url = parts[6]
    status = parts[8]
    return (url, status)
  except:
    return None
parsed_rdd = logs_rdd.map(parse_log_line).filter(lambda x: x is not None)


schema = StructType([
    StructField("url", StringType(), True),
    StructField("status_code", StringType(), True),
  ])

df = spark.createDataFrame(parsed_rdd, schema)
df.createOrReplaceTempView("status_logs")
df.show()


print("=== Status Code Distribution ===")

status_Code_distri = df.groupBy(col("status_code")).agg(count("*").alias("count")).orderBy(col("count").desc())
status_Code_distri.show()


print("=== Top 20 URLs with Errors (4xx / 5xx) ===")

finaldf = df.filter((col("status_code").like("4%")) | (col("status_code").like("5%"))).groupBy("url","status_code").agg(count("*").alias("error_count")).orderBy(col("error_count").desc())
finaldf.show(20, truncate=False)


import builtins

error_count = df.filter((col("status_code").like("4%")) | (col("status_code").like("5%"))).count()

total = df.count()

error_rate = builtins.round((error_count/float(total)) * 100, 2)

print(f"Total Requests : {total}")
print(f"Total Errors : {error_count}")
print(f"Error Rate : {error_rate} %")