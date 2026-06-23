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
        ip        = parts[0]
        method    = parts[5].replace('"', '')   # GET / POST etc
        url       = parts[6]
        status    = parts[8]
        size      = parts[9] if parts[9] != '-' else '0'
        return (ip, method, url, status, size)
    except:
        return None
 
# Filter out lines that failed to parse
parsed_rdd = logs_rdd.map(parse_log_line).filter(lambda x: x is not None)

schema = StructType([
    StructField("client_ip", StringType(), True),
    StructField("method", StringType(), True),
    StructField("url", StringType(), True),
    StructField("status_code", StringType(), True),
    StructField("size", StringType(), True),
])

df = spark.createDataFrame(parsed_rdd, schema)
df.show()

print("=== Total Requests ===")
print(df.count())

print("\n=== Requests by Method ===")
request_count = df.groupBy(col("method")).agg(count(col("method")).alias("request_count")).orderBy(col("request_count").desc())
request_count.show(5)

print("\n=== Status Code Distribution ===")
status_code_dis = df.groupBy(col("status_code")).agg(count(col("status_code")).alias("count")).orderBy(col("count").desc())
status_code_dis.show()

status_category = df.withColumn("category",
    when(col("status_code").like("2%"), "2xx Success")
    .when(col("status_code").like("3%"), "3xx Redirect")
    .when(col("status_code").like("4%"), "4xx Client Error")
    .when(col("status_code").like("5%"), "5xx Server Error")
    .otherwise("Other")
).groupBy(col("category")).agg(count(col("category")).alias("count")).orderBy(col("count").desc())

status_category.show()
