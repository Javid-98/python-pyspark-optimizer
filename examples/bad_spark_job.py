"""A deliberately slow PySpark job. Run:  sparkcheck spark examples/bad_spark_job.py"""

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

spark = (SparkSession.builder
         .config("spark.driver.maxResultSize", "0")
         .getOrCreate())
spark.conf.set("spark.executor.memory", "16g")

orders = spark.read.csv("s3://bucket/orders/", header=True, inferSchema=True)
customers = spark.read.option("inferSchema", "true").csv("s3://bucket/customers/")


@udf(returnType=StringType())
def normalize_country(code):
    return code.strip().upper() if code else None


orders = orders.withColumn("country", normalize_country("country"))

for i in range(12):
    orders = orders.withColumn(f"month_{i}", F.when(F.col("month") == i, F.col("amount")))

if orders.count() > 0:
    print("we have orders")

w = Window.orderBy("order_date")
orders = orders.withColumn("rank", F.row_number().over(w))

joined = orders.crossJoin(customers)
joined.show()
print(joined.count())

for row in joined.collect():
    print(row["order_id"])

pdf = joined.toPandas()

lookup = orders.cache()
lookup.show()

pairs = orders.rdd.map(lambda r: (r.customer_id, r.amount)).groupByKey()

orders.orderBy("order_date").coalesce(1).write.mode("overwrite").parquet("s3://bucket/out/")

# --- memory (OOM) patterns -------------------------------------------------------
pages = orders.groupBy("customer_id").agg(F.collect_list("order_id").alias("order_ids"))

rates = spark.table("fx_rates").collect()
rates_bc = spark.sparkContext.broadcast(rates)

history = spark.read.parquet("s3://bucket/history/2020/")
for year in range(2021, 2031):
    history = history.union(spark.read.parquet(f"s3://bucket/history/{year}/"))


def score(pdf):
    return pdf


scored = orders.groupBy("customer_id").applyInPandas(score, schema=orders.schema)
orders.persist(StorageLevel.MEMORY_ONLY)
