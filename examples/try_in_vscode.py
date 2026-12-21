"""Sample PySpark job for trying sparkcheck in VS Code.

Open this file with the sparkcheck extension installed: problems are underlined.
Hover an underline to see the suggestion; press Ctrl+. (Cmd+. on macOS) to copy the suggested code.
Every pattern below is a real-world slow or out-of-memory risk, on purpose.
"""

import psycopg2
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

spark = (SparkSession.builder
         .appName("orders-report")
         .config("spark.driver.maxResultSize", "0")                    # SPK018: no limit on collect()
         .config("spark.sql.autoBroadcastJoinThreshold", "2g")         # SPK018: huge broadcasts
         .getOrCreate())
spark.conf.set("spark.executor.memory", "16g")                         # SPK018: can't change at runtime

# --- reading --------------------------------------------------------------
orders = spark.read.csv("data/orders.csv", header=True, inferSchema=True)   # SPK006
customers = spark.read.parquet("data/customers")


# --- a Python UDF that built-in functions can replace -------------------------
@udf(returnType=StringType())
def clean_country(code):                                               # SPK003
    return code.strip().upper() if code else None


orders = orders.withColumn("country", clean_country("country"))

# --- adding columns one at a time --------------------------------------------
for c in ["amount", "tax", "shipping"]:
    orders = orders.withColumn(c, F.col(c).cast("double"))            # SPK004

# --- emptiness check that scans everything ----------------------------------
if orders.count() > 0:                                                 # SPK005
    print("we have orders")

# --- ranking without a partition key ----------------------------------------
w = Window.orderBy(F.desc("amount"))                                   # SPK008
ranked = orders.withColumn("rank", F.row_number().over(w))

# --- one huge list per customer ---------------------------------------------
history = orders.groupBy("customer_id").agg(
    F.collect_list("order_id").alias("all_orders"))                    # SPK015

# --- pulling data to the driver ---------------------------------------------
countries = spark.table("countries").collect()                         # SPK001
countries_bc = spark.sparkContext.broadcast(countries)                 # SPK016
report = ranked.toPandas()                                             # SPK002

# --- growing a DataFrame in a loop ------------------------------------------
daily = spark.read.parquet("data/daily/day=1")
for day in range(2, 32):
    daily = daily.union(spark.read.parquet(f"data/daily/day={day}"))  # SPK017

# --- caching ----------------------------------------------------------------
enriched = orders.join(customers, "customer_id")
enriched.persist(StorageLevel.MEMORY_ONLY)                             # SPK020, SPK011
enriched.show()
print(enriched.count())


# --- pandas per group --------------------------------------------------------
def summarize(pdf):
    return pdf.head(1)


summary = enriched.groupBy("country").applyInPandas(                   # SPK019
    summarize, schema=enriched.schema)

# --- writing ----------------------------------------------------------------
(enriched.orderBy("order_date")                                        # SPK013
 .coalesce(1)                                                          # SPK007
 .write.mode("overwrite").parquet("out/enriched"))


# --- plain Python that gets slow on big inputs (complexity hints) ------------
def find_duplicates(ids):
    seen = []
    dupes = []
    for i in ids:
        if i in seen:                                                  # PERF001: O(n²)
            dupes.append(i)
        seen.append(i)
    return dupes


# --- techniques from High Performance Spark (2nd ed.) ---------------------------------------
promos = spark.table("promos")                                         # product_id, start_ts, end_ts
promo_orders = orders.join(promos, (orders.ts >= promos.start_ts) & (orders.ts < promos.end_ts))  # SPK021

revenue = (orders.join(customers, "customer_id")                       # SPK022: aggregate before the join
           .groupBy("customer_id").agg(F.sum("amount").alias("revenue")))


def parse_lines(lines):
    return [line.split("\t") for line in lines]                        # SPK023: whole partition as a list


parsed = spark.sparkContext.textFile("raw/").mapPartitions(parse_lines)


def push_row(row):
    conn = psycopg2.connect("dbname=shop")                             # SPK024: one connection per row
    conn.cursor().execute("INSERT INTO seen VALUES (%s)", (row[0],))


orders.rdd.foreach(push_row)

items = orders.rdd.map(lambda r: (r.customer_id, r.product_id))
basket = items.aggregateByKey([], lambda acc, p: acc + [p], lambda a, b: a + b)  # SPK025

region = "EU"
eu = spark.sql(f"SELECT * FROM orders WHERE region = '{region}'")     # SPK026: use :region and args=
