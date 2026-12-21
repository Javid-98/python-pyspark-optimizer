"""Main techniques from *High Performance Spark* (2nd ed., Karau, Warren et al.), as before/after pairs.

Each "slow" block is flagged by sparkcheck; the "fast" block right after it is the fix it suggests.
Run:  sparkcheck spark examples/high_performance_spark.py
The examples are original code written for sparkcheck, not copied from the book.
"""

from typing import Iterator

import joblib
import pandas as pd
import psycopg2
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf, udf

spark = SparkSession.builder.getOrCreate()
sc = spark.sparkContext
events = spark.table("events")          # user_id, ts, page, amount
sessions = spark.table("sessions")      # user_id, start_ts, end_ts, day
users = spark.table("users")            # user_id, country (one row per user)


# 1. Joins need an equality (SPK021) -------------------------------------------------------------
# slow: only a range condition -> nested-loop join, every event compared with every session
in_session = events.join(sessions, (events.ts >= sessions.start_ts) & (events.ts < sessions.end_ts))
# fast: equal keys first (user and day), the range becomes an extra filter on matching rows only
in_session_fast = events.join(
    sessions,
    (events.user_id == sessions.user_id) & (F.to_date(events.ts) == sessions.day)
    & (events.ts >= sessions.start_ts) & (events.ts < sessions.end_ts))


# 2. Shrink before joining (SPK022) ---------------------------------------------------------------
# slow: every event row is shuffled for the join, then grouped
spend = events.join(users, "user_id").groupBy("user_id").agg(F.sum("amount").alias("spend"))
# fast: one row per user goes into the join
spend_fast = events.groupBy("user_id").agg(F.sum("amount").alias("spend")).join(users, "user_id")


# 3. One record at a time in mapPartitions (SPK023) ----------------------------------------------
def parse_all(lines):
    return [line.split(",") for line in lines]          # slow: the whole partition as one list


def parse_streaming(lines):
    for line in lines:                                   # fast: Spark can spill what doesn't fit
        yield line.split(",")


rows = sc.textFile("logs/").mapPartitions(parse_all)
rows_fast = sc.textFile("logs/").mapPartitions(parse_streaming)


# 4. Setup once, not per record (SPK024) ----------------------------------------------------------
@udf("double")
def score(amount):
    model = joblib.load("model.pkl")                     # slow: loads the model for every row
    return float(model.predict([[amount]])[0])


@pandas_udf("double")
def score_fast(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
    model = joblib.load("model.pkl")                     # fast: once per task
    for amounts in batches:
        yield pd.Series(model.predict(amounts.to_frame()))


def save_row(row):
    conn = psycopg2.connect("dbname=app")                # slow: one connection per record
    conn.cursor().execute("INSERT INTO t VALUES (%s)", (row[0],))
    conn.commit()


def save_partition(rows):
    conn = psycopg2.connect("dbname=app")                # fast: one connection per partition
    cur = conn.cursor()
    for row in rows:
        cur.execute("INSERT INTO t VALUES (%s)", (row[0],))
    conn.commit()


events.rdd.foreach(save_row)
events.rdd.foreachPartition(save_partition)


# 5. Aggregations must shrink (SPK025) ------------------------------------------------------------
pairs = events.rdd.map(lambda r: (r.user_id, r.page))
# slow: the "reduction" appends, so one busy user's pages all land in one task (groupByKey in disguise)
pages_per_user = pairs.aggregateByKey([], lambda acc, p: acc + [p], lambda a, b: a + b)
# fast: reduce to a fixed-size value
visits_per_user = pairs.mapValues(lambda p: 1).reduceByKey(lambda a, b: a + b)


# 6. Bounded lists, even with slice() (SPK015) -----------------------------------------------------
# slow: slice() runs after the full list is built
recent = events.groupBy("user_id").agg(F.slice(F.collect_list("page"), 1, 10).alias("pages"))
# fast: keep 10 rows per user first, then collect
w = Window.partitionBy("user_id").orderBy(F.desc("ts"))
recent_fast = (events.withColumn("rn", F.row_number().over(w)).filter("rn <= 10")
               .groupBy("user_id").agg(F.collect_list("page").alias("pages")))


# 7. Parameterized SQL (SPK026) --------------------------------------------------------------------
country = "Côte d'Ivoire"
# slow and unsafe: breaks on the quote in the value, and allows SQL injection
local = spark.sql(f"SELECT * FROM users WHERE country = '{country}'")
# fast and safe (Spark 3.4+)
local_fast = spark.sql("SELECT * FROM users WHERE country = :country", args={"country": country})
