"""Replay synthetic JSON events or supply a Kafka-compatible Event Hubs source."""
from pyspark.sql import functions as F

SCHEMA = "event_id STRING, customer_id STRING, event_time TIMESTAMP, amount_cents LONG"


def event_hubs(spark, kafka_options):
    # Supply credentials through the job's secret scope. Never print options.
    return (spark.readStream.format("kafka").options(**kafka_options).load()
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("event"))
            .select("event.*"))


def monitor(events, root, once=True):
    events = events.filter("event_time IS NOT NULL AND event_id IS NOT NULL AND "
                           "customer_id IS NOT NULL AND amount_cents >= 0")
    distinct = (events.withWatermark("event_time", "10 minutes")
                .dropDuplicatesWithinWatermark(["event_id"]))
    def store(batch, batch_id):
        from delta.tables import DeltaTable
        path = root + "/silver"
        if not DeltaTable.isDeltaTable(batch.sparkSession, path):
            batch.limit(0).write.format("delta").save(path)
        (DeltaTable.forPath(batch.sparkSession, path).alias("t")
         .merge(batch.dropDuplicates(["event_id"]).alias("s"), "s.event_id=t.event_id")
         .whenNotMatchedInsertAll().execute())
        totals = (batch.sparkSession.read.format("delta").load(path)
                  .groupBy("customer_id", F.window("event_time", "5 minutes"))
                  .agg(F.sum("amount_cents").alias("total_cents"), F.count("*").alias("events"))
                  .withColumn("review", (F.col("total_cents") >= 100000) | (F.col("events") >= 5)))
        totals.write.format("delta").mode("overwrite").save(root + "/gold")
    job = distinct.writeStream.foreachBatch(store).option("checkpointLocation", root + "/checkpoint")
    if once:
        job = job.trigger(availableNow=True)
    return job.start()
