"""Shared by the Databricks job and local Spark integration tests. One writer per table."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window


def validate(raw, fields, groups):
    if sorted(raw.columns) != sorted(fields):
        raise ValueError("DQ_SCHEMA")
    key, entity, category = fields[:3]
    clean = (raw.select(*[F.trim(F.col(k).cast("string")).alias(k) for k in fields])
             .withColumn("parsed_day", F.expr("try_cast(business_date as date)"))
             .withColumn("parsed_ts", F.expr("try_cast(last_modified as timestamp)"))
             .withColumn("parsed_amount", F.expr("try_cast(amount as decimal(18,2))")))
    good = ((F.length(key) > 0) & (F.length(entity) > 0) & F.col(category).isin(groups)
            & F.col("parsed_day").isNotNull() & F.col("parsed_ts").isNotNull()
            & F.col("amount").rlike(r"^[+]?[0-9]+(\.[0-9]{1,2})?\z")
            & F.col("parsed_amount").isNotNull())
    good = F.coalesce(good, F.lit(False))
    valid = (clean.filter(good).select(key, entity, category,
             F.col("parsed_day").alias("business_date"),
             F.col("parsed_amount").alias("amount"),
             F.col("parsed_ts").alias("last_modified"))
             .withColumn("row_hash", F.sha2(F.to_json(F.struct(*fields)), 256)))
    return valid, clean.filter(~good)


def latest(valid, key, existing=None):
    versions = valid.select(key, "last_modified", "row_hash")
    if existing is not None:
        matches = existing.join(versions.select(key, "last_modified").distinct(),
                                [key, "last_modified"], "left_semi")
        versions = versions.unionByName(matches.select(key, "last_modified", "row_hash"))
    conflicts = (versions.groupBy(key, "last_modified")
                 .agg(F.countDistinct("row_hash").alias("variants")).filter("variants > 1"))
    if conflicts.limit(1).count():
        raise ValueError("DQ_CONFLICT: ambiguous event version")
    order = Window.partitionBy(key).orderBy(F.desc("last_modified"))
    return valid.withColumn("rn", F.row_number().over(order)).filter("rn=1").drop("rn")


def merge_events(spark, valid, key, target, history):
    # Persist every distinct version, including late arrivals and losing versions.
    # After an interrupted write the same input can safely replay both merges.
    has_history = spark.catalog.tableExists(history)
    has_target = spark.catalog.tableExists(target)
    existing = spark.table(history) if has_history else None
    if has_target:
        current = spark.table(target)
        existing = current if existing is None else existing.unionByName(current)
    winners = latest(valid, key, existing).cache()
    winners.count()
    if not has_history:
        seed = spark.table(target) if has_target else valid.limit(0)
        seed.write.format("delta").saveAsTable(history)
    if not has_target:
        valid.limit(0).write.format("delta").saveAsTable(target)
    identity = f"t.{key} = s.{key}"
    (DeltaTable.forName(spark, history).alias("t")
     .merge(valid.dropDuplicates([key, "last_modified"]).alias("s"),
            identity + " AND t.last_modified = s.last_modified")
     .whenNotMatchedInsertAll().execute())
    (DeltaTable.forName(spark, target).alias("t").merge(winners.alias("s"), identity)
     .whenMatchedUpdateAll(condition="s.last_modified > t.last_modified")
     .whenNotMatchedInsertAll().execute())
    return winners


def customer_history(changes):
    events = changes.select("customer_id", "segment", F.to_date("valid_from").alias("valid_from")).distinct()
    if events.filter("customer_id IS NULL OR segment IS NULL OR valid_from IS NULL").limit(1).count():
        raise ValueError("DQ_CUSTOMER")
    if events.groupBy("customer_id", "valid_from").count().filter("count > 1").limit(1).count():
        raise ValueError("DQ_CONFLICT: ambiguous customer segment")
    order = Window.partitionBy("customer_id").orderBy("valid_from")
    return (events.withColumn("valid_to", F.lead("valid_from").over(order))
            .withColumn("is_current", F.col("valid_to").isNull())
            .withColumn("customer_sk", F.sha2(F.to_json(F.struct("customer_id", "valid_from")), 256)))


def publish_customers(spark, changes, silver, dimension, fact, fail_after_dim=False):
    # changes must be the complete effective-date feed, including late corrections.
    history = customer_history(changes)
    if not history.limit(1).count():
        raise ValueError("DQ_EMPTY_DIMENSION")
    if spark.catalog.tableExists(dimension):
        removed = spark.table(dimension).join(history, "customer_sk", "left_anti")
        if removed.limit(1).count():
            raise ValueError("DQ_INCOMPLETE_DIMENSION")
    joined = (silver.alias("s").join(history.alias("h"), F.expr(
        "s.customer_id=h.customer_id AND s.business_date>=h.valid_from AND "
        "(h.valid_to IS NULL OR s.business_date<h.valid_to)"), "left")
        .select("s.transaction_id", "h.customer_sk", "s.amount", "s.product_type", "s.business_date"))
    if joined.filter("customer_sk IS NULL").limit(1).count():
        raise ValueError("DQ_MISSING_CUSTOMER")
    if not spark.catalog.tableExists(dimension):
        history.limit(0).write.format("delta").saveAsTable(dimension)
    (DeltaTable.forName(spark, dimension).alias("t").merge(history.alias("s"), "s.customer_sk=t.customer_sk")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    if fail_after_dim:
        raise RuntimeError("after dimension commit")
    # Silver is the complete current snapshot. Re-key facts after late changes
    # and remove obsolete rows in one Delta transaction.
    if not spark.catalog.tableExists(fact):
        joined.limit(0).write.format("delta").saveAsTable(fact)
    (DeltaTable.forName(spark, fact).alias("t")
     .merge(joined.alias("s"), "s.transaction_id=t.transaction_id")
     .whenMatchedUpdateAll(condition="NOT (s.customer_sk <=> t.customer_sk AND s.amount <=> t.amount AND s.product_type <=> t.product_type AND s.business_date <=> t.business_date)").whenNotMatchedInsertAll()
     .whenNotMatchedBySourceDelete().execute())
