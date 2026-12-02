# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

"""Sample pipeline for the AWS Glue Data Catalog lineage blog post (AWS Glue 6.1).
One script; the Glue job argument --step selects what it does.
  seed             : generate retail_raw.orders / inventory / promotions
  curate_orders    : orders JOIN promotions                 -> retail_curated.orders_curated
  curate_inventory : inventory (Spark SQL)                  -> retail_curated.inventory_curated
                     --inv_version original | edited  (edited drops in_transit_qty from available_qty)
  build_features   : orders_curated JOIN inventory_curated  -> retail_ml.demand_features
"""
import sys
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["step", "base_path"])
inv_version = sys.argv[sys.argv.index("--inv_version") + 1] if "--inv_version" in sys.argv else "original"
glueContext = GlueContext(SparkContext.getOrCreate())
spark = glueContext.spark_session
spark.sparkContext._jsc.hadoopConfiguration().set("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
BASE = args["base_path"].rstrip("/")


def write(df, db, table):
    (df.write.mode("overwrite").format("parquet").option("path", f"{BASE}/{db}/{table}/").saveAsTable(f"{db}.{table}"))
    print(f"wrote {db}.{table}: {spark.table(f'{db}.{table}').count()} rows")


step = args["step"]
if step == "seed":
    orders = (spark.range(0, 200000)
              .withColumn("order_id", F.col("id"))
              .withColumn("sku", F.concat(F.lit("SKU-"), (F.col("id") % 50).cast("string")))
              .withColumn("customer_id", (F.col("id") % 5000).cast("int"))
              .withColumn("qty", (F.col("id") % 5 + 1).cast("int"))
              .withColumn("discount", F.format_string("%.2f", (F.col("id") % 4) * 0.05))   # STRING on purpose
              .withColumn("order_date", F.date_sub(F.current_date(), (F.col("id") % 30).cast("int")))
              .drop("id"))
    inventory = (spark.range(0, 50 * 5 * 30)
                 .withColumn("sku", F.concat(F.lit("SKU-"), (F.col("id") % 50).cast("string")))
                 .withColumn("warehouse_id", F.concat(F.lit("WH-"), ((F.col("id") / 50) % 5).cast("int").cast("string")))
                 .withColumn("snapshot_date", F.date_sub(F.current_date(), (F.col("id") % 30).cast("int")))
                 .withColumn("on_hand_qty", (F.col("id") * 7 % 400 + 20).cast("int"))
                 .withColumn("in_transit_qty", (F.col("id") * 13 % 250).cast("int"))
                 .drop("id"))
    promotions = (spark.range(0, 100)
                  .withColumn("promo_id", F.col("id").cast("int"))
                  .withColumn("sku", F.concat(F.lit("SKU-"), (F.col("id") % 50).cast("string")))
                  .withColumn("promo_type", F.when(F.col("id") % 2 == 0, "BOGO").otherwise("PCT_OFF"))
                  .drop("id"))
    write(orders, "retail_raw", "orders")
    write(inventory, "retail_raw", "inventory")
    write(promotions, "retail_raw", "promotions")
elif step == "curate_orders":
    o = spark.table("retail_raw.orders")
    p = spark.table("retail_raw.promotions").select("sku", "promo_type").dropDuplicates(["sku"])
    write(o.join(p, "sku", "left").withColumn("discount", F.col("discount")), "retail_curated", "orders_curated")
elif step == "curate_inventory":
    # Spark SQL read and DataFrame write, so the job records both table-level and column-level lineage.
    spark.table("retail_raw.inventory").createOrReplaceTempView("inventory")
    expr = "on_hand_qty + in_transit_qty" if inv_version == "original" else "on_hand_qty"
    curated = spark.sql(f"SELECT sku, warehouse_id, snapshot_date, {expr} AS available_qty FROM inventory")
    write(curated, "retail_curated", "inventory_curated")
elif step == "build_features":
    o = spark.table("retail_curated.orders_curated")
    i = spark.table("retail_curated.inventory_curated")
    od = (o.groupBy("sku", "order_date").agg(F.sum("qty").alias("units_sold"),
          F.avg(F.col("discount").cast("double")).alias("avg_discount")))
    iv = (i.groupBy("sku", F.col("snapshot_date").alias("order_date")).agg(F.sum("available_qty").alias("available_qty")))
    feats = (od.join(iv, ["sku", "order_date"], "left")
             .withColumn("stock_cover_days", F.col("available_qty") / F.greatest(F.col("units_sold"), F.lit(1)))
             .select(F.col("units_sold").cast("double").alias("units_sold"), "avg_discount", "stock_cover_days")
             .fillna(0.0))
    # CSV without header, label first, so the table location can be a SageMaker XGBoost training channel
    (feats.write.mode("overwrite").format("csv").option("header", "false")
          .option("path", f"{BASE}/retail_ml/demand_features/").saveAsTable("retail_ml.demand_features"))
    # Spark registers a CSV table in a Spark-only form (a single column named col). Record the real columns and a
    # standard CSV format in the Data Catalog, so other engines, AWS Context, and agents see the schema.
    import boto3
    glue = boto3.client("glue")
    t = glue.get_table(DatabaseName="retail_ml", Name="demand_features")["Table"]
    sd = t["StorageDescriptor"]
    sd["Columns"] = [{"Name": f.name, "Type": "double"} for f in feats.schema.fields]
    sd["InputFormat"] = "org.apache.hadoop.mapred.TextInputFormat"
    sd["OutputFormat"] = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    sd["SerdeInfo"] = {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                       "Parameters": {"field.delim": ","}}
    keep = ("Name", "Description", "Owner", "Retention", "PartitionKeys", "TableType", "Parameters")
    table_input = {k: v for k, v in t.items() if k in keep}
    table_input["StorageDescriptor"] = sd
    table_input.setdefault("Parameters", {})["classification"] = "csv"
    glue.update_table(DatabaseName="retail_ml", TableInput=table_input)
    print("wrote retail_ml.demand_features")
else:
    raise ValueError(step)
