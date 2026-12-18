# Databricks notebook source
dbutils.widgets.text("Environment", "dev", "Set the current environment/catalog name")
dbutils.widgets.text("RunType", "once", "Set once to run as a batch")
dbutils.widgets.text("ProcessingTime", "5 seconds", "Set the microbatch interval")
dbutils.widgets.text("ReturnErrors", "false", "Return errors to the calling notebook instead of failing")

# COMMAND ----------

env = dbutils.widgets.get("Environment")
once = True if dbutils.widgets.get("RunType")=="once" else False
processing_time = dbutils.widgets.get("ProcessingTime")
return_errors = dbutils.widgets.get("ReturnErrors") == "true"

def run_step(step_name, fn):
    # Run one pipeline step. When called from another notebook with ReturnErrors=true,
    # hand a short error message back to the caller (dbutils.notebook.run hides it otherwise).
    import json, re
    try:
        fn()
    except Exception as e:
        if not return_errors:
            raise
        msg = str(e)
        jvm = re.search(r"\n\s*at [\w$.]+\(", msg)
        if jvm:
            msg = msg[:jvm.start()]
        dbutils.notebook.exit(json.dumps({"status": "FAILED", "step": step_name, "error": msg.strip()[:5000]}))

if once:
    print(f"Starting sbit in batch mode.")
else:
    print(f"Starting sbit in stream mode with {processing_time} microbatch.")

# COMMAND ----------

# Classic clusters only: serverless manages these settings itself and does not support sc / most spark.conf.set calls
try:
    spark.conf.set("spark.sql.shuffle.partitions", spark.sparkContext.defaultParallelism)
    spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", True)
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", True)
    spark.conf.set("spark.sql.streaming.stateStore.providerClass", "com.databricks.sql.streaming.state.RocksDBStateStoreProvider")
except Exception as e:
    print(f"Skipping Spark configs (serverless?): {type(e).__name__}")

# COMMAND ----------

# MAGIC %run ./02_set_up

# COMMAND ----------

# MAGIC %run ./03-history-loader

# COMMAND ----------

SH = SetupHelper(env)
HL = HistoryLoader(env)

# COMMAND ----------

setup_required = spark.sql(f"SHOW DATABASES IN {SH.catalog}").filter(f"databaseName == '{SH.db_name}'").count() != 1
if setup_required:
    run_step("setup", SH.setup)
    run_step("setup validation", SH.validate)
    run_step("history load", HL.load_history)
    run_step("history validation", HL.validate)
else:
    spark.sql(f"USE {SH.catalog}.{SH.db_name}")
    # Reload history if an earlier run created the tables but failed before loading it
    if spark.table(f"{SH.catalog}.{SH.db_name}.date_lookup").count() == 0:
        run_step("history load", HL.load_history)

# COMMAND ----------

# MAGIC %run ./04-bronze

# COMMAND ----------

# MAGIC %run ./05-silver

# COMMAND ----------

# MAGIC %run ./06-gold

# COMMAND ----------

BZ = Bronze(env)
SL = Silver(env)
GL = Gold(env)

# COMMAND ----------

def is_serverless():
    # Serverless compute has no SparkContext
    try:
        spark.sparkContext
        return False
    except Exception:
        return True

# COMMAND ----------

if once or not is_serverless():
    run_step("bronze", lambda: BZ.consume(once, processing_time))
    run_step("silver", lambda: SL.upsert(once, processing_time))
    run_step("gold", lambda: GL.upsert(once, processing_time))
else:
    # Serverless does not support continuous triggers (processingTime).
    # Emulate stream mode: run the whole pipeline incrementally with availableNow,
    # wait processing_time, and repeat until the notebook/job is cancelled.
    import time
    interval = int(processing_time.split()[0]) * (60 if "minute" in processing_time else 1)
    print(f"Serverless detected: emulating stream mode with availableNow runs every {interval} seconds")
    while True:
        BZ.consume(True, processing_time)
        SL.upsert(True, processing_time)
        GL.upsert(True, processing_time)
        time.sleep(interval)
