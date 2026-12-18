# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("Environment", "dev", "Set the current environment/catalog name")
env = dbutils.widgets.get("Environment")

def run_pipeline():
    # Run 07-run and show its error here instead of only "Workload failed"
    import json
    result = dbutils.notebook.run("./07-run", 600, {"Environment": env, "RunType": "once", "ReturnErrors": "true"})
    if result:
        r = json.loads(result)
        if r.get("status") == "FAILED":
            raise RuntimeError(f"07-run failed at step '{r['step']}':\n{r['error']}")

# COMMAND ----------

# MAGIC %run ./02_set_up

# COMMAND ----------

SH = SetupHelper(env)
SH.cleanup()

# COMMAND ----------

run_pipeline()

# COMMAND ----------

# MAGIC %run ./03-history-loader

# COMMAND ----------

HL = HistoryLoader(env)
SH.validate()
HL.validate()

# COMMAND ----------

# MAGIC %run ./10-producer

# COMMAND ----------

PR =Producer()
PR.produce(1)
PR.validate(1)
run_pipeline()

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
BZ.validate(1)
SL.validate(1)
GL.validate(1)

# COMMAND ----------

PR.produce(2)
PR.validate(2)
run_pipeline()

# COMMAND ----------

BZ.validate(2)
SL.validate(2)
GL.validate(2)
SH.cleanup()
