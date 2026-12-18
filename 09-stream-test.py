# Databricks notebook source
dbutils.widgets.text("Environment", "dev", "Set the current environment/catalog name")

# COMMAND ----------

env = dbutils.widgets.get("Environment")
run_notebook = "/Repos/SBIT/databricks_study/07-run"

# COMMAND ----------

# MAGIC %run ./02_set_up

# COMMAND ----------

SH = SetupHelper(env)
SH.cleanup()

# COMMAND ----------

# MAGIC %run ./03-history-loader

# COMMAND ----------

# MAGIC %run ./10-producer

# COMMAND ----------

# MAGIC %run ./04-bronze

# COMMAND ----------

# MAGIC %run ./05-silver

# COMMAND ----------

# MAGIC %run ./06-gold

# COMMAND ----------

# Start 07-run in stream mode as a separate serverless job.
# The Databricks SDK authenticates automatically inside a notebook, so no host/token is needed.
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

w = WorkspaceClient()
job = w.jobs.create(
    name="stream-test",
    max_concurrent_runs=1,
    tasks=[jobs.Task(task_key="stream-test-task",
                     notebook_task=jobs.NotebookTask(notebook_path=run_notebook, source=jobs.Source.WORKSPACE))],
)
run_id = w.jobs.run_now(job_id=job.job_id,
                        notebook_params={"Environment": env, "RunType": "stream", "ProcessingTime": "1 seconds"}).run_id
print(f"Started stream job {job.job_id}, run {run_id}")

# COMMAND ----------

import time

def check_job_running():
    # Fail fast with the job's error if the stream job stopped
    run = w.jobs.get_run(run_id)
    state = run.state.life_cycle_state.value
    if state in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
        error = None
        try:
            error = w.jobs.get_run_output(run.tasks[0].run_id).error
        except Exception:
            pass
        raise RuntimeError(f"Stream job stopped ({state}): {error or run.state.state_message}")

def wait_until(description, check, timeout=15*60, interval=30):
    # Retry the validation until it passes, instead of sleeping a fixed time
    start = time.time()
    while True:
        check_job_running()
        try:
            check()
            print(f"\n>>> {description}: passed after {int(time.time() - start)} seconds\n")
            return
        except Exception as e:
            if time.time() - start > timeout:
                raise
            print(f"\n>>> {description}: not ready yet ({str(e).splitlines()[0][:200]}), retrying in {interval} seconds\n")
            time.sleep(interval)

# COMMAND ----------

try:
    HL = HistoryLoader(env)
    PR = Producer()
    wait_until("setup and history load", lambda: (SH.validate(), HL.validate()))

    # Created after setup, because their constructors USE the database
    BZ = Bronze(env)
    SL = Silver(env)
    GL = Gold(env)

    PR.produce(1)
    PR.validate(1)
    wait_until("data set 1", lambda: (BZ.validate(1), SL.validate(1), GL.validate(1)))

    PR.produce(2)
    PR.validate(2)
    wait_until("data set 2", lambda: (BZ.validate(2), SL.validate(2), GL.validate(2)))
finally:
    # Always stop the stream job, otherwise it keeps running (and costing) forever
    w.jobs.cancel_run(run_id)
    w.jobs.delete(job.job_id)
    print(f"Cancelled run {run_id} and deleted job {job.job_id}")

# COMMAND ----------

dbutils.notebook.exit("SUCCESS")
