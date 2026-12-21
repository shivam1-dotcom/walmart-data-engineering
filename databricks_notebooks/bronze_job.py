# Databricks notebook source
# MAGIC %md
# MAGIC # Walmart · Bronze ingestion
# MAGIC Run from this repository's Git folder. Pick a staged volume batch or a managed
# MAGIC JDBC connection. Use one concurrent job run per Bronze schema.

# COMMAND ----------

import json
import sys
from pathlib import Path

from databricks.sdk.runtime import dbutils, spark

# Databricks uses the notebook's directory as the working directory.
for base in [Path.cwd(), *Path.cwd().parents]:
    if (base / "databricks_notebooks" / "config" / "sources.py").is_file():
        sys.path.insert(0, str(base))
        break

from databricks_notebooks.ingestion.job import run_job  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "walmart_bronze")
dbutils.widgets.text("source_schema", "retail")
dbutils.widgets.text("batch_path", "")
dbutils.widgets.text("jdbc_connection", "")
dbutils.widgets.text("lookup_path", "")
dbutils.widgets.text("backfill_start", "")
dbutils.widgets.text("backfill_end", "")
dbutils.widgets.text("backfill_tables", "")
dbutils.widgets.text("overlap_minutes", "5")

# COMMAND ----------

spark.sql("SET TIME ZONE 'UTC'")
results = run_job(spark, dbutils.widgets.getAll())
dbutils.notebook.exit(json.dumps(results, default=str))
