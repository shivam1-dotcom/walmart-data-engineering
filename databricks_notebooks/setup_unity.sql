-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Create the managed Bronze schema and landing volume
-- MAGIC Set the catalog parameter to a writable, existing Unity Catalog catalog.
-- MAGIC This uses managed storage. Run once per workspace.

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS walmart_landing
COMMENT 'Parquet batches and small lookup files for the synthetic Walmart portfolio';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS walmart_landing.retail;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS walmart_bronze
COMMENT 'Latest PostgreSQL row versions and lookup snapshots';
