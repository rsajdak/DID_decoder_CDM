# Databricks notebook source
# DBTITLE 1,CREATE INTERMEDIATE SCHEMA
# MAGIC %sql
# MAGIC USE CATALOG ${target_catalog};
# MAGIC CREATE SCHEMA IF NOT EXISTS ${target_schema};
# MAGIC USE SCHEMA ${target_schema};
# MAGIC CREATE TABLE IF NOT EXISTS ${target_table};

# COMMAND ----------
