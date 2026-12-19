-- Databricks notebook source
create catalog if not exists meu_catalog

-- COMMAND ----------

create schema if not exists meu_catalog.landing

-- COMMAND ----------

create volume if not exists meu_catalog.landing.files

-- COMMAND ----------

create volume if not exists meu_catalog.landing.postgres

-- COMMAND ----------

create schema if not exists meu_catalog.bronze
