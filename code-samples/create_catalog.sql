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

-- COMMAND ----------

-- postgresql://neondb_owner:SENHA@ep-bitter-voice-ax3yfhlz-pooler.c-4.us-east-2.aws.neon.tech/neondb?sslmode=require&channel_binding=require
