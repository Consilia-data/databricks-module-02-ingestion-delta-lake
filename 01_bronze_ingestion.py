# Databricks notebook source
# MAGIC %md
# MAGIC # Module 2 — Cas pratique n°2
# MAGIC ## Notebook 01 — Ingestion multi-format et couche Bronze
# MAGIC
# MAGIC **Scénario** : un drop quotidien arrive dans ADLS sous trois formats :
# MAGIC - `sites.csv` — référentiel des centrales (CSV)
# MAGIC - `solar_production.csv` — capteurs solaires (CSV, ~2200 lignes)
# MAGIC - `wind_production.json` — capteurs éoliens (JSON imbriqué, NDJSON)
# MAGIC - `legacy_2024.parquet` — historique annuel (Parquet)
# MAGIC
# MAGIC **Concepts couverts (slides Module 2)** :
# MAGIC - 2.1 · Delta Lake : ACID, versioning, time travel, `DESCRIBE HISTORY`, `RESTORE`
# MAGIC - 2.3 · Lecture multi-format (CSV / Parquet / JSON imbriqué + `explode`)
# MAGIC - 2.6 · Chargement incrémental avec **Auto Loader** (`cloudFiles`)
# MAGIC - Règle Bronze : *append/overwrite + colonnes d'audit, jamais de MERGE*
# MAGIC
# MAGIC > 💡 **Prérequis** : Unity Catalog activé, données déjà uploadées dans le Volume
# MAGIC > `energy_catalog.landing.raw_files/` (cf. Notebook 0 / Module 1).

# COMMAND ----------

# MAGIC %sql
# MAGIC use energy_catalog.bronze_energy

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Setup — paramètres et structure Unity Catalog

# COMMAND ----------

# Widgets centralisés (cf. bonne pratique #8 du Module 1)
dbutils.widgets.text("catalog", "energy_catalog", "Catalog Unity Catalog")


dbutils.widgets.text("volume_path",
                     "/Volumes/energy_catalog/landing/raw_files",
                     "Chemin Volume des fichiers bruts")


dbutils.widgets.text("checkpoint_root",
                     "/Volumes/energy_catalog/landing/checkpoints",
                     "Racine des checkpoints Auto Loader")

CATALOG       = dbutils.widgets.get("catalog")
VOLUME_PATH   = dbutils.widgets.get("volume_path")



CHECKPOINT    = dbutils.widgets.get("checkpoint_root")
BRONZE_SCHEMA = f"{CATALOG}.bronze"

print(f"CATALOG       = {CATALOG}")
print(f"VOLUME_PATH   = {VOLUME_PATH}")
print(f"CHECKPOINT    = {CHECKPOINT}")
print(f"BRONZE_SCHEMA = {BRONZE_SCHEMA}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Idempotent : on peut relancer ce notebook autant de fois que voulu
# MAGIC CREATE CATALOG IF NOT EXISTS energy_catalog
# MAGIC   COMMENT "Plateforme SolarWind Analytics";
# MAGIC
# MAGIC USE CATALOG energy_catalog;
# MAGIC CREATE SCHEMA IF NOT EXISTS landing
# MAGIC   COMMENT "Zone d'atterrissage des fichiers sources";
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze
# MAGIC   COMMENT "Couche Bronze — ingestion fidèle en Delta";
# MAGIC CREATE SCHEMA IF NOT EXISTS silver
# MAGIC   COMMENT "Couche Silver — données nettoyées, dédupliquées";
# MAGIC CREATE SCHEMA IF NOT EXISTS gold
# MAGIC   COMMENT "Couche Gold — KPIs métier";
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS energy_catalog.landing.raw_files;
# MAGIC CREATE VOLUME IF NOT EXISTS energy_catalog.landing.checkpoints;

# COMMAND ----------

# Vérifie la présence des fichiers attendus
expected = ["sites.csv", "solar_production.csv",
            "wind_production.json", "legacy_2024.parquet"]
try:
    found = {f.name for f in dbutils.fs.ls(VOLUME_PATH)}
    for name in expected:
        ok = "✅" if name in found else "❌"
        print(f"  {ok}  {name}")
except Exception as e:
    print(f"⚠️  Volume vide ou non monté : {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Ingestion CSV — référentiel `sites_raw`
# MAGIC
# MAGIC Petite table statique → lecture batch simple en mode `overwrite`.
# MAGIC
# MAGIC **Règle Bronze** : on n'ajoute que des métadonnées, on ne modifie aucune valeur.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField,
                               StringType, DoubleType, IntegerType, TimestampType)




# COMMAND ----------


# Schéma explicite (bonne pratique #1 — pas d'inferSchema en prod)
sites_schema = StructType([
    StructField("site_id",     StringType(), nullable=False),
    StructField("site_name",   StringType(), nullable=False),
    StructField("region",      StringType(), nullable=True),
    StructField("technology",  StringType(), nullable=False),
    StructField("capacity_mw", DoubleType(), nullable=True),
    StructField("latitude",    DoubleType(), nullable=True),
    StructField("longitude",   DoubleType(), nullable=True),
])

df_sites = (
    spark.read
    .option("header", "true")
    .schema(sites_schema)
    .csv(f"{VOLUME_PATH}/sites.csv")
)


# COMMAND ----------


# Ajout des colonnes d'audit Bronze (bonne pratique #2)
df_sites_bronze = df_sites.withColumns({
    "_ingested_at":  F.current_timestamp(),
    "_source_file":  F.col("_metadata.file_path"),
    "_batch_id":     F.lit("init"),
})

(
    df_sites_bronze
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{BRONZE_SCHEMA}.sites_raw")
)

print(f"✅ {BRONZE_SCHEMA}.sites_raw  ·  {df_sites_bronze.count()} lignes")
display(df_sites_bronze)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Ingestion CSV volumineux — `solar_raw`
# MAGIC
# MAGIC Plusieurs milliers de lignes / jour → on partitionne par `_year` / `_month`
# MAGIC pour favoriser le pruning et préparer un OPTIMIZE ciblé en Silver.

# COMMAND ----------

solar_schema = StructType([
    StructField("timestamp",       TimestampType(), nullable=False),
    StructField("site_id",         StringType(),    nullable=False),
    StructField("panel_temp_c",    DoubleType(),    nullable=True),
    StructField("irradiance_w_m2", DoubleType(),    nullable=True),
    StructField("production_kwh",  DoubleType(),    nullable=True),
    StructField("status",          StringType(),    nullable=True),
])

df_solar = (
    spark.read
    .option("header", "true")
    .schema(solar_schema)
    .csv(f"{VOLUME_PATH}/solar_production.csv")
)

df_solar_bronze = df_solar.withColumns({
    "_ingested_at": F.current_timestamp(),
    "_source_file": F.col("_metadata.file_path"),
    "_year":        F.year("timestamp"),
    "_month":       F.month("timestamp"),
})

(
    df_solar_bronze
    .write.format("delta")
    .mode("overwrite")
    .partitionBy("_year", "_month")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{BRONZE_SCHEMA}.solar_raw")
)

print(f"✅ {BRONZE_SCHEMA}.solar_raw  ·  {df_solar_bronze.count():,} lignes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Ingestion JSON imbriqué : `wind_raw`
# MAGIC
# MAGIC Le fichier `wind_production.json` est en **NDJSON** (un objet JSON par ligne).
# MAGIC La sous-structure `metrics` est un objet imbriqué qu'on aplatit pour Silver.

# COMMAND ----------

# Schéma imbriqué — bonne pratique pour gros JSON
wind_schema = StructType([
    StructField("timestamp", TimestampType(), nullable=False),
    StructField("site_id",   StringType(),    nullable=False),
    StructField("metrics",   StructType([
        StructField("wind_speed_ms",      DoubleType(),  nullable=True),
        StructField("wind_direction_deg", IntegerType(), nullable=True),
    ])),
    StructField("production_kwh", DoubleType(), nullable=True),
    StructField("status",         StringType(), nullable=True),
])


df_wind = (
    spark.read
    .schema(wind_schema)
    .json(f"{VOLUME_PATH}/wind_production.json")
)

# Aplatissement via dot-notation
df_wind_flat = df_wind.select(
    "timestamp",
    "site_id",
    F.col("metrics.wind_speed_ms").alias("wind_speed_ms"),
    F.col("metrics.wind_direction_deg").alias("wind_direction_deg"),
    "production_kwh",
    "status",
)

df_wind_bronze = df_wind_flat.withColumns({
    "_ingested_at": F.current_timestamp(),
    "_source_file": F.col("_metadata.file_path").alias("_source_file"),
    "_year":        F.year("timestamp"),
    "_month":       F.month("timestamp"),
})

(
    df_wind_bronze
    .write.format("delta")
    .mode("overwrite")
    .partitionBy("_year", "_month")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{BRONZE_SCHEMA}.wind_raw")
)

print(f"✅ {BRONZE_SCHEMA}.wind_raw  ·  {df_wind_bronze.count():,} lignes")
df_wind_bronze.printSchema()

 

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Ingestion Parquet — historique `legacy_2024_raw`
# MAGIC
# MAGIC Le Parquet porte son schéma → pas besoin d'en redéfinir un.

# COMMAND ----------

df_legacy = spark.read.parquet(f"{VOLUME_PATH}/legacy_2024.parquet")

df_legacy_bronze = df_legacy.withColumns({
    "_ingested_at": F.current_timestamp(),
    "_source_file": F.col("_metadata.file_path"),
})

(
    df_legacy_bronze
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{BRONZE_SCHEMA}.legacy_2024_raw")
)

print(f"✅ {BRONZE_SCHEMA}.legacy_2024_raw  ·  {df_legacy_bronze.count():,} lignes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Démo Delta Lake: Time Travel et historisation
# MAGIC
# MAGIC C'est le cœur de la **section 2.1** : ACID + versioning + time travel.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Toutes les opérations écrites sur la table sont tracées
# MAGIC DESCRIBE HISTORY energy_catalog.bronze.solar_raw;

# COMMAND ----------

# Simule une 2e écriture pour avoir plusieurs versions
df_partial = df_solar_bronze.filter(F.col("status") == "OK").limit(100)
(
    df_partial
    .write.format("delta")
    .mode("append")
    .saveAsTable(f"{BRONZE_SCHEMA}.solar_raw")
)
print("✅ Nouvelle version créée (100 lignes appendées)")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compare la version actuelle et la version initiale
# MAGIC SELECT 'current'   AS version, COUNT(*) AS n FROM energy_catalog.bronze.solar_raw
# MAGIC UNION ALL
# MAGIC SELECT 'version 0' AS version, COUNT(*) AS n
# MAGIC   FROM energy_catalog.bronze.solar_raw VERSION AS OF 0;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Restaure la version 0 — démo rollback Delta
# MAGIC RESTORE TABLE energy_catalog.bronze.solar_raw TO VERSION AS OF 0;
# MAGIC SELECT COUNT(*) AS n_apres_restore FROM energy_catalog.bronze.solar_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Le RESTORE est lui-même une opération versionnée
# MAGIC DESCRIBE HISTORY energy_catalog.bronze.solar_raw LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Chargement incrémental avec Auto Loader (section 2.6)
# MAGIC
# MAGIC On simule l'arrivée d'un nouveau drop dans `_new_files/`.
# MAGIC Auto Loader ne retraite **que les fichiers non vus**, grâce à un checkpoint.

# COMMAND ----------

NEW_FILES_PATH = f"{VOLUME_PATH}/_new_files"
CHECKPOINT_SOLAR = f"{CHECKPOINT}/solar_autoloader"
TARGET_TABLE = f"{BRONZE_SCHEMA}.solar_incremental"

# Vérifie qu'il y a bien un nouveau fichier
try:
    new_files = dbutils.fs.ls(NEW_FILES_PATH)
    for f in new_files:
        print(f"  📄 {f.name}  ({f.size/1024:.1f} KB)")
except Exception:
    print(f"⚠️  Pas de fichiers dans {NEW_FILES_PATH}")

# COMMAND ----------

(
    spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_SOLAR}/schema")
        .option("header", "true")
        .schema(solar_schema)
        .load(NEW_FILES_PATH)
    .withColumns({
        "_ingested_at": F.current_timestamp(),
        "_source_file": F.col("_metadata.file_path"),
        "_year":        F.year("timestamp"),
        "_month":       F.month("timestamp"),
    })
    .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_SOLAR)
        .trigger(availableNow=True)            # batch-incrémental : traite et s'arrête
        .toTable(TARGET_TABLE)
).awaitTermination()

print(f"✅ Ingestion incrémentale terminée → {TARGET_TABLE}")
spark.table(TARGET_TABLE).groupBy("_source_file").count().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 🧪 Test d'idempotence
# MAGIC
# MAGIC Relancer la même cellule **ne re-traite pas** le fichier déjà vu — c'est
# MAGIC tout l'intérêt d'Auto Loader vs `spark.read.csv()`.

# COMMAND ----------

before = spark.table(TARGET_TABLE).count()
(
    spark.readStream
        .format("cloudFiles").option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_SOLAR}/schema")
        .option("header", "true").schema(solar_schema)
        .load(NEW_FILES_PATH)
    .withColumns({"_ingested_at": F.current_timestamp(),
                  "_source_file": F.col("_metadata.file_path"),
                  "_year": F.year("timestamp"),
                  "_month": F.month("timestamp")})
    .writeStream.format("delta").outputMode("append")
        .option("checkpointLocation", CHECKPOINT_SOLAR)
        .trigger(availableNow=True)
        .toTable(TARGET_TABLE)
).awaitTermination()

after = spark.table(TARGET_TABLE).count()
print(f"Avant re-run : {before} · Après re-run : {after}")
assert before == after, "Auto Loader devrait être idempotent !"
print("✅ Idempotence vérifiée")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Tableau de bord qualité Bronze
# MAGIC
# MAGIC En Bronze, on ne corrige rien — on **mesure** la qualité pour décider
# MAGIC du nettoyage en Silver.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'solar_raw' AS table_name,
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT site_id) AS sites,
# MAGIC     SUM(CASE WHEN production_kwh IS NULL THEN 1 END) AS null_kwh,
# MAGIC     SUM(CASE WHEN production_kwh < 0    THEN 1 END) AS negative_kwh,
# MAGIC     SUM(CASE WHEN status NOT IN ('OK','OFFLINE','DEGRADED') THEN 1 END) AS bad_status
# MAGIC FROM energy_catalog.bronze.solar_raw
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC     'wind_raw',
# MAGIC     COUNT(*), COUNT(DISTINCT site_id),
# MAGIC     SUM(CASE WHEN production_kwh IS NULL THEN 1 END),
# MAGIC     SUM(CASE WHEN production_kwh < 0    THEN 1 END),
# MAGIC     SUM(CASE WHEN status NOT IN ('OK','OFFLINE','DEGRADED') THEN 1 END)
# MAGIC FROM energy_catalog.bronze.wind_raw;

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Récapitulatif Notebook 01
# MAGIC
# MAGIC Nous avons crée :
# MAGIC
# MAGIC | Table | Source | Format | Pattern |
# MAGIC |-------|--------|--------|---------|
# MAGIC | `bronze.sites_raw`         | CSV    | Batch overwrite        | référentiel |
# MAGIC | `bronze.solar_raw`         | CSV    | Batch + partitions     | 2 175 lignes |
# MAGIC | `bronze.wind_raw`          | JSON imbriqué | Batch + flatten | 2 160 lignes |
# MAGIC | `bronze.legacy_2024_raw`   | Parquet | Batch                 | 2 190 lignes |
# MAGIC | `bronze.solar_incremental` | CSV (drop) | Auto Loader stream | idempotent |
# MAGIC
# MAGIC Nous avons  démontré  que avec Databricks, plusieurs fonctionnalités étaient possibles grâce à DeltaLake:
# MAGIC - ✅ Versioning Delta (`DESCRIBE HISTORY` · `VERSION AS OF` · `RESTORE`)
# MAGIC - ✅ Time travel et rollback
# MAGIC - ✅ Idempotence d'Auto Loader via checkpoint
# MAGIC
# MAGIC