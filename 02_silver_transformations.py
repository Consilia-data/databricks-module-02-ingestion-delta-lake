# Databricks notebook source
# MAGIC %md
# MAGIC # Bloc 2 — Cas pratique n°2
# MAGIC ## Notebook 02 — Silver : nettoyage, MERGE, schema evolution & DLT
# MAGIC
# MAGIC On part des tables Bronze créées par le **Notebook 01** et on les transforme
# MAGIC en une table Silver **unifiée**, dédupliquée, contrainte et historisée.
# MAGIC
# MAGIC **Concepts couverts (slides Module 2)** :
# MAGIC - 2.4 · Nettoyage & transformation avancée avec PySpark
# MAGIC - 2.5 · Jointures (broadcast) + Window functions (dédup déterministe, LAG, rolling)
# MAGIC - 2.1 · **MERGE INTO** idempotent + contraintes `CHECK`
# MAGIC - 2.6 · `mergeSchema` pour gérer une évolution de schéma
# MAGIC - 2.2 · Exemple de pipeline **Delta Live Tables** équivalent (commenté)
# MAGIC
# MAGIC > Règle d'or : **Bronze = append/overwrite · Silver = MERGE + CHECK · Gold = aggregate**

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Setup

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "energy_catalog"
BRONZE_SCHEMA = f"{CATALOG}.bronze"
SILVER_SCHEMA = f"{CATALOG}.silver"
VOLUME_PATH   = "/Volumes/energy_catalog/landing/raw_files"

print(f"Bronze ← {BRONZE_SCHEMA}")

print(f"Silver → {SILVER_SCHEMA}")



# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Nettoyage solar — règles métier
# MAGIC
# MAGIC | Problème Bronze | Règle Silver |
# MAGIC |-----------------|--------------|
# MAGIC | `production_kwh < 0`     | Remplacer par `NULL` (impossible physiquement) |
# MAGIC | `irradiance_w_m2 < 0`    | Remplacer par `NULL` |
# MAGIC | `status` invalide        | Standardiser en `UNKNOWN` |
# MAGIC | Doublons `(ts, site_id)` | Dédupliquer par Window (la valeur max gagne) |
# MAGIC | Colonnes d'audit Bronze  | Supprimer (re-générées en Silver) |

# COMMAND ----------

df_solar_raw = spark.table(f"{BRONZE_SCHEMA}.solar_raw")
print(f"Bronze solar : {df_solar_raw.count():,} lignes")



# COMMAND ----------





# Drop audit cols
audit_cols = [c for c in df_solar_raw.columns if c.startswith("_")]
df = df_solar_raw.drop(*audit_cols)

# Nettoyage des valeurs (section 2.4 du slide Module 2)

df_clean = (
    df
    .withColumn("production_kwh",
        F.when(F.col("production_kwh") < 0, F.lit(None))
         .otherwise(F.col("production_kwh")))
    .withColumn("irradiance_w_m2",
        F.when(F.col("irradiance_w_m2") < 0, F.lit(None))
         .otherwise(F.col("irradiance_w_m2")))
    .withColumn("status",
        F.when(F.col("status").isin("OK", "DEGRADED", "OFFLINE"), F.col("status"))
         .otherwise(F.lit("UNKNOWN")))
)



# Dédup déterministe via Window (section 2.5)
# Stratégie : pour un (timestamp, site_id) donné, on garde la production max
w_dedup = (Window.partitionBy("timestamp", "site_id")
                 .orderBy(F.col("production_kwh").desc_nulls_last()))

df_solar_clean = (
    df_clean
    .withColumn("_rn", F.row_number().over(w_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn("technology", F.lit("solar"))
    .withColumnRenamed("panel_temp_c",    "sensor_metric_1")  # temp panneau
    .withColumnRenamed("irradiance_w_m2", "sensor_metric_2")  # irradiance
)

print(f"Silver solar après dédup : {df_solar_clean.count():,} lignes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Nettoyage wind — mêmes règles, structure aplatie

# COMMAND ----------

df_wind_raw = spark.table(f"{BRONZE_SCHEMA}.wind_raw")
df_w = df_wind_raw.drop(*[c for c in df_wind_raw.columns if c.startswith("_")])

df_w_clean = (
    df_w
    .withColumn("production_kwh",
        F.when(F.col("production_kwh") < 0, F.lit(None))
         .otherwise(F.col("production_kwh")))
    .withColumn("wind_speed_ms",
        F.when(F.col("wind_speed_ms") < 0, F.lit(None))
         .otherwise(F.col("wind_speed_ms")))
    .withColumn("status",
        F.when(F.col("status").isin("OK", "DEGRADED", "OFFLINE"), F.col("status"))
         .otherwise(F.lit("UNKNOWN")))
)

df_wind_clean = (
    df_w_clean
    .withColumn("_rn", F.row_number().over(w_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn("technology", F.lit("wind"))
    .withColumnRenamed("wind_speed_ms",      "sensor_metric_1")  # vitesse
    .withColumnRenamed("wind_direction_deg", "sensor_metric_2")  # direction
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Union des deux technologies + enrichissement (jointure broadcast)
# MAGIC
# MAGIC On unifie en une seule table de faits `production` avec :
# MAGIC - une colonne discriminante `technology`
# MAGIC - des colonnes génériques `sensor_metric_1` / `sensor_metric_2`
# MAGIC - un enrichissement par jointure broadcast avec `sites_raw` (section 2.5)

# COMMAND ----------

common_cols = ["timestamp", "site_id", "technology",
               "production_kwh", "status",
               "sensor_metric_1", "sensor_metric_2"]

df_production = (
    df_solar_clean.select(common_cols)
    .union(df_wind_clean.select(common_cols))
)

# Petite table de dimensions → broadcast (broadcast join)
df_sites = spark.table(f"{BRONZE_SCHEMA}.sites_raw").select(
    "site_id", "site_name", "region", "capacity_mw"
)

df_silver = (
    df_production
    .join(F.broadcast(df_sites), on="site_id", how="left")
    .withColumn("date",   F.to_date("timestamp"))
    .withColumn("hour",   F.hour("timestamp"))
    .withColumn("capacity_factor_pct",
        F.when(F.col("capacity_mw") > 0,
               F.round(F.col("production_kwh") / (F.col("capacity_mw") * 1000) * 100, 2))
         .otherwise(F.lit(None).cast("double")))
)

print(f"Silver production unifié : {df_silver.count():,} lignes")
df_silver.groupBy("technology").count().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Premier write Silver + contraintes CHECK (section 2.1)

# COMMAND ----------

# Première écriture — overwrite pour partir propre
(
    df_silver
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("technology", "date")
    .saveAsTable(f"{SILVER_SCHEMA}.production")
)
print(f"✅ {SILVER_SCHEMA}.production créée")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Contraintes Delta — bloquent les écritures qui violent les règles métier
# MAGIC -- Le IF NOT EXISTS rend l'opération idempotente.
# MAGIC ALTER TABLE energy_catalog.silver.production 
# MAGIC   DROP CONSTRAINT IF EXISTS chk_production_positive;
# MAGIC
# MAGIC ALTER TABLE energy_catalog.silver.production
# MAGIC   DROP CONSTRAINT IF EXISTS chk_technology_valid;
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE energy_catalog.silver.production
# MAGIC   ADD CONSTRAINT chk_production_positive
# MAGIC   CHECK (production_kwh IS NULL OR production_kwh >= 0);
# MAGIC
# MAGIC ALTER TABLE energy_catalog.silver.production
# MAGIC   ADD CONSTRAINT chk_technology_valid
# MAGIC   CHECK (technology IN ('solar', 'wind'));

# COMMAND ----------

# MAGIC %md
# MAGIC - ### Pour obtenir une liste de contraintes:
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TBLPROPERTIES energy_catalog.silver.production;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Pattern MERGE INTO : upsert idempotent (section 2.1)
# MAGIC
# MAGIC On simule l'arrivée du **jour 31** (table `solar_incremental` du Notebook 01: 01_bronze_ingestion)
# MAGIC et on fait un MERGE proprement.

# COMMAND ----------

# Prépare les nouvelles données avec la même structure que Silver
try:
    df_new_solar = (
        spark.table(f"{BRONZE_SCHEMA}.solar_incremental")
        .drop(*[c for c in spark.table(f"{BRONZE_SCHEMA}.solar_incremental").columns
                if c.startswith("_")])
        .withColumn("production_kwh",
            F.when(F.col("production_kwh") < 0, F.lit(None))
             .otherwise(F.col("production_kwh")))
        .withColumn("status",
            F.when(F.col("status").isin("OK", "DEGRADED", "OFFLINE"), F.col("status"))
             .otherwise(F.lit("UNKNOWN")))
        .withColumn("technology", F.lit("solar"))
        .withColumnRenamed("panel_temp_c",    "sensor_metric_1")
        .withColumnRenamed("irradiance_w_m2", "sensor_metric_2")
        .select(*common_cols)
        .join(F.broadcast(df_sites), on="site_id", how="left")
        .withColumn("date", F.to_date("timestamp"))
        .withColumn("hour", F.hour("timestamp"))
        .withColumn("capacity_factor_pct",
            F.when(F.col("capacity_mw") > 0,
                   F.round(F.col("production_kwh") / (F.col("capacity_mw") * 1000) * 100, 2))
             .otherwise(F.lit(None).cast("double")))
    )

    df_new_solar.createOrReplaceTempView("production_updates")
    print(f"Updates prêts : {df_new_solar.count()} lignes")
except Exception as e:
    print(f"⚠️  Pas de delta incrémental dispo : {e}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MERGE INTO Delta — upsert atomique
# MAGIC MERGE INTO energy_catalog.silver.production AS target
# MAGIC USING production_updates AS source
# MAGIC   ON  target.timestamp = source.timestamp
# MAGIC   AND target.site_id   = source.site_id
# MAGIC
# MAGIC WHEN MATCHED AND source.production_kwh <> target.production_kwh THEN
# MAGIC   UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DESCRIBE HISTORY pour vérifier qu'on a une opération MERGE versionnée
# MAGIC DESCRIBE HISTORY energy_catalog.silver.production LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Window functions avancées (section 2.5)
# MAGIC
# MAGIC On crée une vue enrichie avec :
# MAGIC - `LAG` — production de l'heure précédente
# MAGIC - **Moyenne glissante 24h** (`rowsBetween`)
# MAGIC - **Rang** journalier par techno (`dense_rank`)

# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.window import Window


w_site_time = Window.partitionBy("site_id").orderBy("timestamp")

w_24h       = (Window.partitionBy("site_id").orderBy("timestamp")
                     .rowsBetween(-23, 0))

w_daily     = (Window.partitionBy("date", "technology")
                     .orderBy(F.col("production_kwh").desc()))

df_enriched = (
    spark.table(f"{SILVER_SCHEMA}.production")
    .withColumn("prev_hour_kwh",  F.lag("production_kwh", 1).over(w_site_time))
    .withColumn("rolling_24h_avg_kwh",
                F.round(F.avg("production_kwh").over(w_24h), 2))
    .withColumn("hourly_rank_in_techno",
                F.dense_rank().over(w_daily))
)



# Échantillon : top performers d'un jour donné


df_enriched.filter(F.col("date") == "2026-04-15").orderBy("hourly_rank_in_techno").limit(10).display()




# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Schema evolution (section 2.6)
# MAGIC
# MAGIC Le jour 32, un nouveau capteur ajoute une colonne `humidity_pct`.
# MAGIC On utilise `mergeSchema=true` pour intégrer cette colonne **sans casser** la table.

# COMMAND ----------

V2_PATH = f"{VOLUME_PATH}/_v2/solar_with_humidity.csv"



# Lecture du nouveau format
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
v2_schema = StructType([
    StructField("timestamp",       TimestampType(), nullable=False),
    StructField("site_id",         StringType(),    nullable=False),
    StructField("panel_temp_c",    DoubleType(),    nullable=True),
    StructField("irradiance_w_m2", DoubleType(),    nullable=True),
    StructField("production_kwh",  DoubleType(),    nullable=True),
    StructField("status",          StringType(),    nullable=True),
    StructField("humidity_pct",    DoubleType(),    nullable=True),    
])

df_v2 = (
    spark.read.option("header", "true").schema(v2_schema).csv(V2_PATH)
    .withColumn("technology", F.lit("solar"))
    .withColumnRenamed("panel_temp_c",    "sensor_metric_1")
    .withColumnRenamed("irradiance_w_m2", "sensor_metric_2")
    .join(F.broadcast(df_sites), on="site_id", how="left")
    .withColumn("date", F.to_date("timestamp"))
    .withColumn("hour", F.hour("timestamp"))
    .withColumn("capacity_factor_pct",
        F.when(F.col("capacity_mw") > 0,
               F.round(F.col("production_kwh") / (F.col("capacity_mw") * 1000) * 100, 2))
         .otherwise(F.lit(None).cast("double")))
)

# Sans mergeSchema, Spark échoue. AVEC, la colonne est ajoutée silencieusement.
(
    df_v2.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")           # ← LA clé
        .saveAsTable(f"{SILVER_SCHEMA}.production")
)
print("✅ Schema evolution effectuée")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- La colonne humidity_pct apparaît, NULL pour les anciennes lignes
# MAGIC DESCRIBE energy_catalog.silver.production;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT date, technology, COUNT(*) AS n,
# MAGIC        COUNT(humidity_pct) AS n_avec_humidity
# MAGIC FROM energy_catalog.silver.production
# MAGIC GROUP BY date, technology
# MAGIC HAVING n_avec_humidity > 0
# MAGIC ORDER BY date DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · OPTIMIZE + Z-ORDER (clôture Silver)

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE energy_catalog.silver.production
# MAGIC ZORDER BY (site_id, timestamp);

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Bonus — Équivalent en Delta Live Tables (section 2.2)
# MAGIC
# MAGIC Le même pipeline, écrit en **déclaratif** avec DLT.
# MAGIC On déclare ce que doit produire la table, pas COMMENT.
# MAGIC
# MAGIC > 📌 Ce bloc est en commentaire car il doit être exécuté dans un
# MAGIC > **pipeline DLT dédié** (Workflows → Delta Live Tables → Create Pipeline),
# MAGIC > pas dans un notebook interactif standard.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC import dlt
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC # ── BRONZE — ingestion incrémentale ──────────────────────────────
# MAGIC @dlt.table(comment="Solar raw — Auto Loader")
# MAGIC def solar_bronze():
# MAGIC     return (spark.readStream
# MAGIC         .format("cloudFiles")
# MAGIC         .option("cloudFiles.format", "csv")
# MAGIC         .option("header", "true")
# MAGIC         .load("/Volumes/energy_catalog/landing/raw_files/_new_files/"))
# MAGIC
# MAGIC # ── SILVER — qualité enforcée déclarativement ────────────────────
# MAGIC @dlt.table(comment="Solar cleaned")
# MAGIC @dlt.expect_or_drop("valid_kwh",   "production_kwh IS NULL OR production_kwh >= 0")
# MAGIC @dlt.expect_or_drop("known_site",  "site_id IS NOT NULL")
# MAGIC @dlt.expect("known_status",        "status IN ('OK','DEGRADED','OFFLINE')")
# MAGIC def solar_silver():
# MAGIC     return (dlt.read_stream("solar_bronze")
# MAGIC         .dropDuplicates(["timestamp", "site_id"])
# MAGIC         .withColumn("date", F.to_date("timestamp"))
# MAGIC         .withColumn("technology", F.lit("solar")))
# MAGIC
# MAGIC # ── GOLD — agrégation Materialized View ──────────────────────────
# MAGIC @dlt.table(comment="Daily KPIs by site")
# MAGIC def daily_kpis():
# MAGIC     return (dlt.read("solar_silver")
# MAGIC         .groupBy("date", "site_id")
# MAGIC         .agg(F.sum("production_kwh").alias("total_kwh"),
# MAGIC              F.avg("production_kwh").alias("avg_kwh")))
# MAGIC ```
# MAGIC
# MAGIC **Ce que DLT t'apporte gratuitement** :
# MAGIC - ✅ DAG auto-déduit (`solar_bronze` → `solar_silver` → `daily_kpis`)
# MAGIC - ✅ Métriques de qualité dans l'UI (combien d'enregistrements `OR DROP` ?)
# MAGIC - ✅ Reprise sur erreur via checkpoints automatiques
# MAGIC - ✅ Scaling cluster et OPTIMIZE périodiques pris en charge

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Récapitulatif Notebook 02
# MAGIC
# MAGIC ### Ce qui a été démontré
# MAGIC | Concept Module 2 | Section du notebook |
# MAGIC |------------------|---------------------|
# MAGIC | Nettoyage PySpark (`when`, `na.fill`)              | §1, §2 |
# MAGIC | Window functions (`row_number`, `lag`, rolling)    | §1, §6 |
# MAGIC | Jointure `broadcast` sur petite dimension          | §3 |
# MAGIC | `MERGE INTO` Delta idempotent                      | §5 |
# MAGIC | Contraintes `CHECK`                                | §4 |
# MAGIC | Schema evolution avec `mergeSchema=true`           | §7 |
# MAGIC | `OPTIMIZE` + `ZORDER`                              | §8 |
# MAGIC | Équivalent Delta Live Tables                       | §9 |
# MAGIC
# MAGIC ### 🧠 Questions de révision
# MAGIC 1. Pourquoi `F.broadcast(df_sites)` ? Quand est-ce contre-productif ?
# MAGIC 2. `dropDuplicates()` vs `Window + row_number()` — laquelle est déterministe ?
# MAGIC 3. Que ferait Spark sans `mergeSchema=true` au §7 ?
# MAGIC 4. Pourquoi un `MERGE INTO` est-il préférable à `INSERT OVERWRITE` ici ?
# MAGIC 5. Quel `OPTIMIZE` recommanderais-tu si la BI ne lit que les 7 derniers jours ?