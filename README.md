# databricks-module-02-ingestion-delta-lake

**LYRA Academy · Consilia-Data**  
**Module 2 — Ingestion et transformation batch avec Delta Lake**

Dans ce TP, vous construisez **SolarWind**, un pipeline Databricks qui réunit les relevés de production de centrales solaires et éoliennes. Vous chargez les fichiers sources dans des tables Delta **Bronze**, puis vous nettoyez et enrichissez les mesures pour produire une table **Silver** exploitable en SQL.

## Les notebooks du module

| Ordre | Notebook | Objectif |
|---|---|---|
| 01 | [Ingestion Bronze](./01_bronze_ingestion.py) | Lire des fichiers CSV, JSON et Parquet, conserver la trace de leur origine et charger les nouveaux fichiers avec Auto Loader. |
| 02 | [Transformations Silver](./02_silver_transformations.py) | Nettoyer les relevés, réunir les productions solaire et éolienne, enrichir les mesures et intégrer les mises à jour avec `MERGE INTO`. |

## Prérequis

- Un workspace Databricks avec **Unity Catalog** activé.
- Un compute compatible avec les notebooks Python et SQL.
- Les droits de création et d’écriture sur les schémas, tables et volumes du TP.

## Données à préparer

Le notebook utilise par défaut le volume `/Volumes/energy_catalog/landing/raw_files/`.

| Fichier ou dossier | Utilisation |
|---|---|
| `sites.csv` | Référentiel des sites, avec leur nom, leur région et leur capacité installée. |
| `solar_production.csv` | Relevés de production solaire. |
| `wind_production.json` | Relevés éoliens au format JSON imbriqué, avec un objet par ligne et les mesures dans `metrics`. |
| `legacy_2024.parquet` | Données historiques pour l’exercice de lecture Parquet. |
| `_new_files/` | Nouveau lot de fichiers CSV solaires pour tester Auto Loader et `MERGE INTO`. |
| `_v2/solar_with_humidity.csv` | Lot contenant la nouvelle colonne `humidity_pct` pour tester l’évolution du schéma. |

**Si vous utilisez le jeu SolarWind fourni en CSV**, le fichier éolien s’appelle `wind_production.csv`. Pour exécuter le notebook 01, adaptez sa cellule de lecture au CSV ou convertissez le fichier au format JSON imbriqué attendu.

## Démarrage dans Databricks

1. Dans **Workspace**, créez un **Git folder** à partir de l’URL HTTPS de ce dépôt.
2. Ouvrez `01_bronze_ingestion` et attachez-le à votre compute. Sur un workspace neuf, commencez à la section **0 · Setup**. Vous pouvez ignorer la première cellule `USE energy_catalog.bronze_energy` : le schéma utilisé ensuite est `energy_catalog.bronze`.
3. Exécutez les cellules qui créent les schémas et les volumes, déposez les fichiers sources, puis poursuivez l’ingestion Bronze. Réalisez la démonstration `RESTORE` sur les tables dédiées au TP.
4. Exécutez `02_silver_transformations` après la création des tables Bronze. Pour afficher le classement journalier, choisissez une date présente dans les données, par exemple `2024-04-15` avec le jeu SolarWind de 2024.

## Ce que vous allez expérimenter

- **Auto Loader** — Relancer une ingestion avec le même checkpoint et vérifier que le nombre de lignes reste stable lorsqu’aucun nouveau fichier n’a été déposé.
- **Jointure broadcast** — Enrichir chaque mesure avec le nom, la région et la capacité du site grâce au petit référentiel `sites_raw`.
- **Fonctions de fenêtre** — Comparer la production au relevé précédent avec `LAG`, calculer une moyenne sur les 24 derniers relevés et classer les productions par jour et par technologie.
- **Delta Lake** — Consulter l’historique d’une table, lire une version antérieure, appliquer des contraintes `CHECK` et intégrer un nouveau lot avec `MERGE INTO`.
- **Évolution du schéma** — Ajouter `humidity_pct` lors d’une écriture avec `mergeSchema`, puis observer sa valeur sur les anciennes lignes.

## Vérification finale

Exécutez cette requête dans une cellule SQL pour vérifier que la table Silver contient les deux technologies et comparer le nombre de mesures et de sites chargés.

```sql
SELECT
    technology,
    COUNT(*) AS nb_mesures,
    COUNT(DISTINCT site_id) AS nb_sites
FROM energy_catalog.silver.production
GROUP BY technology
ORDER BY technology;
```

**Résultat attendu** : une ligne pour `solar` et une ligne pour `wind`. Les compteurs dépendent des fichiers et des lots incrémentaux que vous avez chargés.
