# Projet BigData : Pipeline d'analyse de la stratégie éditoriale de Netflix

## Equipe
- **BOURY Valentine**
- **URUTHIRAKUMARAN Ragulan**

## Prérequis
- Service Onyxia `vscode-pyspark` (ressources ajustées à : 3000m de CPU et 3000Mi de RAM) avec le profil AWS S3 default
  et les permissions Kubernetes (`jobs`, `secrets`, `configmaps`)
- Outils préinstallés sur Onyxia : `uv`, `duckdb`, `aws CLI`, `kubectl`, `pyspark`
- Variables d'environnement : `export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"` et
  `export S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile default)`

## Jeu de données
- **Nom** : Netflix Movies and TV Shows (`netflix_titles.csv`)
- **URL** : `https://huggingface.co/datasets/hugginglearners/netflix-shows/resolve/main/netflix_titles.csv`
- **Licence** : CC0-1.0 (domaine public)
- **Date de téléchargement** : 27//11/2026
- **Taille** : 3,2 Mio (3 399 671 octets, 8 807 lignes, 12 colonnes)

## Problématique
Comment la stratégie éditoriale de Netflix a-t-elle évolué entre 2015 et 2021 en matière de répartition 
Films/séries, de durée moyenne, de diversification internationale et de délai entre l'année de sortie et 
l'ajout au catalogue ?

Pour y répondre de manière vérifiable, nous mettons en place un pipeline Médaillon complet (Bronze, Silver, Gold) 
sur Onyxia S3 avec Kubernetes, dbt et DuckDB, comparé avec pySpark et vérifié de façon indépendante en python.

## Chemins S3
- **Bucket** : `s3://user-v-boury-ece`
- **Données brutes (Bronze)** : `s3://user-v-boury-ece/project/bronze/netflix_titles.csv`
- **Données nettoyées (Silver — dbt/DuckDB)** : `s3://user-v-boury-ece/project/silver/dbt/netflix_titles.parquet`
- **Données nettoyées (Silver — benchmark PySpark)** : `s3://user-v-boury-ece/project/silver/spark/netflix_titles.parquet/`
- **Données analytiques (Gold — Schéma en étoile & Agrégats)** :
  - `s3://user-v-boury-ece/project/gold/editorial_evolution.parquet`
  - `s3://user-v-boury-ece/project/gold/fact_titles_by_type/` (partitionné Hive par `content_type`)

## Procédure de reproduction

1. **Clonage du dépôt et installation des dépendances** :
   ```bash
   git clone [https://github.com/valiiie/bigdata_project.git](https://github.com/valiiie/bigdata_project.git) && cd bigdata_project
   export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
   export S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile default)
   uv sync

2. **Ingestion Bronze sur S3 via Job Kubernetes** :
   ```bash
   kubectl create configmap s3-config --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile default)" --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME" --dry-run=client -o yaml | kubectl apply -f -
   aws configure export-credentials --profile default --format env-no-export | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > /tmp/s3.env
   kubectl create secret generic s3-credentials --from-env-file=/tmp/s3.env --dry-run=client -o yaml | kubectl apply -f - && rm -f /tmp/s3.env
   kubectl apply -f k8s/job-ingest-bronze.yaml && kubectl wait --for=condition=complete job/ingest-netflix-bronze --timeout=180s

3. **Audit qualité, transformation Silver/Gold et export Parquet**
   ```bash
   duckdb -c "SET VARIABLE bronze_path = 's3://$LAB_BUCKET_NAME/project/bronze/netflix_titles.csv';" -c ".read src/audit_bronze.sql"
   cd src/dbt_netflix && rm -f netflix.duckdb && uv run dbt build
   duckdb netflix.duckdb -c "COPY (SELECT * FROM main_silver.stg_netflix_titles) TO
   's3://$LAB_BUCKET_NAME/project/silver/dbt/netflix_titles.parquet' (FORMAT parquet); COPY (SELECT * FROM main_gold.gold_editorial_evolution) TO 's3://$LAB_BUCKET_NAME/project/gold/editorial_evolution.parquet' (FORMAT parquet); COPY (SELECT * FROM main_gold.fact_titles) TO 's3://$LAB_BUCKET_NAME/project/gold/fact_titles_by_type' (FORMAT parquet, PARTITION_BY (content_type), OVERWRITE_OR_IGNORE 1);"
   cd ../..

4. **Relance/Réexécution propre** : supprimer la base locale avant de relancer `uv run dbt build` et supprimer le Job Kubernetes terminé avant de la réappliquer.
   
