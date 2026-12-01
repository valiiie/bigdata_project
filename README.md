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

