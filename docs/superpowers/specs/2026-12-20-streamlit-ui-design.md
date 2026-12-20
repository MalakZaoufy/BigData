# Interface Streamlit CryptoSentinel — design

## Intention
Une application Streamlit qui met en avant **toutes** les fonctionnalités de CryptoSentinel (ingestion, Médaillon, Lambda, ML, OLAP, surveillance, gouvernance, démo) de façon lisible et spectaculaire, pour la soutenance et pour l'exploration. Elle doit être la plus convaincante possible face à Superset/Grafana (génériques) : alerte en direct, explication, preuves.

## Objectifs
- 8 pages couvrant chaque fonction réelle du projet (voir « Pages »).
- Données **réelles** : chaque valeur vient de Postgres, MLflow, Marquez, MinIO ou Kafka ; aucun chiffre écrit en dur.
- Fonctionner en direct quand la stack tourne, **sans planter** quand une source manque.
- Thème sombre soigné, graphiques Plotly, rafraîchissement automatique des pages vivantes.

## Non-objectifs
- Pas de modification de M1 (`docker-compose.yml`, `docker/`, `src/lakehouse`…), ni de M3 (`dags/`, `dashboards/`, `monitoring/`).
- Pas de conseil d'investissement ni de trading réel.
- Pas d'authentification utilisateur (usage local).

## Anti-objectifs (échec même si ça marche)
- Faire passer un instantané pour du direct.
- Masquer les limites : précision réelle du détecteur de pump ≈ 0,13, 84,1 % d'épisodes simulés, latence 31–63 s, dérive PSI. Elles sont affichées.
- Tout secret (mots de passe `.env`) dans le code, un snapshot ou un log.

## Approche retenue : C « direct avec repli »
Choisie par l'utilisateur après comparaison avec A (100 % direct : pages vides si une source manque) et B (100 % instantané : pas de démo vivante).
- Une **couche d'accès aux données** (`app/data/`) : chaque source a une fonction `fetch_*()` qui tente la source réelle (timeout court) ; en échec, elle retourne l'instantané le plus récent avec un indicateur `source = live | snapshot` et sa date.
- Un **bandeau** par page : « EN DIRECT » (vert) ou « DONNÉES DU <date> » (ambre). Jamais ambigu.
- Un script `app/tools/capture_snapshot.py` enregistre les sources réelles en `app/snapshots/*.parquet|json` (sans secret, sans PII).

## Pages
1. **Vue d'ensemble** : schéma Lambda + Médaillon, état des services, volumes par couche (Delta sur MinIO), lag Kafka.
2. **Marché en direct** : 7 actifs, score pump (jauge), volatilité prédite, bougies 1 min, niveau Vert/Orange/Rouge (`serving.latest_windows`).
3. **Alertes** : flux et historique 24 h, détail (règle vs modèle, features) (`serving.realtime_alerts`).
4. **Analyse OLAP** : cube, rollup, classement, filtres catégorie/session (`analytics.*`).
5. **Modèles ML** : runs et métriques MLflow, Registry (Production), comparaison RF/GBT, avertissements honnêtes.
6. **Surveillance** : 26 contrôles OK/WARN/CRIT, dérive PSI, fraîcheur (`serving.monitoring_latest`, `monitoring_metrics`).
7. **Gouvernance** : qualité Great Expectations (`serving.gx_quality_metrics`), lignage Marquez, journaux RGPD/rétention.
8. **Démo** : bouton « Simuler un pump » (lance `scripts/demo_pump_dump.py` via `docker exec`, après confirmation), chronologie injection → alerte, preuve de réconciliation batch/speed.

## Contraintes
- Python/Streamlit installés dans un **venv local** (`app/requirements.txt`, versions épinglées) ; l'app tourne sur la machine hôte, pas dans `docker-compose` (fichier M1 intouchable).
- Accès par variables d'environnement lues dans `.env` local (jamais commité) : Postgres 5432, MLflow (`MLFLOW_HOST_PORT`, défaut 5000 ; 5001 observé), Marquez (port à confirmer : 5001/5002 en conflit possible avec MLflow), MinIO 9000, Kafka 29092.
- Docker Desktop est éteint et le `.env`/les volumes d'origine sont peut-être perdus : la stack doit être relancée, les données éventuellement régénérées. Sans cela, seul le repli (snapshots) fonctionne — d'où l'approche C.
- Le bouton de démo exécute des commandes Docker : désactivé par défaut, activé par `ENABLE_DEMO_ACTIONS=1`, avec confirmation.

## Parties du « comment » décidées par l'utilisateur
- Approche C (direct + repli), 8 pages couvrant toutes les fonctionnalités.

## Mes choix (à corriger)
- Streamlit multipage (`st.navigation`), Plotly, pandas, psycopg2, `requests` (MLflow/Marquez), `deltalake` (lecture seule des tables Delta), `kafka-python`.
- Code dans `app/` ; tests `pytest` sur la couche données avec des sources factices ; lint ruff (même config que M2).
- Snapshots en Parquet/JSON, rafraîchis par `capture_snapshot.py`.
- Branche `zakaria-khamlich`, commits par page, PR vers `main`.

## Laissé au constructeur
Mise en page exacte, palette, animations, noms de colonnes affichés, ordre des widgets.
