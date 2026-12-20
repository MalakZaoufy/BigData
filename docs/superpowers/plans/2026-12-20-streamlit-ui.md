# Interface Streamlit CryptoSentinel — Plan d'implémentation

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Une application Streamlit de 8 pages qui présente toutes les fonctionnalités de CryptoSentinel, en direct quand la stack tourne et en repli (instantanés) sinon, sans jamais confondre les deux.

**Architecture:** Une couche `app/data/` où chaque `fetch_*()` renvoie un `Result(data, source, as_of, error)` (live → snapshot → empty, jamais d'exception vers l'UI). Des modules `app/ui/` (thème, bandeau, composants, graphiques) et 8 pages `app/pages/`. L'app tourne sur l'hôte dans un venv ; elle lit Postgres (lecture seule), MLflow, Marquez, Delta/MinIO, Kafka.

**Tech Stack:** Python 3.11 (venv), Streamlit, Plotly, pandas, pyarrow, psycopg2-binary, requests, deltalake, kafka-python, pytest, ruff.

**Spec:** `docs/superpowers/specs/2026-12-20-streamlit-ui-design.md` (+ mission détaillée de l'utilisateur, 2026-12-20).

## Global Constraints

- Chemin projet avec espace final : `"/Users/zakiii/Big Data /BigData"` — toujours entre guillemets.
- Branche `zakaria-khamlich` ; jamais de commit sur `main`, jamais `--force`, pas de `git push` sans accord explicite.
- Tout le code dans `app/` (+ `tests/app/`). Ne pas modifier M1 (`docker-compose.yml`, `docker/`, `src/lakehouse`, `src/ingestion`, `src/quality`, `src/governance`, `services/`, `great_expectations/`) ni M3 (`dags/`, `dashboards/`, `monitoring/`). Besoin de les toucher → s'arrêter et demander.
- Aucun chiffre inventé : toute valeur vient d'une requête réelle ou d'un snapshot daté ; les chiffres de `docs/m2_metrics_source.md` sont cités avec leur source ; doute → « à confirmer ».
- Aucun secret (code, snapshots, logs, commits) ; identifiants via variables d'environnement (`.env` ignoré par Git).
- Aucune PII : `compliance_db` interdit ; colonnes `full_name`, `email`, `ip_address`, `wallet_*` jamais lues ni capturées.
- Ne jamais lire `speed_trades_buffer` ni `_checkpoints/` ; Kafka sans consommation destructrice (offsets seulement, pas de commit de groupe).
- SQL paramétré, lecture seule (`SET default_transaction_read_only = on`), `statement_timeout`; pas de concaténation.
- Pas de `unsafe_allow_html` sur des données externes ; échapper (`html.escape`) tout texte de source.
- Bandeau sur chaque page : vert « EN DIRECT · mis à jour à HH:MM:SS » ou ambre « DONNÉES DU <date/heure UTC> (source hors ligne) » ; un snapshot n'est jamais présenté comme du direct.
- Cache : `st.cache_data(ttl=5–10)` marché/alertes, `ttl=60` analytique ; rafraîchissement `st.fragment(run_every=…)`.
- Timeout des sources : 2 à 3 s.
- Thème sombre, un seul accent cyan ; rouge/orange/vert réservés au risque, toujours doublés d'un texte/icône.
- Démo : désactivée sauf `ENABLE_DEMO_ACTIONS=1`, confirmation en deux étapes, liste blanche, symbole choisi dans une liste fixe, timeout.
- Lint : `ruff` avec `app/ruff.toml` (copie adaptée de `scripts/ruff.toml`, py311), zéro erreur.
- Commit après chaque tâche, message court, terminé par `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`.

## Review Focus

- Source live qui répond lentement (> timeout) → repli snapshot, jamais de blocage de la page.
- Snapshot absent ET source absente → page affiche l'état `empty` avec message, sans exception.
- Table `serving.latest_windows` vide (arrêt du job speed) → message explicite, pas de graphique cassé.
- Colonnes à `NULL`/`NaN` (ex. `pump_score` manquant, PSI `NO_DATA`) → affichées « n/a », pas de crash ni de 0 trompeur.
- Texte de source contenant `<script>` / HTML (ex. `reason`, `detail`, noms de runs MLflow) → échappé.
- Une valeur du `.env` (mot de passe) présente dans un snapshot → la capture est refusée.
- Démo : double clic, `ENABLE_DEMO_ACTIONS` absent, symbole hors liste → aucune commande lancée.

---

## Prérequis bloquants (à lever avant la Tâche 12)

- **Disque : 287 Mo libres (98 %)** ; Docker exige ≥ 8 Go (`docs/m2_status.md` §3). Libérer de l'espace (action de l'utilisateur ; `docker builder prune -f` seulement avec son accord).
- **`.env` absent** : copier `.env.example` → `.env` et demander à l'utilisateur de le remplir (le mot de passe Postgres du volume existant peut différer de l'exemple). Ne rien deviner.
- Les volumes `bigdata_postgres_data`, `bigdata_minio_data`, `bigdata_kafka_data` existent : les données sont peut-être intactes (à vérifier par requête). Le volume MLflow n'a pas de nom propre : MLflow utilise `mlflow_db` dans Postgres.
- **Conflit de ports** : Marquez API 5001 vs MLflow `MLFLOW_HOST_PORT` (5001 observé ; `m3_runbook` recommande 5050). Les ports sont lus de l'environnement ; on ne les devine pas.
- Python hôte : 3.15 par défaut ; utiliser `/opt/homebrew/bin/python3.11` pour le venv (`app/.venv`, ignoré par Git via `.venv/`).

## Structure des fichiers

```
app/main.py  requirements.txt  ruff.toml  README.md  .streamlit/config.toml
app/data/{result,sources,snapshot,postgres,mlflow_client,marquez_client,delta_reader,kafka_probe,honesty}.py
app/ui/{theme,banner,components,charts}.py
app/pages/{1_vue_ensemble,2_marche_direct,3_alertes,4_analyse_olap,5_modeles_ml,6_surveillance,7_gouvernance,8_demo}.py
app/tools/capture_snapshot.py   app/tools/check_honesty.py   app/snapshots/
tests/app/{conftest,test_result,test_snapshot,test_postgres,test_clients,test_banner,test_capture,test_demo,test_pages_smoke}.py
```
`honesty.py` : constantes des limites (précision réelle, % synthétiques, latence, PSI) chacune avec sa source `docs/m2_metrics_source.md` §n ; l'UI les affiche avec ce libellé de source.

---

### Task 1: Squelette, thème, venv, config lint

**Files:** Create `app/requirements.txt`, `app/ruff.toml`, `app/.streamlit/config.toml`, `app/main.py`, `app/ui/theme.py`, `app/__init__.py`, `app/data/__init__.py`, `app/ui/__init__.py`, `tests/app/__init__.py`, `tests/app/conftest.py`.

**Interfaces:**
- Produces: `ui.theme.COLORS: dict[str,str]` (clés `bg, panel, accent, text, muted, ok, warn, crit, vert, orange, rouge`), `ui.theme.RISK_STYLE: dict[str, tuple[str,str]]` (niveau → (couleur, icône+texte)), `ui.theme.apply_theme() -> None` (CSS statique uniquement, pulsation de l'alerte Rouge).

- [ ] **Step 1:** Créer le venv `app/.venv` avec python3.11 ; écrire `requirements.txt` avec versions épinglées (`pip index versions`/`pip install` puis `pip freeze` des seuls paquets directs).
- [ ] **Step 2:** Écrire un test `tests/app/test_theme.py::test_risk_style_covers_levels` : `set(RISK_STYLE) == {"Vert","Orange","Rouge"}` et chaque texte non vide (pas de risque codé par couleur seule).
- [ ] **Step 3:** Lancer : `app/.venv/bin/pytest tests/app/test_theme.py -v` → FAIL (module absent).
- [ ] **Step 4:** Implémenter `theme.py` ; `config.toml` sombre (fond quasi noir, `primaryColor` cyan) ; `main.py` avec `st.navigation` des 8 pages (icônes) — pages encore vides acceptées.
- [ ] **Step 5:** `pytest` PASS ; `ruff check app tests/app --config app/ruff.toml` propre.
- [ ] **Step 6:** Commit `feat(app): squelette Streamlit et thème`.

### Task 2: `Result`, `sources`, `snapshot`

**Files:** Create `app/data/result.py`, `app/data/sources.py`, `app/data/snapshot.py`; Test `tests/app/test_result.py`, `tests/app/test_snapshot.py`.

**Interfaces:**
- `result.Result` (dataclass) : `data: pandas.DataFrame | dict | None`, `source: Literal["live","snapshot","empty"]`, `as_of: datetime | None` (UTC), `error: str | None`.
- `result.with_fallback(name: str, live: Callable[[], DataFrame|dict], timeout_s: float = 3.0) -> Result` : exécute `live` (thread + timeout), succès → `live` ; exception/timeout → `snapshot.load(name)` ; rien → `empty` avec message. N'élève jamais.
- `sources.Settings` (dataclass, lue de l'env) : `pg_host, pg_port, pg_db, pg_user, pg_password, mlflow_url, marquez_url, minio_endpoint, minio_key, minio_secret, kafka_bootstrap, enable_demo_actions`. `sources.get_settings() -> Settings`. Défauts hôte : `localhost`, 5432, `analytics_db`, MinIO `http://localhost:9000`, Kafka `localhost:29092`, MLflow `http://localhost:${MLFLOW_HOST_PORT:-5000}`, Marquez `http://localhost:5001`. `Settings.__repr__` masque les secrets.
- `snapshot.save(name: str, data: DataFrame|dict, as_of: datetime) -> Path` (Parquet pour DataFrame, JSON pour dict ; dossier `app/snapshots/`, surchargeable par `SNAPSHOT_DIR`) ; `snapshot.load(name) -> tuple[data, as_of] | None`.

- [ ] **Step 1:** Tests : `test_live_ok` (source="live", as_of≈maintenant), `test_live_fails_uses_snapshot` (source="snapshot", as_of = date du snapshot, `data` identique), `test_live_timeout_uses_snapshot` (live dort 5 s, timeout 0,2 s), `test_nothing_returns_empty` (source="empty", `error` non vide, aucune exception), `test_snapshot_roundtrip` (DataFrame et dict), `test_settings_repr_hides_secrets` (mot de passe absent de `repr`).
- [ ] **Step 2:** Lancer → FAIL.
- [ ] **Step 3:** Implémenter ; timeout par `concurrent.futures.ThreadPoolExecutor`.
- [ ] **Step 4:** Tests PASS, lint propre.
- [ ] **Step 5:** Commit `feat(app): couche Result avec repli snapshot`.

### Task 3: Bandeau et composants communs

**Files:** Create `app/ui/banner.py`, `app/ui/components.py`, `app/ui/charts.py`; Test `tests/app/test_banner.py`.

**Interfaces:**
- Consumes: `Result` (Task 2), `COLORS` (Task 1).
- `banner.banner_html(result: Result, now: datetime | None = None) -> str` : live → texte `EN DIRECT · mis à jour à HH:MM:SS` (classe verte) ; snapshot → `DONNÉES DU YYYY-MM-DD HH:MM UTC (source hors ligne)` (ambre) ; empty → `AUCUNE DONNÉE` + erreur échappée (gris). `banner.render(result)` l'affiche (`st.markdown`, HTML généré uniquement à partir de valeurs internes ; erreur échappée).
- `components.risk_badge(level: str) -> str`, `components.limit_note(key: str)` (affiche une limite de `honesty` avec sa source), `components.na(value) -> str` (NaN/None → « n/a »).
- `charts.py` : `candles(df) -> Figure`, `gauge(value, title) -> Figure`, `bar_status(df) -> Figure`, mêmes couleurs que `COLORS`, info-bulles.

- [ ] **Step 1:** Tests : un snapshot n'affiche jamais « EN DIRECT » ; live l'affiche avec l'heure ; `reason` contenant `<script>` est échappé dans le bandeau `empty` ; `na(float("nan")) == "n/a"`.
- [ ] **Step 2:** FAIL → **Step 3:** implémenter → **Step 4:** PASS + lint.
- [ ] **Step 5:** Commit `feat(app): bandeau live/snapshot et composants`.

### Task 4: Accès Postgres (lecture seule)

**Files:** Create `app/data/postgres.py`; Test `tests/app/test_postgres.py`.

**Interfaces:**
- Consumes: `with_fallback`, `Settings`.
- `postgres.query(sql: str, params: tuple = ()) -> DataFrame` : connexion psycopg2 `connect_timeout=2`, `options='-c statement_timeout=5000 -c default_transaction_read_only=on'`, requêtes paramétrées uniquement.
- `fetch_latest_windows() -> Result` ; `fetch_candles(symbol: str, minutes: int) -> Result` (symbole validé contre `SYMBOLS`) ; `fetch_alerts(hours: int, symbols: list[str], levels: list[str]) -> Result` ; `fetch_alert_delay() -> Result` (p50/p95 des alertes `created_at - window_start <= 300 s`, réplique la logique de `docs/m2_surveillance.md`) ; `fetch_olap_cube() / fetch_olap_rollup() / fetch_olap_rank() -> Result` (SQL Postgres équivalents à `sql/analytics_cube_queries.sql` sur `analytics.*`, filtre `scored_out_of_sample`) ; `fetch_monitoring_latest() / fetch_monitoring_history(check: str, days: int) -> Result` ; `fetch_gx_quality() -> Result` (`serving.gx_quality_latest`) ; `fetch_audit_counts()` (agrégats seulement, pas de PII). `SYMBOLS = ("BTCUSDT","ETHUSDT","SOLUSDT","XRPUSDT","DOGEUSDT","PEPEUSDT","SHIBUSDT")`.
- Les noms de colonnes de `analytics.*` et `serving.gx_*` sont d'abord vérifiés par `information_schema` à l'exécution réelle (Task 12) ; en test : fausse connexion.

- [ ] **Step 1:** Tests avec `query` monkeypatché : `test_fetch_latest_windows_live`, `test_fetch_alerts_passes_params_not_concatenated` (le SQL capturé ne contient pas le symbole, `params` oui), `test_candles_rejects_unknown_symbol` (renvoie `empty`/erreur, pas d'exécution), `test_query_sets_read_only` (options de connexion contiennent `default_transaction_read_only=on`), `test_pg_down_falls_back`.
- [ ] **Step 2–4:** FAIL → implémenter → PASS + lint.
- [ ] **Step 5:** Commit `feat(app): requêtes Postgres en lecture seule`.

### Task 5: Clients MLflow, Marquez, Delta, Kafka

**Files:** Create `app/data/mlflow_client.py`, `marquez_client.py`, `delta_reader.py`, `kafka_probe.py`; Test `tests/app/test_clients.py`.

**Interfaces:**
- `mlflow_client.fetch_experiments() -> Result` (`/api/2.0/mlflow/experiments/search`), `fetch_runs(experiment_id) -> Result` (`/runs/search` : métriques, params, `run_id`, `status`), `fetch_registry() -> Result` (`/registered-models/search` : versions et stage), `fetch_feature_importance(run_id) -> Result` (artefact/métriques si présents, sinon `empty`). Les noms ne sont pas devinés : découverts par l'API.
- `marquez_client.fetch_namespaces() / fetch_jobs(ns) / fetch_datasets(ns) / fetch_lineage(node_id, depth) -> Result` ; tags RGPD extraits des datasets.
- `delta_reader.fetch_table_stats(path: str) -> Result` : `deltalake.DeltaTable(storage_options=…)` → `{rows, version, last_commit}` en lecture seule (rows via métadonnées `get_add_actions` si possible). Chemins autorisés par liste blanche (refuse `speed_trades_buffer` et `_checkpoints`). `fetch_watermark() -> Result` (table `_batch_watermark`, retard en heures calculé).
- `kafka_probe.fetch_offsets() -> Result` : `KafkaConsumer(bootstrap, enable_auto_commit=False, group_id=None)` ; `end_offsets` et `beginning_offsets` des 2 topics ; aucune consommation de messages. Lag = différence avec le dernier offset de `binance.trades.raw` Bronze si disponible, sinon offsets seuls.
- `probe_services() -> Result` (sondes TCP/HTTP : Postgres, MinIO, Kafka, MLflow, Marquez, Spark UI 8081 ; renvoie up/down par service).

- [ ] **Step 1:** Tests avec `requests`/`deltalake`/`kafka` factices : parse des runs MLflow ; `test_delta_rejects_forbidden_paths` ; `test_kafka_never_commits` (config `enable_auto_commit=False`, aucune lecture `poll`) ; `test_marquez_tags_extracted` ; chaque client en panne → `empty` ou snapshot.
- [ ] **Step 2–4:** FAIL → implémenter → PASS + lint.
- [ ] **Step 5:** Commit `feat(app): clients MLflow, Marquez, Delta, Kafka`.

### Task 6: Honnêteté (constantes sourcées)

**Files:** Create `app/data/honesty.py`; Test `tests/app/test_honesty.py`.

**Interfaces:** `honesty.LIMITS: dict[str, Limit]` ; `Limit(label: str, text: str, source: str)`. Clés : `pump_precision_real`, `synthetic_share`, `latency`, `psi_drift`, `batch_lag`, `oos_scoring`. Textes copiés de `docs/m2_metrics_source.md` (précision 0,131 / rappel 0,889, 9 positifs réels, 53 faux positifs ; 84,1 % synthétiques ; 31–63 s vs cible 30 s ; PSI max 2,70, cause non établie). `batch_lag` est calculé en direct (watermark), la valeur de 80,5 h n'est citée que comme relevé du 2026-12-06.

- [ ] **Step 1:** Test `test_every_limit_has_source_in_docs` : chaque `Limit.source` pointe un fichier/§ existant et la valeur numérique citée apparaît littéralement dans `docs/m2_metrics_source.md`.
- [ ] **Step 2–4:** FAIL → implémenter → PASS + lint.
- [ ] **Step 5:** Commit `feat(app): limites honnêtes sourcées`.

### Task 7: Page 2 — Marché en direct

**Files:** Create `app/pages/2_marche_direct.py`; Test `tests/app/test_pages_smoke.py` (voir Task 14, paramétré par page via `streamlit.testing.v1.AppTest`).

**Interfaces:** Consumes `fetch_latest_windows`, `fetch_candles`, `banner.render`, `charts.gauge/candles`.

- [ ] **Step 1:** Test smoke : avec sources factices live puis vide, la page se rend sans exception ; avec `latest_windows` vide → message explicite.
- [ ] **Step 2–4:** 7 cartes (prix, jauge `pump_score`, badge de risque, `predicted_vol_5m`), bougies 1 min + volume (choix du symbole dans `SYMBOLS`), comparaison des actifs ; `st.fragment(run_every=10)`. Niveau de risque affiché : celui de la dernière alerte du symbole si présent, sinon dérivé du score selon la règle de la page Alertes (`pump_score ≥ 0,7` Rouge, `≥ 0,5` Orange).
- [ ] **Step 5:** Commit `feat(app): page Marché en direct`.

### Task 8: Page 3 — Alertes

**Files:** Create `app/pages/3_alertes.py`.

- [ ] **Step 1:** Test smoke + `test_live_delay_excludes_replayed` (fetch_alert_delay ignore les alertes > 300 s).
- [ ] **Step 2–4:** Flux filtré (symbole, niveau), détail d'une alerte (règle `z>3 & buy>0,7` vs modèle `pump_score ≥ 0,5`; Rouge si score ≥ 0,7 ou règle + `return_5m > 0,03` — texte de la règle d'après `reason`), chronologie, délai de détection live (p50/p95, nombre d'alertes live vs rejouées), `limit_note("latency")`, `st.fragment(run_every=10)`.
- [ ] **Step 5:** Commit `feat(app): page Alertes`.

### Task 9: Page 1 — Vue d'ensemble et page 6 — Surveillance

**Files:** Create `app/pages/1_vue_ensemble.py`, `app/pages/6_surveillance.py`.

- [ ] **Step 1:** Tests smoke ; `test_status_colors_have_text` (OK/WARN/CRIT/NO_DATA toujours accompagnés d'un libellé).
- [ ] **Step 2–4:** Vue d'ensemble : schéma Lambda + Médaillon Plotly (Kafka → Bronze → Silver → Gold → Postgres → UI, un nœud par couche coloré par sonde), état des services (`probe_services`), volumes par couche (`fetch_table_stats`), watermark et retard batch, offsets Kafka. Surveillance : grille des ~26 contrôles par statut, histogramme du délai (historique), PSI par feature avec lignes 0,1/0,25, fraîcheur, retard batch, âge du modèle ; `limit_note("psi_drift")`.
- [ ] **Step 5:** Commit `feat(app): pages Vue d'ensemble et Surveillance`.

### Task 10: Pages 4, 5, 7 — OLAP, Modèles ML, Gouvernance

**Files:** Create `app/pages/4_analyse_olap.py`, `5_modeles_ml.py`, `7_gouvernance.py`.

- [ ] **Step 1:** Tests smoke ; `test_olap_title_mentions_out_of_sample` ; `test_ml_numbers_match_source` (valeurs affichées == valeurs du `Result` MLflow factice, aucune constante dans la page) ; `test_rbac_matrix_parsed_from_doc` (matrice lue de `docs/governance_rgpd_rbac.md`).
- [ ] **Step 2–4:** OLAP : cube catégorie × session × risque, rollup, RANK, filtres, batch vs speed (`layer_source`), répartition des alertes, titre honnête sur `scored_out_of_sample`. ML : runs, PR-AUC en primaire, RF/GBT, importance des features, version Production, courbes P/R si disponibles ; explication du split chronologique et de l'embargo de 15 min (texte, sourcé `docs/m2_ml_lambda_readme.md` — vérifier que l'embargo y figure, sinon « à confirmer »), `limit_note("pump_precision_real")` et `("synthetic_share")`. Gouvernance : GX par suite, lignage Marquez (graphe Plotly), tags RGPD, journaux d'audit/rétention en agrégats, matrice RBAC.
- [ ] **Step 5:** Commit un par page : `feat(app): page Analyse OLAP`, `… Modèles ML`, `… Gouvernance`.

### Task 11: Page 8 — Démo (actions Docker sécurisées)

**Files:** Create `app/data/demo_actions.py`, `app/pages/8_demo.py`; Test `tests/app/test_demo.py`.

**Interfaces:** `demo_actions.run_demo(symbol: str, confirm_token: str, settings: Settings) -> DemoOutcome` (`started: bool`, `message: str`). Liste blanche : seulement `docker exec cs-binance-ingestor python /tmp/demo_pump_dump.py --symbol <S> --duration 100` (via `subprocess.run([...], shell=False, timeout=130)`) ; `<S>` ∈ liste fixe (PEPEUSDT par défaut) ; copie préalable de `scripts/*.py` par `docker cp` en liste blanche. `DEMO_DURATION = 100` constante.

- [ ] **Step 1:** Tests : `test_disabled_by_default` (sans `ENABLE_DEMO_ACTIONS=1` : aucun `subprocess`), `test_rejects_symbol_outside_list`, `test_requires_two_step_confirmation` (token faux/absent → rien lancé), `test_command_is_exact_allowlist` (argv exact, `shell=False`, timeout fixé), `test_double_click_runs_once`.
- [ ] **Step 2–4:** FAIL → implémenter → PASS. Page : bouton à 2 étapes, chronologie injection → alerte (heure d'injection vs première alerte Rouge du symbole), preuve de réconciliation (écart max lu dans `docs/verification_logs/verify_lambda_reconciliation.txt`, sinon « à confirmer » ; sourcé, 10 fenêtres communes affiché comme échantillon réduit), `limit_note("latency")`.
- [ ] **Step 5:** Commit `feat(app): page Démo avec actions sécurisées`.

### Task 12: Capture des snapshots (stack ON)

**Prérequis:** disque libéré, `.env` rempli par l'utilisateur, stack démarrée (`docker compose up -d minio minio-init postgres kafka spark-master spark-worker binance-ingestor mlflow` ; Marquez seulement si l'utilisateur l'accepte : profil governance, RAM) + `bash scripts/init_analytics_db.sh`. Si les tables sont vides : **demander** avant tout rejeu (Bronze→Silver→Gold) ; ne rien fabriquer.

**Files:** Create `app/tools/capture_snapshot.py`, `app/snapshots/*`; Test `tests/app/test_capture.py`.

**Interfaces:** `capture_snapshot.assert_clean(df_or_dict, forbidden_values: list[str]) -> None` (lève `SnapshotRefused` si colonne PII — `full_name`, `email`, `ip_address`, `wallet_*` — ou motif de secret (`password`, `secret`, `AKIA…`, clés longues) ou valeur du `.env` présente) ; `capture_all(out_dir) -> dict[str,int]` échantillonne (≤ 5 000 lignes par table, dernières fenêtres) et appelle `snapshot.save` avec `as_of` UTC.

- [ ] **Step 1:** Tests : `test_refuses_pii_column`, `test_refuses_env_value` (valeur du `.env` dans une cellule), `test_refuses_secret_pattern`, `test_clean_frame_saved_with_as_of`.
- [ ] **Step 2–4:** FAIL → implémenter → PASS.
- [ ] **Step 5:** Lancer la capture réelle ; `git diff --stat` + scan `grep` des valeurs du `.env` dans `app/snapshots/` ; taille totale rapportée.
- [ ] **Step 6:** Commit `feat(app): outil de capture et instantanés`.

### Task 13: Test d'honnêteté (MLflow ↔ page Modèles)

**Files:** Create `app/tools/check_honesty.py`.

- [ ] **Step 1:** Le script lit les métriques affichées par la page Modèles (via `fetch_runs`) et les compare aux valeurs MLflow brutes (API) ; sort `rc=1` à la première divergence. Il vérifie aussi que chaque valeur numérique de `honesty.LIMITS` figure dans `docs/m2_metrics_source.md`.
- [ ] **Step 2:** Exécuter stack ON ; consigner la sortie dans `docs/verification_logs/app_honesty.txt`.
- [ ] **Step 3:** Commit `test(app): vérification d'honnêteté MLflow`.

### Task 14: Vérification complète stack ON / stack OFF

**Files:** Create `tests/app/test_pages_smoke.py` (finalisé), `docs/verification_logs/app_*.txt`, `docs/screenshots/app/*.png`.

- [ ] **Step 1:** `AppTest` : les 8 pages sans exception avec sources factices (live, KO→snapshot, rien→empty).
- [ ] **Step 2:** `streamlit run app/main.py` (stack ON) : ouvrir chaque page via le navigateur (claude-in-chrome), vérifier absence d'exception, bandeau vert ; captures dans `docs/screenshots/app/on_*.png` ; logs `app_stack_on.txt`.
- [ ] **Step 3:** Arrêter les conteneurs que **j'ai** démarrés ; relancer l'app : 8 pages, bandeau ambre, aucun « EN DIRECT » ; captures `off_*.png`, log `app_stack_off.txt`.
- [ ] **Step 4:** `pytest tests/app -q` vert ; `ruff check` propre ; logs `app_pytest.txt`, `app_lint.txt`.
- [ ] **Step 5:** Commit `test(app): vérification stack ON/OFF et captures`.

### Task 15: README et clôture

**Files:** Create `app/README.md`.

- [ ] **Step 1:** README : venv (`python3.11 -m venv app/.venv`, `pip install -r app/requirements.txt`), variables d'environnement (noms seulement), lancement en une commande (`app/.venv/bin/streamlit run app/main.py`), capture de snapshots, dépannage (ports 5001, Docker éteint, disque), limites.
- [ ] **Step 2:** Section de `docs/m2_runbook.md` : **demander l'accord de l'utilisateur** avant toute modification.
- [ ] **Step 3:** Commit `docs(app): README`. Résumé final ; pas de `git push` sans accord.

---

## Auto-revue

- **Couverture spec** : 8 pages (T7–T11), couche données (T2, T4, T5), bandeau (T3), snapshots (T12), honnêteté (T6, T13), sécurité démo (T11), tests/lint/captures (T14), README (T15).
- **Types** : `Result`, `with_fallback`, `Settings`, `SYMBOLS`, `LIMITS` définis aux tâches 2–6 et réutilisés tels quels.
- **Ordre demandé** : l'utilisateur veut Marché → Alertes → Vue d'ensemble → Surveillance → Modèles → OLAP → Gouvernance → Démo ; les tâches 7–11 suivent cet ordre (Vue d'ensemble et Surveillance regroupées, Modèles/OLAP/Gouvernance regroupées avec un commit par page).
- **Écart assumé** : les noms de colonnes `analytics.*`, `serving.gx_*`, d'expériences MLflow et de namespaces Marquez sont vérifiés par introspection à la Tâche 12 ; avant cela, les tests utilisent des sources factices.
