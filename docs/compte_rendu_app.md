# Compte rendu — Interface Streamlit CryptoSentinel

Branche `zakaria-khamlich` · rédigé le 2026-12-20 · état arrêté avant les preuves finales (voir §8).

## 1. Objectif

Fournir une interface unique, locale, qui présente tout le pipeline CryptoSentinel (Lambda + Médaillon) : marché en direct, alertes pump & dump, analyse OLAP, modèles ML, surveillance, gouvernance et démonstration. Principe directeur : **aucun chiffre inventé**. Chaque valeur vient d'une vraie requête ou d'un instantané daté, et l'interface dit toujours d'où elle vient.

## 2. Architecture de l'application

| Élément | Rôle |
|---|---|
| `app/main.py` | Point d'entrée, navigation entre 8 vues (`app/views/`) |
| `app/data/` | Accès aux sources : Postgres, MLflow, Marquez, Delta/MinIO, Kafka |
| `app/ui/` | Thème, bandeau d'honnêteté, composants, graphiques, cache borné |
| `app/tools/` | Capture d'instantanés, contrôle d'honnêteté MLflow, vérification des pages |
| `app/snapshots/` | Instantanés datés (repli hors ligne) |
| `tests/app/` | 129 tests (dernier run complet vert), `ruff` propre |

Chaque lecture suit la chaîne **direct → instantané → vide** et ne lève jamais d'exception vers l'interface. Le bandeau affiché sur chaque page indique l'état :

- vert « EN DIRECT » : la source a répondu. Si sa dernière donnée a plus de 15 minutes, un avertissement d'ancienneté s'ajoute ;
- ambre « DONNÉES DU … » : source éteinte, instantané daté ;
- gris « AUCUNE DONNÉE » : ni source ni instantané, avec la raison.

## 3. Les 8 pages

1. **Vue d'ensemble** : schéma Lambda + Médaillon, état des services, volumes par couche, watermark batch et son retard, fraîcheur du speed layer par symbole (définition affichée), offsets Kafka.
2. **Marché en direct** : une carte par actif (7), jauge de risque, chandeliers OHLC lus dans Delta `gold_speed_windows` (repli : courbe de clôture Postgres), comparaison.
3. **Alertes** : chronologie, tableau filtrable, détail d'une alerte, délai réel entre la fenêtre et l'alerte.
4. **Analyse OLAP** : cube, roll-up, classement, couches, alertes. Option « hors échantillon » pour ne pas surestimer le modèle.
5. **Modèles ML** : expériences MLflow, métriques de la version Production à 6 décimales, comparaison RF/GBT, précision/rappel par seuil, importance des variables.
6. **Surveillance** : contrôles de santé du pipeline (OK / WARN / CRIT / NO_DATA).
7. **Gouvernance** : qualité Great Expectations, lignage Marquez, tags RGPD, journaux d'audit et de rétention, matrice RBAC.
8. **Démo** : bouton « Simuler un pump », désactivé par défaut (`ENABLE_DEMO_ACTIONS=1`).

## 4. Sécurité et conformité

- Postgres en lecture seule, requêtes paramétrées, délai maximal ; `compliance_db` jamais lue.
- Colonnes `full_name`, `email`, `ip_address`, `wallet_*` refusées, y compris dans les instantanés.
- Aucun secret dans le code, les logs ou les instantanés : identifiants lus dans `.env` (ignoré par Git).
- Aucune lecture de `_checkpoints/` ni de `speed_trades_buffer` ; Kafka sondé sans consommation ni commit.
- Texte externe échappé ; `unsafe_allow_html` jamais appliqué à une donnée externe.
- Démo : confirmation en deux étapes (jeton à usage unique, 60 s), symbole d'une liste fixe (PEPEUSDT, DOGEUSDT, SHIBUSDT), 3 commandes `docker` en liste blanche, sans shell, avec délai maximal.
- Fichiers M1, M3 et `docs/m2_runbook.md` non modifiés.

## 5. Données réelles obtenues pendant cette session (2026-12-20)

| Étape | Résultat mesuré |
|---|---|
| Kafka | Offsets des deux topics en hausse (trades : 6 637 022 → 6 637 406 en 20 s) |
| Bronze → Silver | 654 518 trades valides, 2 rejetés ; 33 198 carnets valides ; 927 360 klines 1 min (50 s) |
| Gold batch | `gold_market_windows` mis à jour par MERGE, 0 doublon (45 s) |
| Rapprochement | Watermark de coupure 2026-12-20 20:45 (23 s) |
| Cube + Postgres | 928 602 faits, 7 actifs, 2 214 pas de temps (38 s + 20 s) |
| Great Expectations (3 suites) | trades 4/6 (66,7 %), carnet 5/5, klines 5/5 ; global 14/16 (87,5 %) |
| Surveillance | 18 contrôles : 15 OK, 1 CRIT, 2 NO_DATA |
| Marquez | 18 jobs, 35 datasets, 39 tags RGPD appliqués, 5 tags distincts |
| Rétention RGPD (simulation) | 0 ligne expirée à plus de 90 jours, rien supprimé |
| Démo pump (PEPEUSDT) | 2 alertes Rouges (scores 0,961 et 0,973) |

## 6. Limites connues, affichées dans l'interface

Sources : `docs/m2_metrics_source.md`.

- Précision du détecteur sur cas réels ≈ 0,13 (rappel 0,89 ; 9 positifs réels, 53 faux positifs).
- 84,1 % des positifs d'entraînement sont synthétiques.
- Latence d'alerte 31 à 63 s selon la doc, pour une cible de 30 s.
- Dérive PSI jusqu'à 2,70, cause non établie.

## 7. Ce qui n'est pas atteint (constat honnête)

- **Retard du speed layer** : de l'ordre de 1,6 à 3,5 minutes mesuré ce soir, pour un objectif de moins de 2 minutes. Les bandeaux de ces pages ne seront donc pas tous verts sans avertissement. Cause probable : deux flux Spark sur 2 cœurs et `cs-spark-master` à 1,5 Go sur 1,5 Go (hypothèse, non prouvée).
- **Latence de la démo** : 77 s entre le clic de confirmation et la création de l'alerte (100 s jusqu'à sa visibilité en base), contre 31 à 63 s dans `docs/m2_verification.md`. La cible de 30 s n'est pas atteinte. Un seul essai.
- **Surveillance** : CRIT sur `max_null_rate` (`return_15m` à 1), parce que le speed n'avait que 69 fenêtres, donc pas 15 minutes d'historique. Un nouveau relevé est prévu avec plus d'historique ; la dérive PSI est en NO_DATA (moins de 200 fenêtres).
- **Journal d'audit du droit à l'oubli** (`gdpr_audit_log`) : absent. Il n'est créé que par `gdpr_right_to_be_forgotten.py`, qui effectue un DELETE et un VACUUM(0) irréversibles sans mode simulation. Non exécuté ; l'onglet Audit l'explique.
- **Qualité GX** : les 4 lignes `dev_preview` du 2026-12-13 sont conservées (suppression soumise à accord). La page affiche les lignes les plus récentes par suite, donc les vrais runs.
- **Retard Kafka** : non affiché, car les offsets Bronze ne sont comparables à ceux du topic qu'au travers des checkpoints, que l'application ne lit pas.

## 8. Preuves finales du 2026-12-20 (réalisées)

- 129 tests passent, `ruff` propre ; 8 pages dans Chrome pile allumée : 0 exception, 0 erreur JS ; pile éteinte : 0 exception, bandeaux ambre datés 2026-12-20 21:56 UTC.
- Contrôle d'honnêteté MLflow : 601 valeurs + 10 chiffres de la doc, 0 écart. 49 instantanés recapturés.
- Second relevé de surveillance (317 fenêtres) : 26 contrôles, 18 OK, 1 WARN, 7 CRIT (PSI maximal 0,954, délai d'alerte p95 198 s).
- Journaux : `docs/verification_logs/app_live_*.txt`. Rapport LaTeX : `docs/rapport_latex/`.
- Ancienne liste « à confirmer » ci-dessous, conservée pour mémoire :

À confirmer, non encore prouvé :

- ouverture des 8 pages en direct dans Chrome (0 exception, bandeaux, captures `live_*.png`) ;
- recapture des instantanés avec des données fraîches, puis revérification stack éteinte ;
- contrôle d'honnêteté MLflow (0 écart) relancé ;
- scan secrets/PII sur tout ce qui est suivi ;
- mise à jour de `app/README.md` (ce qui est en direct, séquence de relance, durées) ;
- arrêt des conteneurs démarrés ce soir, dont `cs-binance-ingestor`, et relevé de l'espace disque.

Aucun push n'a été fait.
