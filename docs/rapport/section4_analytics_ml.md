# 4. Analytique OLAP et apprentissage automatique

Tous les chiffres sont sourcés dans `docs/m2_metrics_source.md` (run MLflow et log de vérification). Les sorties brutes sont dans `docs/verification_logs/`.

## 4.1 Modèle en étoile et requêtes OLAP

La table de faits `gold_fact_market_windows` contient une ligne par actif et par minute (930 485 lignes au 2026-12-06). Elle référence trois dimensions.

```mermaid
erDiagram
    gold_fact_market_windows }o--|| gold_dim_asset : asset_key
    gold_fact_market_windows }o--|| gold_dim_time : time_key
    gold_fact_market_windows }o--|| gold_dim_risk_level : risk_key
    gold_fact_market_windows {
        bigint asset_key
        int time_key
        int risk_key
        timestamp window_start
        double volume_usdt
        double realized_vol
        double predicted_vol
        double pump_score
        boolean is_alert
        boolean scored_out_of_sample
    }
    gold_dim_asset {
        bigint asset_key
        string symbol
        string category
        string tier
    }
    gold_dim_time {
        int time_key
        date full_date
        int hour
        string day_name
        string market_session
    }
    gold_dim_risk_level {
        bigint risk_key
        string risk_label
    }
```

- **Actif** : 7 lignes (symbole, catégorie Large Cap / Altcoin / Memecoin, niveau de risque du segment).
- **Temps** : grain horaire (2 219 lignes), avec l'heure, le jour de la semaine et la session de marché en UTC : Asie 00h-08h, Europe 08h-14h, US 14h-22h, Off-hours 22h-24h.
- **Niveau de risque** : 1 Normal, 2 Volatilité élevée (volatilité réalisée au-dessus du quantile 0,95 de l'actif, valeur par défaut de `--vol-quantile`), 3 Suspicion Pump & Dump (fenêtre en alerte).
- **Fait** : volume, VWAP, rendement, volatilité réalisée et prédite, score du modèle, indicateur d'alerte, et `scored_out_of_sample` (vrai après la coupure du 2026-10-13).

Une fenêtre est en alerte si `pump_score ≥ 0,5` ou si la règle `z-volume > 3 et pression acheteuse > 0,7` est vraie. Répartition des 930 485 faits : 872 796 Normal, 46 017 Volatilité élevée, 11 672 Suspicion Pump & Dump. **Attention** : « alerte » signifie ici « fenêtre qui déclenche la règle ou le modèle », pas « pump & dump confirmé » ; on ne compte que 39 positifs réels dans toutes les données étiquetées (voir 4.4).

Six requêtes OLAP, dans `sql/analytics_cube_queries.sql`, jouées par `src/analytics/run_olap_queries.py` :

| Requête | Opérateur | Question métier |
|---|---|---|
| Q1 | `CUBE` catégorie × session × jour | où et quand les alertes se concentrent-elles, avec sous-totaux et total |
| Q2 | `ROLLUP` catégorie > actif | volume, volatilité et alertes par actif avec sous-total par catégorie |
| Q3 | `GROUPING SETS` | alertes par actif, par heure UTC, par session et au total, en une seule passe |
| Q4 | fonction de fenêtrage (`RANK`) | dix couples actif × session au taux d'alerte le plus élevé |
| Q5 | `CUBE` catégorie × niveau de risque | volatilité prédite contre réalisée, hors échantillon uniquement |
| Q6 | `ROLLUP` mois > jour | alertes des memecoins dans le temps |

Extrait de Q1 (log `run_olap_queries.txt`) :

| Catégorie | Fenêtres | Alertes | % d'alertes | Volatilité réalisée moyenne |
|---|---|---|---|---|
| Large Cap | 265 854 | 3 110 | 1,170 % | 4,623 bps |
| Altcoin | 265 854 | 2 946 | 1,108 % | 7,065 bps |
| Memecoin | 398 777 | 5 616 | 1,408 % | 15,065 bps |
| Total | 930 485 | 11 672 | 1,254 % | 9,796 bps |

Les memecoins ont le taux d'alerte le plus élevé et une volatilité environ trois fois supérieure aux grandes capitalisations, ce qui est cohérent avec leur profil de risque. Les écarts de taux d'alerte entre catégories sont modestes (1,1 à 1,4 %) et n'ont pas fait l'objet d'un test statistique.

Piège rencontré : Spark SQL refuse `GROUPING()` dans `ORDER BY` ou `HAVING` avec des colonnes qualifiées. Les indicateurs sont donc placés dans le `SELECT`, et le filtrage se fait dans une requête englobante (Q1 et Q6).

![Cube OLAP, requête Q1](../screenshots/06_cube_olap_q1.png)
*Figure 4.1 : résultat de Q1 (capture du 2026-12-06).*

## 4.2 Features

Onze features sont calculées par `compute_features`, à partir de barres d'une minute. Les fenêtres sont basées sur le temps (`rangeBetween` en secondes) : une minute manquante n'est jamais « comblée » par la ligne précédente. Les features n'utilisent que le passé et la minute courante.

| Feature | Définition |
|---|---|
| `return_1m`, `return_5m`, `return_15m` | `close / close(t−k min) − 1`, nul si la clôture exacte d'il y a k minutes n'existe pas |
| `volume_zscore_30m` | `(volume − moyenne) / écart-type` sur les 30 minutes précédentes (minute courante exclue), borné ; nul s'il y a trop peu d'historique |
| `trade_count_ratio` | nombre de trades / moyenne des 30 minutes précédentes, bornée |
| `buy_pressure_ratio` | `taker_buy_base_vol / volume` (0,5 si le volume est nul) |
| `realized_vol_15m` | écart-type de `return_1m` sur les 15 dernières minutes |
| `vwap_deviation` | `close / vwap − 1`, où `vwap = quote_asset_volume / volume` |
| `hour_utc`, `session_code`, `category_code` | calendrier UTC et catégorie de l'actif, en codes numériques |

Un point de conception : `vwap_deviation` est un écart relatif et non un prix, pour que BTC (dizaines de milliers de dollars) et PEPE (quelques millionièmes) soient comparables dans un même modèle.

## 4.3 Étiquetage sans fuite de données

Le futur est utilisé à un seul endroit du projet : `src/ml/labeling.py`. Les features, elles, ne le voient jamais ; le test `tests/test_labeling.py` vérifie qu'en modifiant le futur d'une série, le label change mais aucune feature ne change.

- **Label pump & dump** : `return_5m > 1,5 %` et `volume_zscore_30m > 3`, suivis dans les 15 minutes suivantes d'un repli de la clôture de plus de 1 % ; il n'est valable que si au moins 10 des 15 bougies suivantes existent.
- **Cible de volatilité** : écart-type des 5 prochains `return_1m` (au moins 4 rendements futurs).

Les seuils (+1,5 %, z > 3, repli −1 %, 15 min) sont calibrés sur les données : les seuils « de manuel » (+3 %, repli −2 %) ne donnaient que 4 épisodes sur plus de 927 000 fenêtres (commentaire du code `labeling.py`). Il s'agit donc de labels heuristiques, pas d'une vérité terrain ; c'est une limite assumée (section 7).

## 4.4 Rareté des positifs et épisodes synthétiques

Les données réelles ne contiennent que 39 fenêtres positives. Pour que le modèle apprenne un pump suivi d'un dump, `prepare_training_data.py` fabrique 160 épisodes synthétiques (120 pour l'entraînement, 40 pour le test). Chaque épisode prend un segment réel de 90 minutes, y injecte un pump (puis un dump, sauf pour 30 % d'épisodes « pump sans dump » qui servent de négatifs difficiles), et **recalcule les features** sur la série modifiée avec le même `compute_features`. Résultat : 206 fenêtres positives synthétiques pour 39 réelles, soit 84,1 % de positifs synthétiques.

Conséquence méthodologique : le test est évalué en trois vues, tout, réel seul, synthétique seul. Le test réel ne contient que 9 positifs.

## 4.5 Découpage chronologique et pipelines MLlib

- **Coupure** : 2026-10-13 00:00 UTC ; l'entraînement est avant, le test après. Les 15 minutes qui précèdent la coupure sont purgées du train (embargo), car leur label regarde dans la période de test.
- **Sous-échantillonnage** : seuls les négatifs réels du train sont réduits (10 % conservés) ; le test garde sa distribution réelle. Des poids de classe équilibrés compensent la rareté.
- **Pipeline** : `Imputer` (médiane) → `VectorAssembler` → `StandardScaler` → classifieur. Deux familles, GBT et Random Forest, avec une grille réduite (GBT : profondeur 3 ou 5, 20 ou 40 itérations ; RF : 40 ou 80 arbres, profondeur 5 ou 8).
- **Validation croisée** : 3 blocs chronologiques sur le train (`foldCol`), métrique PR-AUC.

**Métrique principale : la PR-AUC.** Dans le test, 65 fenêtres sur 194 018 sont positives (environ 0,03 %). Un classifieur qui répond toujours « normal » aurait une accuracy supérieure à 99,9 % et ne détecterait rien ; la ROC-AUC est également flatteuse quand les négatifs sont aussi nombreux (0,9998 pour le Random Forest, alors que sa précision réelle est de 13 %). La PR-AUC ne regarde que les positifs et leur précision.

## 4.6 Résultats : détecteur de pump & dump

Expérience MLflow `cryptosentinel-pump-dump`. Test chronologique, 194 018 fenêtres, 65 positives (9 réelles, 56 synthétiques).

| Modèle | PR-AUC validation croisée | PR-AUC test (tous) | PR-AUC test (réels) | F1 tous | F1 réels | Entraînement |
|---|---|---|---|---|---|---|
| GBT | 0,725 | 0,493 | 0,290 | 0,500 | 0,203 | 78 s |
| **Random Forest** | 0,683 | **0,568** | 0,271 | 0,538 | 0,229 | 29 s |
| Règle de base (z > 3 et achats > 0,7) | – | – | – | – | précision 0, rappel 0 (2 369 alertes) | – |

Sources : runs `431651a2…` (GBT) et `8ca0d451…` (Random Forest) ; la version Production (`1430bc7c…`) donne la même PR-AUC (0,567959).

Lecture à faire avec prudence :

- Le Random Forest est retenu parce qu'il bat le GBT sur la PR-AUC de test, bien que le GBT soit meilleur en validation croisée (0,725 contre 0,683) : la validation croisée de sélection se fait sur le train, le test est postérieur et jamais vu.
- La règle simple ne trouve aucun des positifs réels et émet 2 369 alertes : le modèle se justifie face à elle.
- **Sur les seuls positifs réels, les performances sont faibles** : au seuil 0,5, précision 13,1 % et rappel 88,9 % (8 positifs trouvés sur 9, 53 fausses alertes parmi 192 538 fenêtres réelles). Avec 9 positifs, ces valeurs sont très peu précises ; elles ne permettent pas d'annoncer une performance en conditions réelles.
- La PR-AUC « tous » (0,568) est portée par les épisodes synthétiques (PR-AUC synthétique 0,605 selon le log d'entraînement) ; elle mesure surtout la capacité à retrouver le motif que nous avons injecté.

![Comparaison des runs MLflow](../screenshots/01_mlflow_comparaison_runs.png)
*Figure 4.2 : comparaison GBT / Random Forest dans MLflow (lignes de métriques filtrées pour la lisibilité).*

## 4.7 Résultats : prédiction de volatilité à 5 minutes

Expérience `cryptosentinel-volatility`, données réelles uniquement. Un modèle « naïf » (la volatilité des 15 dernières minutes reprise telle quelle) sert de référence que le ML doit battre. Les 25 % du train sont échantillonnés (limite de RAM).

Rejeu du 2026-12-06 (log `train_volatility.txt`) :

| Modèle | RMSE | MAE | R² |
|---|---|---|---|
| Naïf (persistance 15 min) | 0,000645 | 0,000384 | 0,456 |
| Régression linéaire | 0,000614 | 0,000372 | 0,507 |
| GBT | 0,000611 | 0,000358 | 0,513 |
| **Random Forest** | **0,000609** | **0,000352** | **0,516** |

Le Random Forest améliore le RMSE du naïf d'environ 5,6 % (0,000609 contre 0,000645 ; calcul : 1 − 0,000609 / 0,000645) : un gain réel mais modeste. Par catégorie, le RMSE vaut 0,000332 (Large Cap), 0,000416 (Altcoin) et 0,000822 (Memecoin) ; l'erreur est la plus forte là où la volatilité l'est aussi.

Le modèle en Production (run `856da0a7…`) a été entraîné sur un test légèrement plus court : RMSE 0,000600 contre 0,000637 pour le naïf, R² 0,523. Les deux séries de chiffres ne sont pas strictement comparables entre elles.

## 4.8 Registry MLflow et promotion automatique

`src/ml/promote_models.py` enregistre le meilleur run terminé de chaque expérience comme nouvelle version du modèle (`cryptosentinel_pump_dump`, `cryptosentinel_volatility`). Il le passe en `Production` (avec l'alias `champion`) seulement s'il est **strictement meilleur** que la version actuelle, sinon en `Staging` ; l'ancienne version Production est archivée, jamais supprimée. La décision et les deux valeurs comparées sont écrites en tag de la version.

Preuve d'idempotence (log `promote_models.txt`) : après deux lancements successifs, le Registry est identique (pump_dump : v1 Production, v2 à v5 Staging ; volatility : v1 Production). Les versions 2 à 5 correspondent à des réentraînements qui égalent la PR-AUC de la v1 (0,567959) sans la dépasser : l'entraînement est déterministe (graine fixée).

Limite : le champion est comparé à sa métrique enregistrée, calculée sur un jeu de test plus ancien que celui du nouveau candidat ; la comparaison n'est donc pas à données strictement égales.

![Registry MLflow](../screenshots/02_mlflow_registry_production.png)
*Figure 4.3 : modèles en Production dans le Registry.*

## 4.9 Inférence en temps réel et lecture dans le cube

Le Speed Layer charge les modèles Production du Registry. Comme Spark tourne sur plusieurs conteneurs, un modèle téléchargé en local du driver serait invisible de l'exécuteur ; le module `registry_loader.py` copie donc l'artefact sur MinIO puis le charge depuis le stockage partagé (chargement : 12,3 s). Chaque micro-batch produit `pump_score` et `predicted_vol_5m` ; les alertes en découlent (section 3.3). Le cube OLAP score l'historique complet avec les mêmes modèles, ce qui permet de comparer volatilité prédite et réalisée : en moyenne, 9,311 bps prédits contre 9,796 bps réalisés sur l'ensemble des fenêtres (Q1, ligne « Total », qui inclut la période d'entraînement ; la comparaison hors échantillon est en Q5).
