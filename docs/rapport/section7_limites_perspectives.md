# 7. Limites et perspectives

Les valeurs chiffrées renvoient à `docs/m2_metrics_source.md`.

## 7.1 Limites mesurées ou constatées

**Latence de l'alerte.** L'objectif était de 30 s entre le début d'un pump et l'alerte Rouge. Quatre mesures donnent 33, 31, 46 et 63 s : la cible n'est pas atteinte et le résultat est instable. Le trigger vaut 10 s, mais un micro-batch dure 13,6 à 23,7 s sur un rejeu de 150 s (48,5 s pour le premier, de 40 000 trades), car chaque micro-batch fait plusieurs écritures Delta (MERGE) et une copie vers Postgres. La cause exacte de l'écart entre 31 et 63 s n'est pas établie. Une réorganisation du job a été essayée et écartée faute de preuve (`docs/patches/speed_reorder_unverified.patch`).

**Mémoire.** La stack tourne sur 8 Go alloués à Docker : un seul job Spark à la fois (driver 768 Mo, exécuteur 1 Go, 2 cœurs). Conséquences : l'entraînement de la volatilité utilise 25 % du train, la grille d'hyperparamètres est réduite, et un exécuteur a été perdu lors d'un essai de latence quand le maître approchait sa limite de 1,5 Go.

**Carnet d'ordres uniquement en direct.** Binance ne fournit pas d'historique du carnet : `avg_spread_bps` et `avg_orderbook_imbalance` n'existent que pour la période où le flux tourne. Ces deux colonnes sont absentes de l'historique et ne peuvent pas entrer dans les modèles entraînés sur trois mois ; elles servent à l'affichage (Grafana) et aux colonnes de la couche Speed.

**Historique court.** Environ trois mois de bougies (août à octobre 2026 pour l'historique, puis le flux). Aucun cycle de marché complet, aucune période de crise : la calibration des seuils et l'évaluation en sont dépendantes.

**Labels heuristiques et rares.** Le label « pump & dump » est une règle (+1,5 %, z > 3, repli −1 % sous 15 min) calibrée sur nos données, sans vérité terrain externe. Seules 39 fenêtres réelles sont positives, contre 206 synthétiques (84,1 % des positifs). Le test réel ne contient que 9 positifs : sur eux, le Random Forest obtient une précision de 13,1 % et un rappel de 88,9 % (53 fausses alertes). Ces valeurs sont trop incertaines pour annoncer une performance en production ; la PR-AUC « tous » (0,568) est surtout la capacité à retrouver le motif injecté.

**Épisodes synthétiques.** Ils sont fabriqués par nos propres règles : le modèle apprend en partie ce que nous avons décidé d'appeler un pump. Le risque de circularité est réel.

**Validation croisée non « glissante ».** Les trois blocs de la validation croisée sont chronologiques, mais chaque bloc de validation est prédit par un modèle entraîné aussi sur des blocs postérieurs : ce n'est pas une validation à origine glissante (walk-forward). Elle sert uniquement à choisir les hyperparamètres ; l'évaluation finale reste un test strictement postérieur.

**Promotion.** Le champion est comparé sur sa métrique enregistrée, mesurée sur un jeu de test plus ancien que celui du candidat. Pour une comparaison équitable, il faudrait réévaluer le champion sur le test courant.

**Réconciliation.** La preuve d'identité batch/speed repose sur 10 fenêtres communes (écart relatif maximal 1,588e-14) : cohérente mais statistiquement faible. Le watermark (2026-12-03 14:58) n'avance que lorsque le batch reçoit de nouvelles données Silver.

**Taux d'alertes.** Dans le cube, 1,25 % des fenêtres sont en alerte (11 672 sur 930 485), très au-delà du nombre de pumps réels : l'indicateur mélange la règle simple et le modèle. Il convient comme signal de surveillance, pas comme décompte d'événements confirmés.

**Surveillance non câblée, lineage et orchestration absents.** La surveillance écrit dans Postgres mais n'est pas encore affichée ni planifiée. Les jobs n'émettent pas d'événements OpenLineage et ne sont pas encore planifiés ; le câblage Airflow, Superset et Grafana est décrit dans `docs/m2_integration_m3.md` et revient à M3.

## 7.2 Perspectives

1. **Latence.** Regrouper les écritures d'un micro-batch (une seule fusion au lieu de plusieurs), ne recalculer que les minutes touchées avec un historique plus court, ou passer à un moteur à état en mémoire (Kafka Streams ou Flink) pour un calcul à la seconde et un MERGE Delta plus espacé. À mesurer avant de choisir : les temps par phase sont déjà journalisés (`append`, `bars_merge`, `features_score`, `windows_merge`, `jdbc`).
2. **Feature store.** Centraliser les features calculées (Feast ou équivalent) pour garantir à l'inférence la même valeur qu'à l'entraînement ; `features_engine.py` en est déjà le noyau.
3. **Plus d'historique.** Étendre à un an ou plus, y compris des périodes de forte volatilité, et accumuler le carnet d'ordres en direct pour pouvoir l'intégrer aux modèles.
4. **Labels plus solides.** Confronter nos épisodes à des cas publiquement documentés ou à une annotation manuelle, et remplacer une partie des synthétiques par des événements réels.
5. **Validation à origine glissante** (walk-forward) et réévaluation du champion sur le même test avant promotion.
6. **Surveillance.** Un premier niveau existe (`docs/m2_surveillance.md` : fraîcheur, délai d'alerte, retard du batch, doublons, PSI par feature, âge des modèles, enregistrés dans Postgres). Il reste à le brancher sur Grafana et Airflow (M3), à l'exécuter en continu sans bloquer Spark (version sans Spark, ou cœur réservé), à surveiller aussi la distribution du score du modèle et à déclencher un réentraînement quand la dérive persiste. Le premier relevé signale une dérive forte des features (PSI maximal 2,70) dont la cause n'est pas établie (régime de marché ou écart entre bougies historiques et barres issues des trades).
7. **Lineage et orchestration.** Émettre des événements OpenLineage depuis les jobs et planifier la chaîne dans Airflow.
