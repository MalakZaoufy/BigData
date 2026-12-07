# Slides M2 (slides 7, 8 et 9 de la soutenance)

Chiffres : tous sourcés dans `docs/m2_metrics_source.md`. Durée visée : environ 45 s à l'oral par slide.

---

## Slide 7 : Architecture Lambda, une seule logique de features

**Bullets**
- Batch (historique, MERGE idempotent) + Speed (Kafka, micro-batch de 10 s) + vue unifiée `gold_market_unified`.
- Une seule définition des 11 features, `features_engine.py`, importée par les deux couches : pas de logique dupliquée.
- Réconciliation par watermark : le batch fait foi avant, le speed après ; 0 doublon, jonction continue.
- Preuve : écart maximal batch/speed de 1,6e-14 (arrondi flottant) sur 10 fenêtres communes.

**Visuel conseillé** : le schéma Mermaid de `docs/rapport/section3_architecture_lambda.md` redessiné en 3 voies (batch en haut, speed en bas, vue unifiée à droite), avec `features_engine.py` en losange au centre qui alimente les deux voies. Petite capture `05_reconciliation_verify.png` en coin.

**Notes orales (~45 s)**
« Notre problème : un historique fiable pour entraîner, et une réaction rapide pour alerter. Le risque d'une architecture Lambda, c'est d'écrire la logique deux fois et de la voir diverger. Nous avons évité ça : le batch et le speed appellent exactement la même fonction `compute_features`. Le speed passe par `foreachBatch`, parce que Spark n'accepte pas nos fonctions de fenêtrage directement en streaming. La vue unifiée prend le batch avant le watermark et le speed après. Preuve : zéro doublon, pas de trou à la jonction, et un écart de l'ordre de 10 puissance −14 entre les deux couches, sur dix fenêtres communes. »

---

## Slide 8 : Analytique OLAP et machine learning

**Bullets**
- Étoile Gold (930 485 faits, 3 dimensions) et 6 requêtes OLAP : CUBE, ROLLUP, GROUPING SETS, fenêtrage.
- Labels sans fuite de futur ; 39 positifs réels, complétés par 160 épisodes synthétiques ; découpage chronologique.
- Pump & dump : Random Forest, PR-AUC 0,568 sur le test (GBT 0,493) ; la règle simple ne trouve rien.
- Volatilité à 5 min : RMSE 0,000609 contre 0,000645 pour le naïf (−5,6 %). Promotion automatique dans MLflow.

**Visuel conseillé** : à gauche `06_cube_olap_q1.png` (zoom sur les lignes par catégorie), à droite `01_mlflow_comparaison_runs.png`. En pied de slide, une ligne rouge : « Test réel : 9 positifs seulement ».

**Notes orales (~45 s)**
« Le cube montre que les memecoins ont le plus d'alertes, 1,4 % des fenêtres contre 1,1 % pour les altcoins, et une volatilité trois fois supérieure aux grandes capitalisations. Côté modèles : les vrais pumps sont rares, 39 fenêtres, donc nous avons généré des épisodes synthétiques et nous évaluons séparément sur les réels. Métrique principale : la PR-AUC, parce que l'accuracy serait supérieure à 99,9 % en répondant toujours non. Le Random Forest l'emporte avec 0,568. Soyons honnêtes : sur les 9 positifs réels du test, la précision est de 13 %. Le modèle n'est promu en Production que s'il bat strictement l'actuel. »

---

## Slide 9 : Démo temps réel, résultats et limites

**Bullets**
- Démo : un pump simulé (au prix réel du marché) déclenche une alerte Rouge dans Postgres.
- Latence mesurée : 31 à 63 s sur 4 essais ; la cible de 30 s n'est pas atteinte.
- Limites : labels heuristiques, 9 positifs réels en test, 3 mois d'historique, carnet d'ordres en direct seulement.
- Perspectives : micro-batch plus léger ou Flink/Kafka Streams, feature store, validation walk-forward, surveillance de dérive.

**Visuel conseillé** : `04_alerte_rouge_pump_dump.png` (alerte Rouge) et un petit tableau « mesures de latence : 33, 31, 46, 63 s ». Éviter tout « temps réel 30 s ».

**Notes orales (~45 s)**
« Pendant la démo, vous verrez l'alerte apparaître dans la table de service quelques dizaines de secondes après le début du pump. Nous avons mesuré entre 31 et 63 secondes sur quatre essais : c'est plus que notre cible de 30 secondes, parce qu'un micro-batch dure plus que son intervalle de 10 secondes. Nous préférons le dire. Autres limites : des labels heuristiques, très peu de positifs réels, trois mois d'historique. La suite : alléger le micro-batch, un feature store, et une validation en origine glissante. »
