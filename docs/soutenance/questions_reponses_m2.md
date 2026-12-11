# Questions probables du jury (M2) et réponses courtes

Chiffres : `docs/m2_metrics_source.md`.

1. **Pourquoi Lambda et pas Kappa ?**
   L'historique (trois mois de bougies) vient d'un export batch, pas de Kafka. Il nous faut un recalcul stable pour entraîner et un chemin rapide pour alerter. Le batch est idempotent (MERGE), le speed léger. Le risque de Lambda, la logique dupliquée, est supprimé par un module commun de features.

2. **Comment prouvez-vous l'absence de doublons et de divergence ?**
   Zéro doublon sur la clé `(symbol, window_start)` des six tables Gold, vérifié avant et après deux lancements du batch (928 588 lignes à chaque fois). Écart maximal batch/speed de 1,6e-14 sur les fenêtres calculées par les deux couches. Limite à dire : ce sont 10 fenêtres communes.

3. **Comment évitez-vous la fuite de données (data leakage) ?**
   Le futur n'est utilisé que dans `labeling.py` pour construire le label. Les features n'utilisent que le passé et la minute courante (fenêtres temporelles), et un test unitaire vérifie qu'en changeant le futur, le label change mais pas les features. Le découpage est chronologique (coupure 2026-10-13), avec 15 minutes d'embargo, et le test n'est jamais sous-échantillonné.

4. **Pourquoi la PR-AUC et pas l'accuracy ?**
   65 fenêtres positives sur 194 018 : répondre « normal » partout donnerait plus de 99,9 % d'accuracy sans rien détecter. La ROC-AUC est aussi flatteuse (0,9998) pour une précision réelle de 13 %. La PR-AUC ne regarde que les positifs.

5. **Vos données synthétiques ne rendent-elles pas le résultat artificiel ?**
   Oui, en partie, et nous le disons : 84,1 % des positifs d'entraînement sont synthétiques et la PR-AUC globale (0,568) est tirée par eux. C'est pourquoi le test est évalué en trois vues : tout, réel seul (PR-AUC 0,271), synthétique seul. Sur 9 positifs réels, nos chiffres réels sont des ordres de grandeur, pas une garantie.

6. **Vous visiez 30 secondes : pourquoi 31 à 63 ?**
   Un micro-batch dure 13,6 à 23,7 s sur le rejeu mesuré, plus que le trigger de 10 s, à cause des écritures Delta et de la copie vers Postgres. Nous avons mesuré, pas optimisé jusqu'au bout. La cause de l'écart entre essais n'est pas établie. Pistes : regrouper les écritures, moteur à état (Flink ou Kafka Streams).

7. **Pourquoi le Random Forest alors que le GBT est meilleur en validation croisée ?**
   La validation croisée (0,725 pour le GBT, 0,683 pour le RF) sert à choisir les hyperparamètres sur le train. Le jugement final se fait sur le test postérieur jamais vu : le RF y fait 0,568 contre 0,493. Nous n'avons pas établi pourquoi le GBT fait moins bien sur le test (hypothèse non vérifiée : sur-ajustement aux épisodes synthétiques). Le critère de choix, la PR-AUC de test, était fixé à l'avance.

8. **Comment un modèle est-il promu en Production ? Que se passe-t-il s'il est moins bon ?**
   `promote_models.py` enregistre le meilleur run terminé et ne le promeut que s'il est strictement meilleur que la version actuelle ; sinon il reste en Staging, l'ancien est archivé et non supprimé. Limite : le champion est comparé sur sa métrique enregistrée, mesurée sur un test plus ancien.

9. **Que signifie une « alerte » dans le cube ? Pourquoi 1,25 % ?**
   Une fenêtre où le modèle donne un score ≥ 0,5 ou où la règle (z-volume > 3 et achats > 70 %) s'applique : 11 672 sur 930 485. Ce n'est pas un nombre de pump & dump confirmés (39 positifs réels dans les données étiquetées) mais un signal de surveillance.

10. **Que feriez-vous avec plus de temps ?**
    Réduire la latence, ajouter un feature store, étendre l'historique et accumuler le carnet d'ordres, faire de la validation à origine glissante, surveiller la dérive des features et du score, et émettre du lineage OpenLineage.

11. **Que se passe-t-il si le flux Kafka est interrompu ou rejoue des messages ?** (bonus)
    Le job relit depuis son checkpoint ; un même trade livré deux fois est écarté par `dropDuplicates` sur `(symbol, trade_id, trade_time)` (watermark de 30 s), et les fenêtres sont écrites par MERGE.

12. **Est-ce reproductible ?** (bonus)
    `scripts/verify_m2_chain.sh` rejoue 17 étapes (tests, batch, ML, speed, réconciliation, cube, synchro) ; graine fixée : cinq entraînements du Random Forest donnent la même PR-AUC (0,567959). Tous les logs sont dans `docs/verification_logs/`.
