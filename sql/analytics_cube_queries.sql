-- ============================================================================
-- CryptoSentinel : requêtes OLAP sur le schéma en étoile Gold (Spark SQL)
-- Tables : gold_fact_market_windows f, gold_dim_asset a, gold_dim_time t, gold_dim_risk_level r
-- Exécution : src/analytics/run_olap_queries.py (enregistre les tables Delta comme vues, puis joue chaque requête)
-- Format : chaque requête commence par "-- name: <titre>" et se termine par ";"
-- GROUPING(col) = 1 quand la colonne est agrégée (sous-total) ; COALESCE(...,'TOUS') rend les sous-totaux lisibles.
-- ============================================================================

-- name: Q1 CUBE - alertes et volatilité par catégorie x session x jour de la semaine
SELECT GROUPING(a.category) AS g1, GROUPING(t.market_session) AS g2, GROUPING(t.day_name) AS g3,
       COALESCE(a.category, 'TOUS')       AS categorie,
       COALESCE(t.market_session, 'TOUS') AS session,
       COALESCE(t.day_name, 'TOUS')       AS jour,
       COUNT(*)                           AS fenetres,
       SUM(CASE WHEN f.is_alert THEN 1 ELSE 0 END) AS alertes,
       ROUND(100.0 * AVG(CASE WHEN f.is_alert THEN 1.0 ELSE 0.0 END), 4) AS pct_alertes,
       ROUND(AVG(f.realized_vol) * 10000, 3)  AS vol_realisee_moy_bps,
       ROUND(AVG(f.predicted_vol) * 10000, 3) AS vol_predite_moy_bps
FROM gold_fact_market_windows f
JOIN gold_dim_asset a ON f.asset_key = a.asset_key
JOIN gold_dim_time  t ON f.time_key  = t.time_key
GROUP BY CUBE (a.category, t.market_session, t.day_name)
ORDER BY (g1 + g2 + g3) DESC, categorie, session, jour   -- total général puis sous-totaux d'abord, détail ensuite
LIMIT 60;

-- name: Q2 ROLLUP - hiérarchie catégorie > actif : volume, volatilité, alertes
SELECT GROUPING(a.category) AS g1, GROUPING(a.symbol) AS g2,
       COALESCE(a.category, 'TOTAL GÉNÉRAL') AS categorie,
       COALESCE(a.symbol, 'sous-total')       AS actif,
       ROUND(SUM(f.volume_usdt) / 1e9, 3)     AS volume_milliards_usdt,
       ROUND(AVG(f.realized_vol) * 10000, 3)  AS vol_realisee_moy_bps,
       SUM(CASE WHEN f.is_alert THEN 1 ELSE 0 END) AS alertes
FROM gold_fact_market_windows f
JOIN gold_dim_asset a ON f.asset_key = a.asset_key
GROUP BY ROLLUP (a.category, a.symbol)
ORDER BY g1, categorie, g2, actif;

-- name: Q3 GROUPING SETS - alertes par actif, par heure UTC, par session et total
SELECT GROUPING(a.symbol) AS g1, GROUPING(t.hour) AS g2, GROUPING(t.market_session) AS g3,
       CASE WHEN GROUPING(a.symbol) = 1 THEN 'TOUS' ELSE a.symbol END AS actif,
       CASE WHEN GROUPING(t.hour) = 1 THEN -1 ELSE t.hour END          AS heure_utc,
       CASE WHEN GROUPING(t.market_session) = 1 THEN 'TOUTES' ELSE t.market_session END AS session,
       COUNT(*) AS fenetres,
       SUM(CASE WHEN f.is_alert THEN 1 ELSE 0 END) AS alertes
FROM gold_fact_market_windows f
JOIN gold_dim_asset a ON f.asset_key = a.asset_key
JOIN gold_dim_time  t ON f.time_key  = t.time_key
GROUP BY GROUPING SETS ((a.symbol, t.hour), (a.symbol), (t.market_session), ())
ORDER BY g1, g2, g3, actif, heure_utc
LIMIT 60;

-- name: Q4 Top 10 des actifs x sessions les plus à risque (taux d'alerte), avec rang par fonction de fenêtrage
WITH base AS (
  SELECT a.symbol, a.category, t.market_session,
         COUNT(*) AS fenetres,
         SUM(CASE WHEN f.is_alert THEN 1 ELSE 0 END) AS alertes,
         SUM(CASE WHEN f.risk_key = 2 THEN 1 ELSE 0 END) AS vol_elevee,
         AVG(f.pump_score) AS score_moyen
  FROM gold_fact_market_windows f
  JOIN gold_dim_asset a ON f.asset_key = a.asset_key
  JOIN gold_dim_time  t ON f.time_key  = t.time_key
  GROUP BY a.symbol, a.category, t.market_session
)
SELECT RANK() OVER (ORDER BY alertes * 1.0 / fenetres DESC) AS rang,
       symbol, category, market_session, fenetres, alertes,
       ROUND(100.0 * alertes / fenetres, 4) AS pct_alertes,
       vol_elevee, ROUND(score_moyen, 4) AS score_pump_moyen
FROM base
ORDER BY rang
LIMIT 10;

-- name: Q5 CUBE - volatilité prédite vs réalisée par catégorie x niveau de risque (hors échantillon uniquement)
SELECT GROUPING(a.category) AS g1, GROUPING(r.risk_label) AS g2,
       COALESCE(a.category, 'TOUS')   AS categorie,
       COALESCE(r.risk_label, 'TOUS') AS niveau_risque,
       COUNT(*) AS fenetres,
       ROUND(AVG(f.realized_vol)  * 10000, 3) AS vol_realisee_bps,
       ROUND(AVG(f.predicted_vol) * 10000, 3) AS vol_predite_bps,
       ROUND(AVG(f.predicted_vol) / NULLIF(AVG(f.realized_vol), 0), 3) AS ratio_predit_sur_realise,
       ROUND(CORR(f.predicted_vol, f.realized_vol), 3) AS correlation
FROM gold_fact_market_windows f
JOIN gold_dim_asset      a ON f.asset_key = a.asset_key
JOIN gold_dim_risk_level r ON f.risk_key  = r.risk_key
WHERE f.scored_out_of_sample
GROUP BY CUBE (a.category, r.risk_label)
ORDER BY g1, g2, categorie, niveau_risque;

-- name: Q6 ROLLUP temporel - alertes par mois > jour pour les memecoins
WITH m AS (
  SELECT date_format(t.full_date, 'yyyy-MM') AS mois_c, CAST(t.full_date AS STRING) AS jour_c, f.is_alert, f.pump_score
  FROM gold_fact_market_windows f
  JOIN gold_dim_asset a ON f.asset_key = a.asset_key
  JOIN gold_dim_time  t ON f.time_key  = t.time_key
  WHERE a.category = 'Memecoin'
)
SELECT mois, jour, alertes, score_pump_moyen FROM (
  SELECT GROUPING(mois_c) AS g1, GROUPING(jour_c) AS g2,
         COALESCE(mois_c, 'TOTAL') AS mois,
         COALESCE(jour_c, 'sous-total mois') AS jour,
         SUM(CASE WHEN is_alert THEN 1 ELSE 0 END) AS alertes,
         ROUND(AVG(pump_score), 5) AS score_pump_moyen
  FROM m
  GROUP BY ROLLUP (mois_c, jour_c)
) x
WHERE g2 = 1 OR alertes > 0
ORDER BY g1, mois, g2, jour
LIMIT 40;
