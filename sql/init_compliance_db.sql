-- =====================================================================
-- CryptoSentinel - Schéma de la base opérationnelle Fintech (compliance_db)
-- =====================================================================

-- 1. Clients / Analystes Conformité abonnés aux alertes CryptoSentinel
CREATE TABLE IF NOT EXISTS clients_compliance (
    client_id        SERIAL PRIMARY KEY,
    full_name        VARCHAR(120) NOT NULL,
    email            VARCHAR(160) NOT NULL UNIQUE,
    organization     VARCHAR(120) NOT NULL,
    alert_threshold  NUMERIC(4, 2) NOT NULL DEFAULT 0.75 CHECK (alert_threshold > 0 AND alert_threshold <= 1),
    created_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 2. Comptes traders simulés (contient des données personnelles PII -> RGPD en Silver)
CREATE TABLE IF NOT EXISTS traders_simules (
    trader_id        SERIAL PRIMARY KEY,
    username         VARCHAR(80)  NOT NULL UNIQUE,
    full_name        VARCHAR(120) NOT NULL,
    email            VARCHAR(160) NOT NULL UNIQUE,
    ip_address       VARCHAR(45)  NOT NULL,
    wallet_address   VARCHAR(64)  NOT NULL UNIQUE,
    country          VARCHAR(60)  NOT NULL,
    risk_flag        VARCHAR(20)  NOT NULL DEFAULT 'LOW' CHECK (risk_flag IN ('LOW', 'MEDIUM', 'HIGH')),
    updated_at       TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. Paires surveillées par chaque client conformité
CREATE TABLE IF NOT EXISTS watchlists (
    watchlist_id     SERIAL PRIMARY KEY,
    client_id        INT          NOT NULL REFERENCES clients_compliance(client_id) ON DELETE CASCADE,
    symbol           VARCHAR(20)  NOT NULL,
    active           BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at       TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (client_id, symbol)
);

-- Activer REPLICA IDENTITY FULL pour capturer l'état "before" complet dans Debezium CDC
ALTER TABLE clients_compliance REPLICA IDENTITY FULL;
ALTER TABLE traders_simules    REPLICA IDENTITY FULL;
ALTER TABLE watchlists         REPLICA IDENTITY FULL;