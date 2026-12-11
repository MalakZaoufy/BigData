-- ============================================================================
-- CryptoSentinel (Membre 3) — Configuration RBAC PostgreSQL (idempotente)
-- Rôles :
--   - admin (cryptosentinel) : superuser / propriétaire
--   - data_engineer          : lecture/écriture sur analytics_db (pas superuser)
--   - compliance_analyst     : LECTURE SEULE uniquement sur analytics_db
--                              (schémas analytics & serving), AUCUN accès à
--                              compliance_db (PII) ni aux bases techniques.
--
-- Les mots de passe sont injectés via variables psql (`-v de_pwd=... -v ca_pwd=...`)
-- depuis .env : aucun mot de passe en clair dans Git.
-- ============================================================================

SELECT set_config('cs.de_pwd', :'de_pwd', false);
SELECT set_config('cs.ca_pwd', :'ca_pwd', false);

DO $$
DECLARE
    v_de_pwd TEXT := current_setting('cs.de_pwd');
    v_ca_pwd TEXT := current_setting('cs.ca_pwd');
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'data_engineer') THEN
        EXECUTE format('CREATE ROLE data_engineer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', v_de_pwd);
    ELSE
        EXECUTE format('ALTER ROLE data_engineer WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', v_de_pwd);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'compliance_analyst') THEN
        EXECUTE format('CREATE ROLE compliance_analyst LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', v_ca_pwd);
    ELSE
        EXECUTE format('ALTER ROLE compliance_analyst WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', v_ca_pwd);
    END IF;
END $$;

-- Révoquer l'accès PUBLIC par défaut sur les bases sensibles / techniques
REVOKE ALL ON DATABASE compliance_db FROM PUBLIC, compliance_analyst;
REVOKE ALL ON DATABASE airflow_db    FROM PUBLIC, compliance_analyst, data_engineer;
REVOKE ALL ON DATABASE mlflow_db     FROM PUBLIC, compliance_analyst, data_engineer;
REVOKE ALL ON DATABASE superset_db   FROM PUBLIC, compliance_analyst, data_engineer;
REVOKE ALL ON DATABASE marquez_db    FROM PUBLIC, compliance_analyst, data_engineer;
REVOKE ALL ON DATABASE analytics_db  FROM PUBLIC;

-- Droits de connexion
GRANT CONNECT ON DATABASE compliance_db TO data_engineer;
GRANT CONNECT ON DATABASE analytics_db  TO data_engineer, compliance_analyst;

-- Droits fins sur analytics_db (couche Gold & Serving BI)
\connect analytics_db

REVOKE ALL ON SCHEMA public    FROM PUBLIC, compliance_analyst;
REVOKE ALL ON SCHEMA analytics FROM PUBLIC, compliance_analyst;
REVOKE ALL ON SCHEMA serving   FROM PUBLIC, compliance_analyst;

-- data_engineer : lecture + écriture sur analytics et serving
GRANT USAGE, CREATE ON SCHEMA analytics, serving TO data_engineer;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA analytics, serving TO data_engineer;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics, serving
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO data_engineer;

-- compliance_analyst : LECTURE SEULE stricte sur analytics et serving (zéro écriture, zéro PII)
GRANT USAGE ON SCHEMA analytics, serving TO compliance_analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics, serving TO compliance_analyst;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics, serving
    GRANT SELECT ON TABLES TO compliance_analyst;
