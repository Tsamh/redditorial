-- Exécuté une fois par PostgreSQL, à la création de la base : Grafana ne peut que lire.
\getenv mot_de_passe GRAFANA_DB_PASSWORD
CREATE ROLE grafana LOGIN PASSWORD :'mot_de_passe';
ALTER ROLE grafana SET statement_timeout = '15s';
GRANT USAGE ON SCHEMA public TO grafana;
-- les tables et les vues seront créées plus tard par le consommateur
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana;
