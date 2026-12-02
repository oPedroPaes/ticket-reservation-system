\set ON_ERROR_STOP on

-- ============================================================
-- Application roles
-- ============================================================

CREATE ROLE reservation_user
    WITH LOGIN
    PASSWORD 'reservation_local'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOREPLICATION;

CREATE ROLE payment_user
    WITH LOGIN
    PASSWORD 'payment_local'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOREPLICATION;

CREATE ROLE ticket_user
    WITH LOGIN
    PASSWORD 'ticket_local'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOREPLICATION;

-- ============================================================
-- Operational role
-- ============================================================

CREATE ROLE ops_user
    WITH LOGIN
    PASSWORD 'ops_local'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOREPLICATION;

-- Permite observar sessões dos microsserviços durante os experimentos.
-- Não concede privilégios adicionais aos usuários das aplicações.
GRANT pg_read_all_stats TO ops_user;

-- ============================================================
-- Databases
-- ============================================================

CREATE DATABASE reservation_db
    OWNER reservation_user;

CREATE DATABASE payment_db
    OWNER payment_user;

CREATE DATABASE ticket_db
    OWNER ticket_user;

-- ============================================================
-- Database isolation
-- ============================================================

REVOKE ALL ON DATABASE reservation_db FROM PUBLIC;
REVOKE ALL ON DATABASE payment_db FROM PUBLIC;
REVOKE ALL ON DATABASE ticket_db FROM PUBLIC;

GRANT CONNECT ON DATABASE reservation_db
    TO reservation_user, ops_user;

GRANT CONNECT ON DATABASE payment_db
    TO payment_user, ops_user;

GRANT CONNECT ON DATABASE ticket_db
    TO ticket_user, ops_user;

REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
REVOKE CONNECT ON DATABASE template1 FROM PUBLIC;

-- ============================================================
-- Reservation database permissions
-- ============================================================

\connect reservation_db

REVOKE ALL ON SCHEMA public FROM PUBLIC;

GRANT USAGE, CREATE ON SCHEMA public
    TO reservation_user;

GRANT USAGE ON SCHEMA public
    TO ops_user;

ALTER DEFAULT PRIVILEGES FOR ROLE reservation_user
    IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON TABLES TO ops_user;

ALTER DEFAULT PRIVILEGES FOR ROLE reservation_user
    IN SCHEMA public
    GRANT USAGE, SELECT, UPDATE
    ON SEQUENCES TO ops_user;

-- ============================================================
-- Payment database permissions
-- ============================================================

\connect payment_db

REVOKE ALL ON SCHEMA public FROM PUBLIC;

GRANT USAGE, CREATE ON SCHEMA public
    TO payment_user;

GRANT USAGE ON SCHEMA public
    TO ops_user;

ALTER DEFAULT PRIVILEGES FOR ROLE payment_user
    IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON TABLES TO ops_user;

ALTER DEFAULT PRIVILEGES FOR ROLE payment_user
    IN SCHEMA public
    GRANT USAGE, SELECT, UPDATE
    ON SEQUENCES TO ops_user;

-- ============================================================
-- Ticket database permissions
-- ============================================================

\connect ticket_db

REVOKE ALL ON SCHEMA public FROM PUBLIC;

GRANT USAGE, CREATE ON SCHEMA public
    TO ticket_user;

GRANT USAGE ON SCHEMA public
    TO ops_user;

ALTER DEFAULT PRIVILEGES FOR ROLE ticket_user
    IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON TABLES TO ops_user;

ALTER DEFAULT PRIVILEGES FOR ROLE ticket_user
    IN SCHEMA public
    GRANT USAGE, SELECT, UPDATE
    ON SEQUENCES TO ops_user;