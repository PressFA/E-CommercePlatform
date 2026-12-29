REVOKE ALL ON DATABASE ecommerce_db FROM PUBLIC;

REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE ROLE email_ms_usr WITH
    LOGIN
    PASSWORD 'email_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;

GRANT CONNECT ON DATABASE ecommerce_db TO email_ms_usr;

CREATE SCHEMA IF NOT EXISTS email_schema AUTHORIZATION email_ms_usr;

ALTER ROLE email_ms_usr SET search_path TO email_schema;
