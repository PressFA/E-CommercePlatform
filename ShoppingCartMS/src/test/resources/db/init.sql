REVOKE ALL ON DATABASE ecommerce_db FROM PUBLIC;

REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE ROLE cart_ms_usr WITH
    LOGIN
    PASSWORD 'cart_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;

GRANT CONNECT ON DATABASE ecommerce_db TO cart_ms_usr;

CREATE SCHEMA IF NOT EXISTS cart_schema AUTHORIZATION cart_ms_usr;

ALTER ROLE cart_ms_usr SET search_path TO cart_schema;
