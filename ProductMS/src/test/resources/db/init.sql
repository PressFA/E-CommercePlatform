REVOKE ALL ON DATABASE ecommerce_db FROM PUBLIC;

REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE ROLE product_ms_usr WITH
    LOGIN
    PASSWORD 'product_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;

GRANT CONNECT ON DATABASE ecommerce_db TO product_ms_usr;

CREATE SCHEMA IF NOT EXISTS product_schema AUTHORIZATION product_ms_usr;

ALTER ROLE product_ms_usr SET search_path TO product_schema;

CREATE ROLE debezium_usr WITH
    LOGIN
    PASSWORD 'debezium_pass'
    REPLICATION
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;

GRANT CONNECT ON DATABASE ecommerce_db TO debezium_usr;

GRANT USAGE ON SCHEMA product_schema TO debezium_usr;

CREATE PUBLICATION ecommerce_outbox_pub WITH (publish = 'insert');

CREATE OR REPLACE FUNCTION public.register_outbox(p_schema TEXT)
    RETURNS VOID
    LANGUAGE plpgsql
    SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_tables t
        WHERE t.schemaname = p_schema
          AND t.tableowner = session_user
          AND t.tablename = 'outbox'
    ) THEN
        RAISE EXCEPTION 'Role "%" cannot register %.outbox (table does not exist or is owned by another role)',
                    session_user, p_schema;
    END IF;

    PERFORM pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtext('ecommerce_outbox_pub'));

    EXECUTE format('GRANT SELECT ON TABLE %I.outbox TO debezium_usr', p_schema);

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_publication_tables
        WHERE pubname = 'ecommerce_outbox_pub'
          AND schemaname = p_schema
          AND tablename = 'outbox'
    ) THEN
        EXECUTE format('ALTER PUBLICATION ecommerce_outbox_pub ADD TABLE %I.outbox', p_schema);
    END IF;
END;
$$;

GRANT USAGE ON SCHEMA public TO product_ms_usr;

REVOKE ALL ON FUNCTION public.register_outbox(TEXT) FROM PUBLIC;

GRANT EXECUTE ON FUNCTION public.register_outbox(TEXT) TO product_ms_usr;
