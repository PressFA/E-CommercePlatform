-- Отзываем доступ на подключение к ecommerce_db всем пользователям/ролям
REVOKE ALL ON DATABASE ecommerce_db FROM PUBLIC;
-- Отзываем права на доступ к схеме public у всех пользователей/ролей
REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- Создаём роли для каждой схемы
CREATE ROLE email_ms_usr WITH
    LOGIN -- этот параметр указывает, что данная роль может подключаться к БД
    PASSWORD 'email_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;
CREATE ROLE order_ms_usr WITH
    LOGIN
    PASSWORD 'order_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;
CREATE ROLE payment_ms_usr WITH
    LOGIN
    PASSWORD 'payment_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;
CREATE ROLE product_ms_usr WITH
    LOGIN
    PASSWORD 'product_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;
CREATE ROLE cart_ms_usr WITH
    LOGIN
    PASSWORD 'cart_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;
CREATE ROLE user_ms_usr WITH
    LOGIN
    PASSWORD 'user_pass'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;

-- Выдаём право следующим ролям/пользователям на доступ к базе ecommerce_db
GRANT CONNECT ON DATABASE ecommerce_db TO
    email_ms_usr, order_ms_usr, payment_ms_usr, product_ms_usr, cart_ms_usr, user_ms_usr;

-- Создаём схемы и назначаем им владельца
CREATE SCHEMA IF NOT EXISTS email_schema AUTHORIZATION email_ms_usr;
CREATE SCHEMA IF NOT EXISTS order_schema AUTHORIZATION order_ms_usr;
CREATE SCHEMA IF NOT EXISTS payment_schema AUTHORIZATION payment_ms_usr;
CREATE SCHEMA IF NOT EXISTS product_schema AUTHORIZATION product_ms_usr;
CREATE SCHEMA IF NOT EXISTS cart_schema AUTHORIZATION cart_ms_usr;
CREATE SCHEMA IF NOT EXISTS user_schema AUTHORIZATION user_ms_usr;

-- Указываем в какой по умолчанию схеме работает пользователь
ALTER ROLE email_ms_usr SET search_path TO email_schema;
ALTER ROLE order_ms_usr SET search_path TO order_schema;
ALTER ROLE payment_ms_usr SET search_path TO payment_schema;
ALTER ROLE product_ms_usr SET search_path TO product_schema;
ALTER ROLE cart_ms_usr SET search_path TO cart_schema;
ALTER ROLE user_ms_usr SET search_path TO user_schema;

-- Создаём роль для debezium
CREATE ROLE debezium_usr WITH
    LOGIN
    PASSWORD 'debezium_pass'
    REPLICATION -- этот параметр нужен для чтения WAL файла
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE;
-- Выдаём право на доступ к базе ecommerce_db
GRANT CONNECT ON DATABASE ecommerce_db TO debezium_usr;
-- Выдаём право на доступ к схемам, где будут таблицы outbox
GRANT USAGE ON SCHEMA order_schema, payment_schema, product_schema, user_schema TO debezium_usr;

-- Создаём объект, в который будем публиковать строки для CDC Debezium
CREATE PUBLICATION ecommerce_outbox_pub WITH (publish = 'insert');
-- Создаём функцию, через которую сервисы смогут зарегистрировать таблицу outbox из своей схемы для репликации
-- в объект ecommerce_outbox_pub (и сопутствующая выдача привилегий debezium_user), откуда будет читать Debezium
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

    -- Сериализуем изменение публикации при параллельном старте микросервисов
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

-- Предоставляем ролям доступ к схеме public, где лежит функция register_outbox
GRANT USAGE ON SCHEMA public TO
    order_ms_usr, payment_ms_usr, product_ms_usr, user_ms_usr;
-- Забираем право исполнения функции register_outbox у всех остальных пользователей
REVOKE ALL ON FUNCTION public.register_outbox(TEXT) FROM PUBLIC;
-- Предоставляем ролям право на исполнение функции register_outbox
GRANT EXECUTE ON FUNCTION public.register_outbox(TEXT) TO
    order_ms_usr, payment_ms_usr, product_ms_usr, user_ms_usr;
