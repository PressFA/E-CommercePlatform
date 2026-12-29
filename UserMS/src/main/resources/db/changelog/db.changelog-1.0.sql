--liquibase formatted sql

--changeset pressf:1
CREATE TABLE users (
    id UUID,
    username VARCHAR(24) NOT NULL,
    password VARCHAR(16) NOT NULL,
    name VARCHAR(16) NOT NULL,
    balance DECIMAL NOT NULL DEFAULT 0,
    version INT NOT NULL DEFAULT 0,

    CONSTRAINT PK_Users PRIMARY KEY (id),
    CONSTRAINT UQ_Users_username UNIQUE (username)
);
--rollback DROP TABLE IF EXISTS users;

--changeset pressf:2
CREATE TABLE processed_messages (
    message_id UUID,

    CONSTRAINT PK_ProcessedMessages PRIMARY KEY (message_id)
);
--rollback DROP TABLE IF EXISTS processed_messages;

--changeset pressf:3
CREATE TABLE outbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY,
    topic VARCHAR(64) NOT NULL,
    message_key UUID NOT NULL,
    payload TEXT NOT NULL,
    type_id VARCHAR(255) NOT NULL,
    message_id UUID NOT NULL,

    CONSTRAINT PK_Outbox PRIMARY KEY (id)
);

--changeset pressf:4
SELECT public.register_outbox('user_schema');
