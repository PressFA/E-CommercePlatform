--liquibase formatted sql

--changeset pressf:1
CREATE TABLE payments (
    id UUID,
    user_id UUID NOT NULL,
    order_id UUID,
    stripe_id VARCHAR(48) NOT NULL,
    amount DECIMAL NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    type VARCHAR(12) NOT NULL,

    CONSTRAINT PK_Payments PRIMARY KEY (id)
);

--changeset pressf:2
CREATE TABLE processed_messages (
    message_id UUID,

    CONSTRAINT PK_ProcessedMessages PRIMARY KEY (message_id)
);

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
SELECT public.register_outbox('payment_schema');
