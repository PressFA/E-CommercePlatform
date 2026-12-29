--liquibase formatted sql

--changeset pressf:1
CREATE TABLE orders (
    id UUID,
    user_id UUID NOT NULL,
    product_id UUID NOT NULL,
    quantity INT NOT NULL,
    status VARCHAR(12) NOT NULL,

    CONSTRAINT PK_Orders PRIMARY KEY (id)
);

--changeset pressf:2
CREATE TABLE orders_history (
    id UUID,
    order_id UUID NOT NULL,
    status VARCHAR(12) NOT NULL,
    created_at TIMESTAMP NOT NULL,
    reason VARCHAR(255) NOT NULL,

    CONSTRAINT PK_OrdersHistory PRIMARY KEY (id)
);

--changeset pressf:3
CREATE TABLE processed_messages (
    message_id UUID,

    CONSTRAINT PK_ProcessedMessages PRIMARY KEY (message_id)
);

--changeset pressf:4
CREATE TABLE outbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY,
    topic VARCHAR(64) NOT NULL,
    message_key UUID NOT NULL,
    payload TEXT NOT NULL,
    type_id VARCHAR(255) NOT NULL,
    message_id UUID NOT NULL,

    CONSTRAINT PK_Outbox PRIMARY KEY (id)
);

--changeset pressf:5
SELECT public.register_outbox('order_schema');
