--liquibase formatted sql

--changeset pressf:1
CREATE TABLE products (
    id UUID,
    name VARCHAR(50) NOT NULL,
    quantity INT NOT NULL,
    price DECIMAL NOT NULL,
    version INT NOT NULL DEFAULT 0,

    CONSTRAINT PK_Products PRIMARY KEY (id),
    CONSTRAINT UQ_Products_name UNIQUE (name)
);

--changeset pressf:2
CREATE TABLE product_history (
    id UUID,
    order_id UUID NOT NULL,
    product_id UUID NOT NULL,
    quantity INT NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP,
    status VARCHAR(12) NOT NULL,

    CONSTRAINT PK_ProductHistory PRIMARY KEY (id),
    CONSTRAINT FK_ProductHistory_product_id FOREIGN KEY (product_id) REFERENCES products(id)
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
SELECT public.register_outbox('product_schema');
