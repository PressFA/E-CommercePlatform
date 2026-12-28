--liquibase formatted sql

--changeset pressf:1
CREATE TABLE processed_messages (
    message_id UUID,

    CONSTRAINT PK_ProcessedMessages PRIMARY KEY (message_id)
);
