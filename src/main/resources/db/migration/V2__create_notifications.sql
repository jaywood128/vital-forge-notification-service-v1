CREATE TABLE notifications (
    id             BIGSERIAL     PRIMARY KEY,
    user_id        BIGINT        NOT NULL,
    event_type     VARCHAR(50)   NOT NULL,
    workout_id     BIGINT,
    title          VARCHAR(255)  NOT NULL,
    body           TEXT          NOT NULL,
    status         VARCHAR(20)   NOT NULL DEFAULT 'PENDING',
    fcm_message_id VARCHAR(255),
    sent_at        TIMESTAMP,
    read_at        TIMESTAMP,
    created_at     TIMESTAMP     NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_notifications_user_id ON notifications (user_id);
CREATE INDEX idx_notifications_user_id_created_at ON notifications (user_id, created_at DESC);
ALTER TABLE notifications ADD CONSTRAINT uq_notifications_idempotency
    UNIQUE (user_id, event_type, workout_id);
