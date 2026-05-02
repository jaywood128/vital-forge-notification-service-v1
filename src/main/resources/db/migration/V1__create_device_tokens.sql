CREATE TABLE device_tokens (
    id          BIGSERIAL PRIMARY KEY,
    user_id     BIGINT        NOT NULL,
    fcm_token   VARCHAR(255)  NOT NULL,
    platform    VARCHAR(10)   NOT NULL,
    created_at  TIMESTAMP     NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMP     NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_device_tokens_fcm_token ON device_tokens (fcm_token);
CREATE INDEX idx_device_tokens_user_id ON device_tokens (user_id);
