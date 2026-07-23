-- Add migration script here
CREATE TYPE task_status AS ENUM ('QUEUED', 'PROCESSING', 'COMPLETED', 'FAILED');

CREATE TABLE tasks (
    id UUID PRIMARY KEY,
    status task_status NOT NULL DEFAULT 'QUEUED',
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);