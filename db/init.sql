-- Runs automatically the first time the postgres container starts
-- (mounted into /docker-entrypoint-initdb.d/).

CREATE TABLE IF NOT EXISTS tasks (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    title       TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'TODO'
                CHECK (status IN ('TODO', 'IN_PROGRESS', 'DONE')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks (status);

-- Seed data so your very first query returns something.
INSERT INTO tasks (title, description, status) VALUES
    ('Explore GraphiQL', 'Open http://localhost:8000/graphql and run the sample queries', 'TODO'),
    ('Watch Kafka UI', 'Open http://localhost:8080 and inspect the task-events topic', 'TODO');
