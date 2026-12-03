CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS ractor_forge_vectors (
  id text PRIMARY KEY,
  label text NOT NULL,
  embedding vector(3) NOT NULL
);

INSERT INTO ractor_forge_vectors (id, label, embedding) VALUES
  ('ruby', 'Ruby language', '[1, 0, 0]'),
  ('ractors', 'Ractor concurrency', '[0.9, 0.1, 0]'),
  ('postgres', 'PostgreSQL database', '[0, 1, 0]'),
  ('redis', 'Redis data store', '[0, 0.1, 0.9]')
ON CONFLICT (id) DO UPDATE
SET label = EXCLUDED.label, embedding = EXCLUDED.embedding;
