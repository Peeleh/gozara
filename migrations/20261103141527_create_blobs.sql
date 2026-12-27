-- types
CREATE TYPE blob_status AS ENUM (
    'gathering',
    'distributing',
    'finished',
    'failed'
);

CREATE TYPE request_direction AS ENUM (
    'push',
    'pull'
);

CREATE TYPE request_status AS ENUM (
    'pending',
    'finished',
    'failed'
);

-- tables
CREATE TABLE blobs (
    id TEXT PRIMARY KEY,
    status blob_status NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE node_chunks (
    hash TEXT PRIMARY KEY CHECK (length(hash) = 64),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE node_chunk_requests (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    chunk_hash TEXT NOT NULL,
    peer_id TEXT NOT NULL,
    direction request_direction NOT NULL,
    status request_status NOT NULL DEFAULT 'pending',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_node_chunk_requests_chunk
        FOREIGN KEY(chunk_hash)
        REFERENCES node_chunks(hash)
        ON DELETE CASCADE
);
