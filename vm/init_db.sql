-- Idempotent Postgres bootstrap for Warchest Money Module.
-- Matches the table names and enum values expected by money-module/db/postgres/generated.

DO $$ BEGIN
    CREATE TYPE account_type AS ENUM ('VIRTUAL', 'REAL');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE owner_type AS ENUM ('ORGANISATION', 'USER', 'PLATFORM', 'WORLD');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE transfer_types AS ENUM ('VIRTUAL', 'REAL');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS account (
    id UUID PRIMARY KEY,
    account_type account_type NOT NULL,
    account_name TEXT NOT NULL,
    owner_type owner_type NOT NULL,
    owner_id UUID NOT NULL,
    archived_at TIMESTAMPTZ DEFAULT NULL
);

CREATE TABLE IF NOT EXISTS transfer (
    id UUID PRIMARY KEY,
    sender UUID NOT NULL,
    recipient UUID NOT NULL,
    description TEXT,
    transfer_type transfer_types NOT NULL
);

-- Seed system owner and the 3 permanent TigerBeetle system accounts
-- (UUIDs must match money-module/internal/config/money_module_constants.go).
INSERT INTO users (id)
VALUES ('00000000-0000-0000-8000-000000000000')
ON CONFLICT (id) DO NOTHING;

INSERT INTO account (id, account_type, account_name, owner_type, owner_id)
VALUES
    (
        '00000000-0000-0000-8000-000000000000',
        'REAL',
        'Real Ledger World Account',
        'WORLD',
        '00000000-0000-0000-8000-000000000000'
    ),
    (
        '00000000-0000-0000-8000-000000000001',
        'REAL',
        'Real Ledger Liquidity Pool',
        'PLATFORM',
        '00000000-0000-0000-8000-000000000000'
    ),
    (
        '00000000-0000-0000-8000-000000000002',
        'VIRTUAL',
        'Virtual Ledger Liquidity Pool',
        'PLATFORM',
        '00000000-0000-0000-8000-000000000000'
    )
ON CONFLICT (id) DO NOTHING;
