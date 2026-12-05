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

-- ---------------------------------------------------------------------------
-- Societies: the tenancy boundary. Accounts may belong to one society.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS society (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL CHECK (char_length(btrim(name)) BETWEEN 1 AND 200),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    archived_at TIMESTAMPTZ DEFAULT NULL
);

ALTER TABLE account ADD COLUMN IF NOT EXISTS society_id UUID REFERENCES society (id);

CREATE INDEX IF NOT EXISTS account_society_id_idx
    ON account (society_id)
    WHERE society_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Banking details (APP 11): kept apart from the immutable TigerBeetle ledger
-- so they can be corrected or permanently erased (APP 11.2) on their own.
--
-- Every *_enc column holds an AES-256-GCM envelope produced by the
-- application (version byte 0x01 || 12-byte nonce || ciphertext || 16-byte
-- tag). Postgres never sees plaintext; the CHECK constraints reject anything
-- that is not shaped like an envelope, so a code path that tried to write
-- plaintext would fail loudly instead of storing it.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bank_details (
    account_id UUID PRIMARY KEY REFERENCES account (id) ON DELETE CASCADE,
    bsb_enc BYTEA NOT NULL,
    account_number_enc BYTEA NOT NULL,
    account_holder_name_enc BYTEA NOT NULL,
    -- Display-safe form only, e.g. '****5678'.
    account_number_masked TEXT NOT NULL
        CHECK (account_number_masked ~ '^\*{4}[0-9]{3,4}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT bank_details_envelope_shape CHECK (
        octet_length(bsb_enc) >= 29 AND get_byte(bsb_enc, 0) = 1
        AND octet_length(account_number_enc) >= 29 AND get_byte(account_number_enc, 0) = 1
        AND octet_length(account_holder_name_enc) >= 29 AND get_byte(account_holder_name_enc, 0) = 1
    )
);

-- ---------------------------------------------------------------------------
-- Audit log: who did what to which record, and when. Never holds banking
-- values. Append-only: UPDATE, DELETE and TRUNCATE are rejected.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_log (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    actor TEXT NOT NULL CHECK (char_length(actor) BETWEEN 1 AND 128),
    society_id UUID,
    action TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id UUID,
    outcome TEXT NOT NULL
        CHECK (outcome IN ('SUCCESS', 'DENIED', 'NOT_FOUND', 'REJECTED', 'ERROR'))
);

CREATE INDEX IF NOT EXISTS audit_log_resource_idx
    ON audit_log (resource_type, resource_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS audit_log_society_idx
    ON audit_log (society_id, occurred_at DESC)
    WHERE society_id IS NOT NULL;

CREATE OR REPLACE FUNCTION audit_log_reject_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only';
END;
$$;

CREATE OR REPLACE TRIGGER audit_log_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION audit_log_reject_change();
