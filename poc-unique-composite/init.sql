-- POC: cross-table composite uniqueness check
-- Design recap:
--   master(id)            -- shared entity id
--   a(id, a_val)           -- 1:1 fragment source
--   b(id, key, value)      -- EAV fragment source, multiple rows per id
--   c(id, c_val)           -- 1:1 fragment source
--   entity_signature       -- rollup: one row per id, one column per source,
--                             a generated canonical composite + hash, with a
--                             REAL btree UNIQUE INDEX enforcing the business key.
--
-- Uniqueness is enforced by uq_entity_sig_hash (btree unique index),
-- not by the app and not by hash-index type (Postgres hash indexes can't
-- back a UNIQUE constraint). The upsert_entity_signature() function adds a
-- race-free pre-check on top, via a transaction-scoped advisory lock keyed
-- on the composite hash, so concurrent writers to the SAME key serialize
-- without blocking writers touching DIFFERENT keys.

CREATE EXTENSION IF NOT EXISTS pgcrypto;  -- for digest()

CREATE TABLE master (
  id          bigint PRIMARY KEY,
  created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE a (
  id     bigint PRIMARY KEY REFERENCES master(id),
  a_val  text
);

CREATE TABLE b (
  id     bigint NOT NULL REFERENCES master(id),
  key    text NOT NULL,
  value  text,
  PRIMARY KEY (id, key)
);
-- supports the per-entity rollup scan used inside the upsert function
CREATE INDEX idx_b_id_key ON b (id, key);

CREATE TABLE c (
  id     bigint PRIMARY KEY REFERENCES master(id),
  c_val  text
);

CREATE TABLE entity_signature (
  id         bigint PRIMARY KEY REFERENCES master(id),
  frag_a     text,
  frag_b     text,
  frag_c     text,
  composite  text GENERATED ALWAYS AS (
               coalesce(frag_a, '§') || '#' ||
               coalesce(frag_b, '§') || '#' ||
               coalesce(frag_c, '§')
             ) STORED,
  key_hash   bytea GENERATED ALWAYS AS (digest(
               coalesce(frag_a, '§') || '#' ||
               coalesce(frag_b, '§') || '#' ||
               coalesce(frag_c, '§'),
               'sha256'
             )) STORED,
  updated_at timestamptz NOT NULL DEFAULT now()
);

-- The one real enforcement mechanism. Everything else (advisory lock,
-- app pre-check, in-memory cache) is a fast-path / friendliness layer
-- in front of this.
CREATE UNIQUE INDEX uq_entity_sig_hash ON entity_signature (key_hash);

-- Structured result so both the success and duplicate-rejection paths
-- can return the computed hash (needed to populate an app-side cache
-- on either outcome, not just on success).
DROP TYPE IF EXISTS upsert_result CASCADE;
CREATE TYPE upsert_result AS (
  success      boolean,
  key_hash     bytea,
  existing_id  bigint
);

CREATE OR REPLACE FUNCTION upsert_entity_signature(
  p_id      bigint,
  p_frag_a  text,
  p_frag_c  text
) RETURNS upsert_result AS $$
DECLARE
  v_frag_b      text;
  v_composite   text;
  v_hash        bytea;
  v_existing_id bigint;
  v_result      upsert_result;
BEGIN
  -- frag_b is derived here, not passed in by the caller: the aggregation/
  -- canonicalization rule for the EAV table lives in exactly one place.
  SELECT string_agg(key || '=' || value, '|' ORDER BY key)
    INTO v_frag_b
    FROM b
    WHERE id = p_id;

  v_composite := coalesce(p_frag_a, '§') || '#' ||
                 coalesce(v_frag_b, '§') || '#' ||
                 coalesce(p_frag_c, '§');
  v_hash := digest(v_composite, 'sha256');

  -- Transaction-scoped: released automatically on COMMIT or ROLLBACK,
  -- including on crash/disconnect. Scoped per-key (via hashtext of the
  -- hex hash) so unrelated keys never contend with each other.
  PERFORM pg_advisory_xact_lock(hashtext(encode(v_hash, 'hex')));

  SELECT id INTO v_existing_id
    FROM entity_signature
    WHERE key_hash = v_hash AND id != p_id;

  IF v_existing_id IS NOT NULL THEN
    v_result := (false, v_hash, v_existing_id);
    RETURN v_result;
  END IF;

  INSERT INTO entity_signature (id, frag_a, frag_b, frag_c)
    VALUES (p_id, p_frag_a, v_frag_b, p_frag_c)
  ON CONFLICT (id) DO UPDATE
    SET frag_a = EXCLUDED.frag_a,
        frag_b = EXCLUDED.frag_b,
        frag_c = EXCLUDED.frag_c,
        updated_at = now();

  v_result := (true, v_hash, NULL::bigint);
  RETURN v_result;
END;
$$ LANGUAGE plpgsql;

-- Seed a couple of master rows + B fragments so the POC has data to
-- work with immediately.
INSERT INTO master (id) VALUES (1), (2), (3), (4);

INSERT INTO b (id, key, value) VALUES
  (1, 'region', 'tw'), (1, 'tier', 'gold'),
  (2, 'region', 'us'), (2, 'tier', 'silver');
