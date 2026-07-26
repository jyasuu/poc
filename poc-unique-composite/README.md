# Cross-table composite uniqueness POC

Demonstrates the design discussed: a rollup table (`entity_signature`) that
canonicalizes fragments from multiple source tables (including an EAV-style
table `b`) into one hash, enforced by a real btree `UNIQUE INDEX`, with a
race-free duplicate pre-check via a transaction-scoped advisory lock.

## Run it

```bash
docker compose up -d
# wait a couple seconds for the healthcheck, then:
cargo run
```

Postgres is exposed on `localhost:5433` (see `docker-compose.yml`) to avoid
clashing with a local Postgres install; `src/main.rs` is already pointed at
that port.

## What it shows

1. **Scenario 1/2** — two entities with different fragments both succeed
   independently.
2. **Scenario 3** — a third entity is made to resolve to the *exact same*
   composite key as entity 1 (same `frag_a`/`frag_c`, and matching `b` rows
   that aggregate to the same `frag_b`) — the write is rejected with the
   existing owner's id returned, not just a bare error.
3. **Scenario 4** — re-submitting entity 1's own data is treated as an
   idempotent update (`ON CONFLICT (id) DO UPDATE`), not a duplicate.
4. **Scenario 5** — 8 different entities, all sharing identical fragments,
   fire concurrently at the same key. The `pg_advisory_xact_lock` keyed on
   the composite hash serializes them: exactly one write succeeds, the other
   seven see the winner's id as `existing_id`. Different keys are unaffected
   by each other's locks — the lock is scoped per-key, not global.

## Files

- `init.sql` — schema: `master`, `a`, `b` (EAV), `c`, `entity_signature`
  (rollup + generated `composite`/`key_hash` columns + unique index), and
  the `upsert_entity_signature(...)` function.
- `docker-compose.yml` — single Postgres 16 service, `init.sql` mounted for
  auto-execution on first startup.
- `src/main.rs` — Rust client (`tokio-postgres`) driving the five scenarios.

## Notes for adapting to your real schema

- `frag_a` / `frag_c` are passed in by the caller in this POC because they're
  simple scalar columns. If you switch to the "trigger per source table"
  design from our earlier discussion (each table maintains its own fragment
  column automatically), the app wouldn't pass fragments at all — it would
  just write to `A`/`B`/`C` normally and let uniqueness be caught at insert
  time by the unique index directly.
- The sentinel (`§`) and delimiter (`#`) in the composite must not be able
  to appear in real fragment values — worth double-checking against your
  actual data before reusing this in production.
- `idle_in_transaction_session_timeout` isn't set here; add it at the role
  level in real deployments as a backstop against a stuck advisory lock from
  a connection that never rolls back.
