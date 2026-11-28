# UNIQUE constraints on node and rel tables

## Syntax

```cypher
-- Composite UNIQUE on rel properties (all pairs of the rel group share one key set)
CREATE CONSTRAINT review_unique IF NOT EXISTS
FOR ()-[r:REVIEWED]-()
REQUIRE (r.userId, r.productId) IS UNIQUE;

-- Single-property UNIQUE (parens optional)
CREATE CONSTRAINT follow_key
FOR ()-[r:FOLLOWS]->()
REQUIRE r.since IS UNIQUE;

-- Edge endpoints: the original (src, colA, dst) ask. Direction arrows are accepted
-- but ignored; exactly one rel type (or one node label) is required.
CREATE CONSTRAINT review_edge_unique
FOR ()-[r:REVIEWED]-()
REQUIRE (r.src, r.userId, r.dst) IS UNIQUE;

-- Node-table UNIQUE
CREATE CONSTRAINT user_email_unique
FOR (u:User)
REQUIRE u.email IS UNIQUE;

SHOW CONSTRAINTS;                   -- also: CALL show_constraints() RETURN *;
DROP CONSTRAINT review_unique IF EXISTS;
```

`src`/`dst` in `REQUIRE` refer to the edge's endpoints — unless the rel table defines a
real property with that name, in which case the property wins (backwards compatible).
Endpoint parts work in any position and mix freely with property parts.

## Semantics

- A UNIQUE constraint enforces that its key parts are jointly distinct across all rows
  of one node table or one rel group (all `(FROM, TO)` pairs share one key set, so
  cross-pair duplicates are caught).
- `NULL` is treated as distinct (SQL standard behavior for unique constraints): any row
  with NULL in a constrained part never conflicts, so multiple `NULL`s are allowed.
- Keys are exact per physical type (raw bytes with length prefixes, `-0.0` normalized
  to `+0.0`); no lossy string form is used, so `0.1` vs `0.1000001`, `['a,b']` vs
  `['a', 'b']`, and struct field-boundary collisions can never false-positive.
- Only native (non-partitioned, non-columnar) tables are supported; foreign and
  partitioned tables are rejected at bind time with a clear error. Rel tables with
  BWD-only storage are rejected too (the engine cannot address that layout through
  the directional table data the scans use).

## Enforcement points

- Single-row writes (`CREATE`, `MERGE ... ON CREATE`) are checked before the row is
  inserted; violations abort with `Unique constraint <name> violated: duplicate key.`
- `COPY FROM` is validated once at the end of the load; a violation aborts the whole
  transaction (the load is discarded, nothing is partially committed).
- `CREATE CONSTRAINT` validates existing data the same way and refuses if duplicates
  already exist (delete/deduplicate first, then create).
- `SET` on a constrained property is rejected at bind time with a clear error
  (`... Try delete and then insert with the new value.`); per-row revalidation on
  update is not implemented yet. `SET r.src` / `SET r.dst` fail as unknown properties.
- `DROP TABLE` drops the table's constraints; `DROP PROPERTY` of a constrained property
  is rejected until the constraint is dropped; `RENAME TABLE/PROPERTY` is reflected in
  `SHOW CONSTRAINTS` and `EXPORT DATABASE` (endpoint references are unaffected).
  `ALTER TABLE ... ADD src/dst` and `RENAME ... TO src/dst` are rejected while an
  endpoint (`r.src`/`r.dst`) constraint exists on the table, so the exported spelling
  can never silently switch from the endpoint to a property.

## On-disk format

Constraints persist in their own catalog set with checkpoint and WAL replay support
(storage version 52; files written by older versions open with an empty set).
As of storage version 54, the ART indexes backing UNIQUE constraints persist alongside
table metadata in `StorageManager` and are read lazily on disk (`ArtPageRangeReader`)
until mutated; v52/v53 databases with existing constraints rebuild their ART indexes
lazily on first write.
`EXPORT DATABASE` re-emits them after tables/indexes; `IMPORT DATABASE` replays them.

## Implementation notes

- Enforcement is **ART-index-backed** (`storage/UniqueConstraintChecker` +
  `ArtPrimaryKeyIndex` with `IndexConstraintType::UNIQUE`): each constraint (for a node
  table or across all `(FROM, TO)` pair tables of a rel group) owns one committed ART
  index in `StorageManager`, overlaid with a transaction-local delta in `LocalStorage`
  for uncommitted inserts, deletes, detach-deletes, bulk `COPY`, and rollback.
- Single-row writes (`CREATE`, `MERGE ... ON CREATE`) and deletes (`DELETE`,
  `DETACH DELETE`) are $O(|key|)$ per constraint without scanning the table.
- `COPY FROM` validates and stages only the newly copied rows into a bulk ART delta
  (swapped into the committed ART in $O(1)$ on commit when the table was empty); any
  violation aborts and rolls back the load without touching the committed ART.
- `CREATE CONSTRAINT` builds the ART in a single pass over visible rows and fails fast
  on the first duplicate.
- NaN handling: identical NaN bit patterns conflict; NaN never equals anything else is
  not distinguished (documented divergence from `Value::operator==`, which is false
  for NaN).
- Concurrent writers (`enableMultiWrites=true`): uncommitted inserts are re-checked
  against the committed ART under the commit publication lock before committed table
  storage is mutated; a second committer with a conflicting key aborts cleanly.
- Only `UNIQUE` is enforced. The catalog entry reserves `KEY` / `NOT NULL` / `CHECK`
  variants for later without changing persistence.
