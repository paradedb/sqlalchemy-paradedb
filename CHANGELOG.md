# Changelog

All notable changes to this project will be documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.23.0] - 2026-12-29

### Added

- Combine search predicates with `pdb.dismax` and an optional tie breaker.
- Index JSON fields with ordered `pdb.json_dynamic` rules.

## [0.22.0] - 2026-12-20

### Added

- Inspect a query plan without running the query with `paradedb_explain(session, stmt)`.

## [0.21.0] - 2026-12-20

### Added

- Read the creation time of an index with `paradedb_index_created_at`. Older indexes may return a null timestamp.
- Match a set of numeric values with `search.term_set`.

### Fixed

- Avoid rebuilding unchanged indexes on expressions such as `lower(description)` during Alembic autogeneration.

## [0.20.0] - 2026-12-15

### Changed

- **Breaking:** Require ParadeDB / pg_search 0.28.1 or newer.
- `paradedb_vector_info`, `paradedb_vector_config` and `paradedb_vector_estimator_info` call the `pdb` functions in place of the `paradedb` ones, which ParadeDB has deprecated.

### Fixed

- Return scalar distances when selecting vector expressions.
- Preserve tokenizer literals and significant identifier quotes when Alembic compares index definitions.

## [0.19.0] - 2026-12-08

### Removed

- **Breaking:** Drop support for indexes using the legacy `bm25` access method. SQLAlchemy index recognition and Alembic autogenerate now recognize only the `paradedb` access method.

## [0.18.0] - 2026-12-08

### Added

- Support for PostgreSQL 19.
- Support for native `pdb.vector` columns alongside existing pgvector columns.
- Support for proximity exclusion with `pdb.prox_not`.
- Synonym expansion diagnostics for inspecting tokens and their alternatives.

### Changed

- **Breaking:** Require ParadeDB / pg_search 0.28.0 or newer.
- The pgvector extension is now optional.
- **Breaking:** `Vector` now uses `pdb.vector`. Use `PgVector` to keep mapping an existing pgvector column.

## [0.17.0] - 2026-11-21

### Changed

- **Breaking:** Require SQLAlchemy 2.1 or newer.

## [0.16.0] - 2026-11-21

### Added

- Add support for Python 3.15 with SQLAlchemy 2.1.

### Changed

- **Breaking:** Require Python 3.11 or newer. Python 3.10 has reached end of life.

## [0.15.0] - 2026-11-19

### Added

- Synonym search using `search.expand`, which builds the `pdb.expand` subquery for `search.match_any`, `search.match_all`, `search.phrase` and `search.parse`.
- `pdb.explain_score`, which explains the BM25 score of a row.

### Changed

- **Breaking:** Require ParadeDB 0.27.0 or newer.
- **Breaking:** Rename the `VectorIndexOptions` option `max_leaf_size` to `target_leaf_size` and replace `vector_fields` with `quantization` for ParadeDB 0.27.0.

## [0.14.0] - 2026-11-16

### Fixed

- Fix literal percent handling in queries, index definitions, and Alembic migrations.

## [0.13.0] - 2026-10-16

### Added

- Cross-group facets using `pdb.combine_agg(pdb.agg(...)).over()`.

### Changed

- **Breaking:** Require ParadeDB 0.26.2 or newer.

## [0.12.0] - 2026-10-07

### Added

- Index partitioning, target segment count, and vector quantization configuration.
- Vector storage, configuration, and estimator diagnostics, plus aggregation visibility modes.
- Snippet-position pagination with `limit` and `offset`.
- Index layer sizes, background layer sizes, and mutable segment row limits.
- Index search tokenizer configuration.

### Changed

- **Breaking:** Rename the facet query helpers’ `key_field` argument to `field`; it selects the column for the match-all predicate.

- **Breaking:** Remove key-field metadata from index reflection and Alembic migration helpers. Require ParadeDB 0.26.0 or newer; generated migrations no longer emit a designated key.
- **Breaking:** Update vector index build options to `training_sample_ratio` and `max_leaf_size` for ParadeDB 0.26.0 and remove the obsolete cluster replication option.

## [0.11.0] - 2026-08-13

### Changed

- **Breaking:** `search.match_all`, `search.match_any`, `search.term`, and `search.phrase` now accept one search value without modifier keyword arguments. Pass pre-tokenized terms as a sequence and wrap values with modifier functions, for example `search.match_all(field, ["running", "shoes"])` or `search.match_any(field, search.boost(search.fuzzy("shose", 1), 2))`. To tune query-builder functions such as `search.regex` and `search.proximity`, wrap the resulting expression with `search.boost` or `search.constant`.

## [0.10.0] - 2026-08-04

### Added

- Support for the vector index build options `centroid_ratio`, `training_samples_per_centroid`, and `cluster_replication` (pg_search 0.25.0+). Construct a validated `paradedb.VectorIndexOptions` and unpack it into `postgresql_with` alongside `key_field` (raw dict entries also work), and in Alembic pass either form to the new `with_options` parameter of `op.create_paradedb_index`/`op.drop_paradedb_index`. Autogenerate emits and round-trips the options, and reflection compares real-valued options tolerantly so existing indexes don't churn.

## [0.9.0] - 2026-08-04

### Added

- Native vector search support: a `Vector(n)` column type, `VectorField` for declaring pgvector columns with a distance metric (`l2`, `cosine`, `ip`) inside ParadeDB indexes, and `vector.l2_distance` / `vector.cosine_distance` / `vector.inner_product` query expressions for Top-K ordering. Alembic autogenerate round-trips ParadeDB indexes containing vector opclasses without churn.

### Changed

- **Breaking:** the bm25-named API has been renamed to paradedb, and indexes always use the `paradedb` index access method (requires pg_search 0.25.0+). `BM25Field` is now `ParadeDBField`, `validate_bm25_index` is now `validate_paradedb_index`, the Alembic operations `op.create_bm25_index`/`op.drop_bm25_index`/`op.reindex_bm25` are now `op.create_paradedb_index`/`op.drop_paradedb_index`/`op.reindex_paradedb` (with operation classes `CreateParadeDBIndexOp`/`DropParadeDBIndexOp`/`ReindexParadeDBOp`), and the errors `BM25ValidationError`/`InvalidBM25FieldError` are now `ParadeDBValidationError`/`InvalidParadeDBFieldError`. `Index(postgresql_using="paradedb")` is the only recognized access method; index DDL always emits `USING paradedb`. Existing migrations that call the bm25-named operations must be updated to the paradedb names.

## [0.8.0] - 2026-07-14

### Changed

- Documentation and copy.

## [0.7.0] - 2026-06-12

### Removed

- **BREAKING**: The `document_ids` parameter from `more_like_this` was removed. To replicate the same behavior, combine multiple single-id more like this queries with `or`.

## [0.6.0] - 2026-04-21

### Changed

- **BREAKING**: Streamlined the index creation tokenizer API and introduced it to the query interface.

## [0.5.0] - 2026-04-16

### Added

- Added support for passing tokenizer params in query functions.

## [0.4.0] - 2026-04-13

### Added

- Added support for passing functions into queries such as `search.term(Table1.field1, func.trim(keyword))`.

## [0.3.0] - 2026-04-07

### Fixed

- Fixed support for auto-generating migrations using Alembic.

## [0.2.0] - 2026-04-01

### Added

- The ability to pass `StrEnum`s as parameters into queries.

## [0.1.0] - 2026-03-25

### Added

- Full BM25 search/query helper set with advanced operators.
- Facet and aggregation builders plus rows+facets helper.
- Alembic custom operations and autogenerate render hooks.
- Centralized validation helpers and expanded runtime guard errors.
- Unit/integration suites for indexing, querying, facets, and migrations.
- CI workflow for lint, typing, unit, and integration checks.
- Example scripts for quickstart, facets, autocomplete, MLT, hybrid RRF, and RAG retrieval.

[0.23.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.22.0...v0.23.0
[0.22.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.21.0...v0.22.0
[0.21.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.20.0...v0.21.0
[0.20.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.19.0...v0.20.0
[0.19.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.18.0...v0.19.0
[0.18.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.17.0...v0.18.0
[0.17.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.16.0...v0.17.0
[0.16.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.14.0...v0.15.0
[0.14.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/paradedb/sqlalchemy-paradedb/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.12.0
[0.11.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.11.0
[0.10.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.10.0
[0.9.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.9.0
[0.8.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.8.0
[0.7.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.7.0
[0.6.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.6.0
[0.5.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.5.0
[0.4.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.4.0
[0.3.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.3.0
[0.2.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.2.0
[0.1.0]: https://github.com/paradedb/sqlalchemy-paradedb/releases/tag/v0.1.0
