# Changelog

## [7.5.0](https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.4.3...7.5.0) (2026-12-18)


### Features

* allow passing extra asyncpg pool kwargs to connect_to_db ([#468](https://github.com/stac-utils/stac-fastapi-pgstac/issues/468)) ([ca6e418](https://github.com/stac-utils/stac-fastapi-pgstac/commit/ca6e418e51f0c17c288faf6e571caf08acb4c34f))


### Bug Fixes

* **catalogs:** no double slash in the landing page catalogs link ([#506](https://github.com/stac-utils/stac-fastapi-pgstac/issues/506)) ([3461d7e](https://github.com/stac-utils/stac-fastapi-pgstac/commit/3461d7ee97c53307f5ab54da65c827ab266a4766))
* **catalogs:** reject parent_ids on global write routes ([#484](https://github.com/stac-utils/stac-fastapi-pgstac/issues/484)) ([#497](https://github.com/stac-utils/stac-fastapi-pgstac/issues/497)) ([c53d69b](https://github.com/stac-utils/stac-fastapi-pgstac/commit/c53d69b91d692da7ef10a110e6544b0313b0f118))
* **catalogs:** scope and deduplicate items page links ([#502](https://github.com/stac-utils/stac-fastapi-pgstac/issues/502)) ([6024daf](https://github.com/stac-utils/stac-fastapi-pgstac/commit/6024daf50ad9684c632217098c38272c13f24e10))
* **catalogs:** serialize parent_ids mutations under an advisory lock ([#488](https://github.com/stac-utils/stac-fastapi-pgstac/issues/488)) ([#500](https://github.com/stac-utils/stac-fastapi-pgstac/issues/500)) ([5158467](https://github.com/stac-utils/stac-fastapi-pgstac/commit/5158467c458d03d327ceaf464f6d41e70b3cbb18))
* **catalogs:** unlink children when deleting a catalog ([#494](https://github.com/stac-utils/stac-fastapi-pgstac/issues/494)) ([0a61faf](https://github.com/stac-utils/stac-fastapi-pgstac/commit/0a61faf52a7b4c77d3eaa499bc453fcee3aef641))
* validate the merged document in PATCH /collections/{id} ([#482](https://github.com/stac-utils/stac-fastapi-pgstac/issues/482)) ([#501](https://github.com/stac-utils/stac-fastapi-pgstac/issues/501)) ([0e5d32b](https://github.com/stac-utils/stac-fastapi-pgstac/commit/0e5d32bb892839e334eac6f4e54a594fa30fbceb))


### Performance Improvements

* **catalogs:** read only ids for a catalog's child links ([#507](https://github.com/stac-utils/stac-fastapi-pgstac/issues/507)) ([13f5079](https://github.com/stac-utils/stac-fastapi-pgstac/commit/13f507909ba770aec2d0c6f791262320cb22ee83))

## [7.4.3](https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.4.2...7.4.3) (2026-12-14)


### Bug Fixes

* **catalogs:** enforce catalog scope on item routes and collection PUT ([#489](https://github.com/stac-utils/stac-fastapi-pgstac/issues/489)) ([9411540](https://github.com/stac-utils/stac-fastapi-pgstac/commit/9411540b38934249ab3b843402bc0dff26efb207))
* **catalogs:** page through a catalog's collection items ([#479](https://github.com/stac-utils/stac-fastapi-pgstac/issues/479)) ([35dcfda](https://github.com/stac-utils/stac-fastapi-pgstac/commit/35dcfda4d81818450ed5bdcd96c478ad02b849d9))
* **transactions:** validate collection IDs and extensions on PUT and PATCH ([#480](https://github.com/stac-utils/stac-fastapi-pgstac/issues/480)) ([dd27e56](https://github.com/stac-utils/stac-fastapi-pgstac/commit/dd27e5671eacb282dae1ce32f9ad6e09dfe5e954))

## [7.4.2](https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.4.1...7.4.2) (2026-12-14)


### Bug Fixes

* **catalogs:** keep a catalog's stored queryables link ([#478](https://github.com/stac-utils/stac-fastapi-pgstac/issues/478)) ([3eec2b5](https://github.com/stac-utils/stac-fastapi-pgstac/commit/3eec2b5a454255e82eac3efbc381c4e654c919a2))
* **deps:** upgrade vulnerable opentelemetry-api, soupsieve, and tornado ([#481](https://github.com/stac-utils/stac-fastapi-pgstac/issues/481)) ([b06508f](https://github.com/stac-utils/stac-fastapi-pgstac/commit/b06508f289fec481ab820fc4656f15b2a2404c17))

## [7.4.1](https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.4.0...7.4.1) (2026-12-13)


### Bug Fixes

* **catalogs:** keep stored links and generate scoped links in every catalog-scoped response ([#474](https://github.com/stac-utils/stac-fastapi-pgstac/issues/474)) ([32a3464](https://github.com/stac-utils/stac-fastapi-pgstac/commit/32a34641a8b11fb6dc69aa39047cb566c352cb8f))
* **docker:** harden Dockerfile and Dockerfile.tests ([#470](https://github.com/stac-utils/stac-fastapi-pgstac/issues/470)) ([2251539](https://github.com/stac-utils/stac-fastapi-pgstac/commit/22515390a775d5306dd34d3f959a94060f2e9b33))

## [7.4.0](https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.3.0...7.4.0) (2026-11-24)


### Features

* catalogs scoped search ([#463](https://github.com/stac-utils/stac-fastapi-pgstac/issues/463)) ([6d7ce5c](https://github.com/stac-utils/stac-fastapi-pgstac/commit/6d7ce5c2fe806f82ac9874b48a6f2103601492ea))

## [7.3.0](https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.2.2...7.3.0) (2026-11-19)


### Features

* upgrade catalogs extension to 1.1.0 ([#458](https://github.com/stac-utils/stac-fastapi-pgstac/issues/458)) ([b6617c4](https://github.com/stac-utils/stac-fastapi-pgstac/commit/b6617c455cfe4b3a0bceb120857a240b72448592))

## [7.2.2](https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.2.1...7.2.2) (2026-11-12)


### Bug Fixes

* **docker:** remove pip from the runtime image ([#449](https://github.com/stac-utils/stac-fastapi-pgstac/issues/449)) ([ebd74b6](https://github.com/stac-utils/stac-fastapi-pgstac/commit/ebd74b6656d03849f3364c53501d432dbbdd64c7))

## [7.2.1] - 2026-01-02

### Fixed

- Advertise the CQL2 conformance classes supported by pgstac (`advanced-comparison-operators`, `case-insensitive-comparison`, `accent-insensitive-comparison` and `property-property`) in `conformsTo`, so clients such as STAC Browser can discover them. ([#442](https://github.com/stac-utils/stac-fastapi-pgstac/pull/442))

## [7.2.0] - 2026-10-26

### Changed

- Support stac-fastapi-catalogs-extension 1.0.0: add the required `parent` link to `/catalogs/{catalog_id}/children`, pass collection-search parameters through `/catalogs/{catalog_id}/collections`, and update catalogs conformance URIs to v1.0.0. **breaking change** for the `catalogs` extra
- Support the `type` parameter on `/catalogs/{catalog_id}/children` to return only Catalogs or only Collections, as advertised by the Children `type-filter` conformance class.

### Fixed

- Return `400` instead of `500` for a malformed or non-boolean CQL2 `filter` on `GET /search`, `GET /collections`, `GET /collections/{collection_id}/items` and `GET /catalogs/{catalog_id}/collections`.

## [7.1.0] - 2026-10-06

### Changed

- Support pgstac 0.10: API hydration uses the per-item base item pgstac returns as `pgstac:base_item`. `pgstac:base_item` is now a reserved key, dropped from submitted items. Supported pgstac is `>=0.9.2,<0.11`. ([#433](https://github.com/stac-utils/stac-fastapi-pgstac/pull/433))
- Test against pgstac 0.9.12 and 0.10.0 (dev-only pypgstac pin `>=0.10,<0.11`). ([#433](https://github.com/stac-utils/stac-fastapi-pgstac/pull/433))

### Fixed

- Collection search `previous` links drop `offset=0`, like `next` links. ([#433](https://github.com/stac-utils/stac-fastapi-pgstac/pull/433))
- Docs badge in the README points at the `deploy_mkdocs.yml` workflow. ([#434](https://github.com/stac-utils/stac-fastapi-pgstac/pull/434))

## [7.0.0] - 2026-09-15

### Added

- `ENABLE_METRICS` setting to expose an optional Prometheus metrics endpoint at `/_mgmt/metrics`, backed by `stac-fastapi-api`'s `add_metrics` support ([#958](https://github.com/stac-utils/stac-fastapi/pull/958)). Requires the new `metrics` optional extra (`pip install "stac-fastapi-pgstac[metrics]"`).  ([#423](https://github.com/stac-utils/stac-fastapi-pgstac/pull/423))

### Changed 

- Update stac-fastapi-* requirements to `>=7.0,<8.0` ([#419](https://github.com/stac-utils/stac-fastapi-pgstac/pull/419))
- Remove deprecated `POSTGRES_*` environment variable support from `PostgresSettings`.
- Remove deprecated `host_reader` and `host_writer` attributes from `PostgresSettings`.
- Removed `shapely` from dev dependencies
- Update Dockerfile to use `uv.lock` file for dependency management

## [6.4.1] - 2026-09-15

### Fixed

- Fix `GET /collections` returning a 500 error when the `query` parameter is used: the injected `type = Collection` constraint is now merged into whichever of `query`/`filter` the client supplied, since pgstac rejects a `query` + `filter` payload ([#427](https://github.com/stac-utils/stac-fastapi-pgstac/pull/427)) [backport from 7.0]
- Return `400` instead of a pgstac error when `query` and `filter` are used together in `GET /collections` requests ([#427](https://github.com/stac-utils/stac-fastapi-pgstac/pull/427)) [backport from 7.0]

## [6.4.0] - 2026-09-04

### Added

- add tests for new `app.instantiate_api` function ([#381](https://github.com/stac-utils/stac-fastapi-pgstac/pull/381))

### Fixed

- Fix multi-platform Docker builds by adding QEMU emulation and correcting workflow_dispatch trigger ([#337](https://github.com/stac-utils/stac-fastapi-pgstac/pull/337))

### Changed 

- Refactored application initialization to completely eliminate global state and natively support the Uvicorn `--factory` pattern. Replaced the global `app` variable with a `create_app()` factory wrapper in `app.py`, ensuring pristine memory isolation per worker and preventing unintended import side-effects. Additionally, updated the test suite to use the new factory pattern (eliminating shadow implementations) and fixed `httpx` async client compatibility. ([#405](https://github.com/stac-utils/stac-fastapi-pgstac/pull/405))
- Update stac-fastapi-* requirements to `>=6.4,<7.0`
- Sort conformance class version to v1.1.0 instead of v1.0.0
- Update sort extension to use new conformance classes in app.py for search, collection search, and item search endpoints ([#404](https://github.com/stac-utils/stac-fastapi-pgstac/pull/404))
- introduce `app.instantiate_api` function to make API customisation easier ([#381](https://github.com/stac-utils/stac-fastapi-pgstac/pull/381))
- Updated Dockerfile CMD to use the new `create_app` factory function with `--factory` flag for Uvicorn compatibility ([#406](https://github.com/stac-utils/stac-fastapi-pgstac/pull/406))
- Changed output from `string` to `dict` object (`BulkTransaction`) for bulk transaction `bulk_item_insert` methods ([#419](https://github.com/stac-utils/stac-fastapi-pgstac/pull/419))
- Removed `app_host`, `app_port`, and `reload` attributes from `ApiSettings`. Use uvicorn command-line arguments or environment variables to configure these instead ([#419](https://github.com/stac-utils/stac-fastapi-pgstac/pull/419))
- Removed deprecated `stac_fastapi.extensions.third_party` namespace. Import `BulkTransactionExtension` directly from `stac_fastapi.extensions` instead ([#419](https://github.com/stac-utils/stac-fastapi-pgstac/pull/419))

### Removed

- Removed deprecated `SortConformanceClasses` enum aliases (`COLLECTIONS`, `ITEMS`, `SEARCH`). Use `COLLECTION_SEARCH_SORT`, `FEATURES_SORT`, and `ITEM_SEARCH_SORT` instead

## [6.3.1] - 2026-06-24

### Fixed

- Make catalogs extension imports conditional to allow running app without the optional `[catalogs]` extra ([#396](https://github.com/stac-utils/stac-fastapi-pgstac/pull/396))

### Removed

- Removed optional catalogs imports from extensions init ([#396](https://github.com/stac-utils/stac-fastapi-pgstac/pull/396))

## [6.3.0] - 2026-06-23

### Changed

- remove pgstac 0.8.6 in tests and update documentation ([#354](https://github.com/stac-utils/stac-fastapi-pgstac/pull/354))
- simplify `extensions.query.Operator` class, by removing unused `operator` method and unncessary dependencies ([#364](https://github.com/stac-utils/stac-fastapi-pgstac/pull/364))
- handle `ENABLE_TRANSACTIONS_EXTENSIONS`, `ENABLED_EXTENSIONS` and `UVICORN_ROOT_PATH` environment configuration variables via the `config.Settings` class ([#368](https://github.com/stac-utils/stac-fastapi-pgstac/pull/368))
- Refactor Docker Compose files and Makefile for better organization and modularity. ([#379](https://github.com/stac-utils/stac-fastapi-pgstac/pull/379))

### Added

- implement `neq` query operator ([#364](https://github.com/stac-utils/stac-fastapi-pgstac/pull/364))
- add api test for `neq` query operator ([#364](https://github.com/stac-utils/stac-fastapi-pgstac/pull/364))
- Multi-Tenant Catalogs Extension: Integrated optional `stac-fastapi-catalogs-extension` to support native DAG (Directed Acyclic Graph) traversal of Catalogs and Collections. Enabled via `ENABLE_CATALOGS_EXTENSION` environment variable ([#366](https://github.com/stac-utils/stac-fastapi-pgstac/pull/366))
- Added `HIDE_ALTERNATE_PARENTS` environment variable (default `False`) to suppress `rel="related"` and `rel="duplicate"` links for alternate parents in poly-hierarchy. Useful for multi-tenant deployments to prevent information leakage about other tenants. When enabled, only the contextual `rel="parent"` link is advertised. Requires `ENABLE_CATALOGS_EXTENSION=true`. ([#387](https://github.com/stac-utils/stac-fastapi-pgstac/pull/387))
- Added `rel="duplicate"` links for scoped collection endpoints (`/catalogs/{catalogId}/collections/{collectionId}`) to expose alternative scoped paths where collections can be accessed through other parent catalogs in poly-hierarchy. ([#387](https://github.com/stac-utils/stac-fastapi-pgstac/pull/387))

### Fixed

- preprocess `fields` to give the `include` set precendence over the `exclude` set ([#370](https://github.com/stac-utils/stac-fastapi-pgstac/pull/370))
- Fix route extraction in router tests to handle FastAPI >= 0.137.0 `_IncludedRouter` wrappers with `original_router` and `include_context` attributes ([#389](https://github.com/stac-utils/stac-fastapi-pgstac/pull/389))
- Fixed extensions import paths changed in stac-fastapi v6.3.0 ([#392](https://github.com/stac-utils/stac-fastapi-pgstac/pull/392))

### Updated

- Update stac-fastapi-catalogs-extension to v0.4.0 ([#387](https://github.com/stac-utils/stac-fastapi-pgstac/pull/387))
- Transitioned Dockerfile.tests to use uv sync for strict lockfile adherence in local development. ([#390](https://github.com/stac-utils/stac-fastapi-pgstac/pull/390))
- Updated stac-fastapi dependencies to >= v6.3.0 ([#392](https://github.com/stac-utils/stac-fastapi-pgstac/pull/392))

## [6.2.2] - 2026-01-09

### Fixed

- use `CORSMiddleware` from starlette instead of the one from stac-fastapi to avoid breaking changes

## [6.2.1] - 2026-01-23

### Fixed

- Set default values for deprecated `postgres_*` settings to `None` ([#343](https://github.com/stac-utils/stac-fastapi-pgstac/pull/343))

## [6.2.0] - 2026-01-15

### Fixed

- update type hints for python 3.11

### Removed

- support for python 3.9 and 3.10

## [6.1.5] - 2025-12-12

### Fixed

- Update pydantic and pydantic-settings versions requirements
- Improve type hints

## [6.1.4] - 2025-12-08

### Fixed

- remove uvicorn from dependencies

## [6.1.3] - 2025-12-06

### Fixed

- avoid pydantic validation for `/collections` response when using `fields` extension ([#326](https://github.com/stac-utils/stac-fastapi-pgstac/pull/326))
- Close readpool only if it exists ([#331](https://github.com/stac-utils/stac-fastapi-pgstac/pull/331))

## [6.1.2] - 2025-11-24

### Changed

- remove pygstac dependency
- refactor tests fixtures to test multiple version of PgSTAC

## [6.1.1] - 2025-11-20

### Fixed

- Parsing of `CORS_ORIGINS`, `CORS_HEADERS`, and `CORS_METHODS` from environment variables ([#313](https://github.com/stac-utils/stac-fastapi-pgstac/pull/313))

### Changed

- Docker container runs as non-root user

## [6.1.0] - 2025-11-03

### Changed

- update `pypgstac` version requirement to `>=0.9,<0.10`
- switch to pyproject.toml for package metadata
- use `uv` for project managment
- add python 3.14 support

### Added

- lower bounds for `hydraters` requirements
- `EXCLUDE_HYDRATE_MARKERS=TRUE/FALSE` (defaults to `TRUE`) to exclude `𒍟※` markers returned by PgSTAC
- python `3.13` and `3.14` support

### removed

- aws lambda handler in `app.py`

## [6.0.2] - 2025-10-03

- add `CORS_ORIGIN_REGEX` settings ([#298](https://github.com/stac-utils/stac-fastapi-pgstac/pull/298))

## [6.0.1] - 2025-09-30

- fix: ignore 'rel:items' entries when generating links ([#294](https://github.com/stac-utils/stac-fastapi-pgstac/pull/294))

## [6.0.0] - 2025-08-08

### Fixed

- fix root-path handling when setting via env var or on app instance
- Allow `q` parameter to be a `str` not a `list[str]` for Advanced Free-Text extension
- do not `unquote` parameters for next/prev links

### Changed

- rename `POSTGRES_HOST_READER` to `PGHOST` in config **breaking change**
- rename `POSTGRES_USER` to `PGUSER` in config **breaking change**
- rename `POSTGRES_PASS` to `PGPASSWORD` in config **breaking change**
- rename `POSTGRES_PORT` to `PGPORT` in config **breaking change**
- rename `POSTGRES_DBNAME` to `PGDATABASE` in config **breaking change**

  ```python
  from stac_fastapi.pgstac.config import PostgresSettings

  # before
  settings = PostgresSettings(
      postgres_user="user",
      postgres_pass="password",
      postgres_host_reader="0.0.0.0",
      postgres_host_writer="0.0.0.0",
      postgres_port=1111,
      postgres_dbname="pgstac",
  )

  # now
  settings = PostgresSettings(
      pguser="user",
      pgpassword="password",
      pghost="0.0.0.0",
      pgport=1111,
      pgdatabase="pgstac",
  )
  ```

- rename `reader_connection_string` to `connection_string` in `PostgresSettings` class **breaking change**
- add `ENABLE_TRANSACTIONS_EXTENSIONS` env variable to enable `transaction` extensions
- disable transaction and bulk_transactions extensions by default **breaking change**
- update `stac-fastapi-*` version requirements to `>=5.2,<6.0`
- add pgstac health-check in `/_mgmt/health`
- switch from using `pygeofilter` to `cql2`
- publish arm64 Docker images

### Added

- add `validate_extensions` setting that enables validation of `stac_extensions` from submitted STAC objects
  using the `stac_pydantic.extensions.validate_extensions` utility. Applicable only when `TransactionExtension`
  is active.
- add `validation` extra requirement to install dependencies of `stac_pydantic` required for extension validation
- add `write_connection_pool` option in `stac_fastapi.pgstac.db.connect_to_db` function
- add `write_postgres_settings` option in `stac_fastapi.pgstac.db.connect_to_db` function to set specific settings for the `writer` DB connection pool
- add specific error message when trying to create `Item` with null geometry (not supported by PgSTAC)
- add support for Patch in transactions extension
- CORS authentication setting

### removed

- `stac_fastapi.pgstac.db.DB` class
- `POSTGRES_HOST_WRITER` in config
- `writer_connection_string` in `PostgresSettings` class
- `testing_connection_string` in `PostgresSettings` class

## [5.0.3] - 2025-07-23

### Fixed

- fix root-path handling when setting via env var or on app instance ([#270](https://github.com/stac-utils/stac-fastapi-pgstac/pull/270))

## [5.0.2] - 2025-04-07

### Fixed

- fix root-path handling when setting in uvicorn command
- reduce `db_min_conn_size` to `1` to avoid creating too many db connections when starting the application

## [5.0.1] - 2025-03-27

### Fixed

- fix media type for `self` links in `/search` responses

## [5.0.0] - 2025-03-10

### Changed

- move Postgres settings into separate `PostgresSettings` class and defer loading until connecting to database ([#209](https://github.com/stac-utils/stac-fastapi-pgstac/pull/209))
- update `stac-fastapi-*` version requirements to `>=5.1,<6.0`

## [4.0.3] - 2025-03-10

### Fixed

- fix links when app is mounted behind proxy or has router-prefix ([#195](https://github.com/stac-utils/stac-fastapi-pgstac/pull/195))

## [4.0.2] - 2025-02-18

### Fixed

- use Relation's `value` for `POST` prev/next links
- return `JSONResponse` directly from `/items` endpoint when `fields` parameter is pass and avoid Pydantic validation

### Changed

- avoid re-use of internal `CoreCrudClient.post_search` in `CoreCrudClient.get_search` method to allow customization

## [4.0.1] - 2025-02-06

### Added

- add `numberReturned` and `numberMatched` in `/collections` response

## [4.0.0] - 2025-02-03

### Changed

- remove `python 3.8` support
- update `stac-fastapi-*` requirement to `~=5.0`
- keep `/search` and `/collections` extensions separate ([#158](https://github.com/stac-utils/stac-fastapi-pgstac/pull/158))
- update `pypgstac` requirement to `>=0.8,<0.10`
- set `pypgstac==0.9.*` for test requirements
- renamed `post_request_model` attribute to `pgstac_search_model` in `CoreCrudClient` class
- changed `datetime` input type to `string` in GET endpoint methods
- renamed `filter` to `filter_expr` input attributes in GET endpoint methods
- delete `utils.format_datetime_range` function

### Fixed

- handle `next` and `prev` tokens now returned as links from pgstac>=0.9.0 (author @zstatmanweil, <https://github.com/stac-utils/stac-fastapi-pgstac/pull/140>)
- fix Docker compose file, so example data can be loaded into database (author @zstatmanweil, <https://github.com/stac-utils/stac-fastapi-pgstac/pull/142>)
- fix `filter` extension implementation in `CoreCrudClient`

### Added

- add [collection search extension](https://github.com/stac-api-extensions/collection-search) support ([#139](https://github.com/stac-utils/stac-fastapi-pgstac/pull/139))
- add [free-text extension](https://github.com/stac-api-extensions/freetext-search) to collection search extensions ([#162](https://github.com/stac-utils/stac-fastapi-pgstac/pull/162))
- add [filter extension](https://github.com/stac-api-extensions/filter) support to Item Collection endpoint
- add [sort extension](https://github.com/stac-api-extensions/sort) support to Item Collection endpoint ([#192](https://github.com/stac-utils/stac-fastapi-pgstac/pull/192))
- add [query extension](https://github.com/stac-api-extensions/query) support to Item Collection endpoint ([#162](https://github.com/stac-utils/stac-fastapi-pgstac/pull/192))
- add [fields extension](https://github.com/stac-api-extensions/fields) support to Item Collection endpoint ([#162](https://github.com/stac-utils/stac-fastapi-pgstac/pull/192))

## [3.0.1] - 2024-11-14

- Enable runtime `CORS` configuration using environment variables (`CORS_ORIGINS="https://...,https://..."`, `CORS_METHODS="PUT,OPTIONS"`) (<https://github.com/stac-utils/stac-fastapi-pgstac/pull/168>)

## [3.0.0] - 2024-08-02

- Enable filter extension for `GET /items` requests and add `Queryables` links in `/collections` and `/collections/{collection_id}` responses ([#89](https://github.com/stac-utils/stac-fastapi-pgstac/pull/89))
- Allow to omit `collection` in bulk item insertions. Same identifier checks as with single insertions ([#113](https://github.com/stac-utils/stac-fastapi-pgstac/pull/113))
- Set `stac-fastapi-*` requirements to **~=3.0**

## 3.0.0a4 - 2024-07-10

- Update stac-fastapi libraries to `~=3.0.0b2`

## 3.0.0a3 - 2024-07-01

- Use `quote_plus` instead of `quote` to encode database's password ([#122](https://github.com/stac-utils/stac-fastapi-pgstac/pull/122))
- Update stac-fastapi libraries to `~=3.0.0a4`

## 3.0.0a2 - 2024-06-18

- Update stac-fastapi libraries to `~=3.0.0a3`
- make sure the application can work without any extension

## 3.0.0a1 - 2024-05-22

- Update stac-fastapi libraries to `~=3.0.0a1`
- Update stac-pydantic dependency to `==3.1.*`

## 3.0.0a0 - 2024-05-10

### Changed

- Update stac-fastapi libraries to v3.0.0a0 ([#108](https://github.com/stac-utils/stac-fastapi-pgstac/pull/108))
- Update pgstac version to `0.8.x`

## [2.5.0] - 2024-04-25

### Changed

- Updated stac-fastapi libraries to v2.5.5 ([#101](https://github.com/stac-utils/stac-fastapi-pgstac/pull/101))

### Added

- Ability to configure the database runtime parameters ([#92](https://github.com/stac-utils/stac-fastapi-pgstac/pull/92))

## [2.4.11] - 2023-12-01

### Changed

- Add `method` parameter to Bulk Transactions requests in order to support upserting bulk data ([#64](https://github.com/stac-utils/stac-fastapi-pgstac/pull/64))

## [2.4.10] - 2023-08-18

### Fixed

- Added back the `CMD` to the Dockerfile that was dropped during the repo split ([#52](https://github.com/stac-utils/stac-fastapi-pgstac/pull/52))

## [2.4.9] - 2023-06-21

### Fixed

- Pass `request` by name when calling endpoints from other endpoints ([#44](https://github.com/stac-utils/stac-fastapi-pgstac/pull/44))

## [2.4.8] - 2023-06-08

### Changed

- Updated **stac-fastapi** to v2.4.8, which updates our STAC API version to v1.0.0 ([#40](https://github.com/stac-utils/stac-fastapi-pgstac/pull/40))

## [2.4.7] - 2023-05-17

### Added

- Support for `ItemCollections` in the transaction extension ([#35](https://github.com/stac-utils/stac-fastapi-pgstac/pull/35))

## [2.4.6] - 2023-05-11

As a part of this release, this repository was extracted from the main
[stac-fastapi](https://github.com/stac-utils/stac-fastapi) repository.

### Added

- Ability to customize the database connection ([#22](https://github.com/stac-utils/stac-fastapi-pgstac/pull/22))
- Ability to add ItemCollections through the Transaction API, with more validation ([#35](https://github.com/stac-utils/stac-fastapi-pgstac/pull/35))

### Changed

- Quieter tests ([#22](https://github.com/stac-utils/stac-fastapi-pgstac/pull/22))

## [2.4.5] - 2023-04-04

### Fixed

- Use `V()` instead of f-strings for pgstac queries ([#554](https://github.com/stac-utils/stac-fastapi/pull/554))

## [2.4.4] - 2023-03-09

### Added

- Nginx service as second docker-compose stack to demonstrate proxy ([#503](https://github.com/stac-utils/stac-fastapi/pull/503))
- Validation checks in CI using [stac-api-validator](https://github.com/stac-utils/stac-api-validator) ([#508](https://github.com/stac-utils/stac-fastapi/pull/508))
- Required links to the sqlalchemy ItemCollection endpoint ([#508](https://github.com/stac-utils/stac-fastapi/pull/508))
- Publication of docker images to GHCR ([#525](https://github.com/stac-utils/stac-fastapi/pull/525))

### Changed

- Updated CI to test against [pgstac v0.6.12](https://github.com/stac-utils/pgstac/releases/tag/v0.6.12) ([#511](https://github.com/stac-utils/stac-fastapi/pull/511))
- Reworked `update_openapi` and added a test for it ([#523](https://github.com/stac-utils/stac-fastapi/pull/523))
- Limit values above 10,000 are now replaced with 10,000 instead of returning a 400 error ([#526](https://github.com/stac-utils/stac-fastapi/pull/526))
- Updated pgstac to v0.7.1 ([#535](https://github.com/stac-utils/stac-fastapi/pull/535))

### Removed

- Incorrect context STAC extension url from the landing page ([#508](https://github.com/stac-utils/stac-fastapi/pull/508))

### Fixed

- Allow url encoded values for `query` in GET requests ([#504](https://github.com/stac-utils/stac-fastapi/pull/504))
- Fix path in `register_update_item` docstring ([#507](https://github.com/stac-utils/stac-fastapi/pull/507))
- `self` link rel for `/collections/{c_id}/items` ([#508](https://github.com/stac-utils/stac-fastapi/pull/508))
- Media type of the item collection endpoint ([#508](https://github.com/stac-utils/stac-fastapi/pull/508))
- Manually exclude non-truthy optional values from sqlalchemy serialization of Collections ([#508](https://github.com/stac-utils/stac-fastapi/pull/508))
- Support `intersects` in GET requests ([#521](https://github.com/stac-utils/stac-fastapi/pull/521))
- Deleting items that had repeated ids in other collections ([#520](https://github.com/stac-utils/stac-fastapi/pull/520))
- 404 for missing collection on /items for sqlalchemy ([#528](https://github.com/stac-utils/stac-fastapi/pull/528))
- Conformance URIs for the filter extension ([#540](https://github.com/stac-utils/stac-fastapi/pull/540))

### Deprecated

- Deprecated `VndOaiResponse` and `config_openapi`, will be removed in v3.0 ([#523](https://github.com/stac-utils/stac-fastapi/pull/523))

## [2.4.3] - 2022-11-25

### Added

- Add the `ENABLED_EXTENSIONS` environment variable determining which extensions are enabled in the pgstac application, all extensions are enabled by default ([#495](https://github.com/stac-utils/stac-fastapi/pull/495))

### Changed

### Removed

### Fixed

## [2.4.2] - 2022-11-25

### Added

- Add support in pgstac backend for /queryables and /collections/{collection_id}/queryables endpoints with functions exposed in pgstac 0.6.8 ([#474](https://github.com/stac-utils/stac-fastapi/pull/474))
- Add `bbox` and `datetime` query parameters to `/collections/{collection_id}/items`. ([#476](https://github.com/stac-utils/stac-fastapi/issues/476), [#380](https://github.com/stac-utils/stac-fastapi/issues/380))
- Update pgstac requirement to 0.6.10
- Add `servers` and `description` to OpenAPI ([#459](https://github.com/stac-utils/stac-fastapi/pull/459))

### Changed

### Removed

- Removed `stac_fastapi.api.routes.create_sync_endpoint` function to reduce code duplication ([#471](https://github.com/stac-utils/stac-fastapi/pull/471))

### Fixed

- Quote password in pgsql strings to accomodate special characters. ([#455](https://github.com/stac-utils/stac-fastapi/issues/455))
- Fix pgstac backend for /queryables endpoint to return 404 for non-existent collections ([#482](https://github.com/stac-utils/stac-fastapi/pull/482))
- `/collection/{collection_id}/items` endpoints now return geojson media type ([#488](https://github.com/stac-utils/stac-fastapi/pull/488))

## [2.4.1] - 2022-08-05

### Added

### Changed

### Removed

### Fixed

- `ciso8601` fails to build in some environments, instead use `pyiso8601` to parse datetimes.

## [2.4.0] - 2022-08-04

### Added

- Add hook to allow adding dependencies to routes. ([#295](https://github.com/stac-utils/stac-fastapi/pull/295))
- Ability to POST an ItemCollection to the collections/{collectionId}/items route. ([#367](https://github.com/stac-utils/stac-fastapi/pull/367))
- Add STAC API - Collections conformance class. ([383](https://github.com/stac-utils/stac-fastapi/pull/383))
- Bulk item inserts for pgstac implementation. ([411](https://github.com/stac-utils/stac-fastapi/pull/411))
- Add APIRouter prefix support for pgstac implementation. ([429](https://github.com/stac-utils/stac-fastapi/pull/429))
- Respect `Forwarded` or `X-Forwarded-*` request headers when building links to better accommodate load balancers and proxies.

### Changed

- Update FastAPI requirement to allow version >=0.73 ([#337](https://github.com/stac-utils/stac-fastapi/pull/337))
- Bump version of PGStac to 0.4.5  ([#346](https://github.com/stac-utils/stac-fastapi/pull/346))
- Add support for PGStac Backend to use PyGeofilter to convert Get Request with cql2-text into cql2-json to send to PGStac backend ([#346](https://github.com/stac-utils/stac-fastapi/pull/346))
- Updated all conformance classes to 1.0.0-rc.1. ([383](https://github.com/stac-utils/stac-fastapi/pull/383))
- Bulk Transactions object Items iterator now returns the Item objects rather than the string IDs of the Item objects
  ([#355](https://github.com/stac-utils/stac-fastapi/issues/355))
- docker-compose now runs uvicorn with hot-reloading enabled
- Bump version of PGStac to 0.6.2 that includes support for hydrating results in the API backed ([#397](https://github.com/stac-utils/stac-fastapi/pull/397))
- Make item geometry and bbox nullable in sqlalchemy backend. ([#398](https://github.com/stac-utils/stac-fastapi/pull/398))
- Transactions Extension update Item endpoint Item is now `/collections/{collection_id}/items/{item_id}` instead of
  `/collections/{collection_id}/items` to align with [STAC API
  spec](https://github.com/radiantearth/stac-api-spec/tree/main/ogcapi-features/extensions/transaction#methods) ([#425](https://github.com/stac-utils/stac-fastapi/pull/425))

### Removed

- Remove the unused `router_middleware` function ([#439](https://github.com/stac-utils/stac-fastapi/pull/439))

### Fixed

- Bumped uvicorn version to 0.17 (from >=0.12, <=0.14) to resolve security vulnerability related to websockets dependency version ([#343](https://github.com/stac-utils/stac-fastapi/pull/343))
- `AttributeError` and/or missing properties when requesting the complete `properties`-field in searches. Added test. ([#339](https://github.com/stac-utils/stac-fastapi/pull/339))
- Fixes issues (and adds tests) for issues caused by regression in pgstac ([#345](https://github.com/stac-utils/stac-fastapi/issues/345)
- Update error response payloads to match the API spec. ([#361](https://github.com/stac-utils/stac-fastapi/pull/361))
- Fixed stray `/` before the `#` in several extension conformance class strings ([383](https://github.com/stac-utils/stac-fastapi/pull/383))
- SQLAlchemy backend bulk item insert now works ([#356](https://github.com/stac-utils/stac-fastapi/issues/356))
- PGStac Backend has stricter implementation of Fields Extension syntax ([#397](https://github.com/stac-utils/stac-fastapi/pull/397))
- `/queryables` endpoint now has type `application/schema+json` instead of `application/json` ([#421](https://github.com/stac-utils/stac-fastapi/pull/421))
- Transactions Extension update Item endpoint validates that the `{collection_id}` path parameter matches the Item `"collection"` property
  from the request body, if present, and falls back to using the path parameter if no `"collection"` property is found in the body
  ([#425](https://github.com/stac-utils/stac-fastapi/pull/425))
- PGStac Backend Transactions endpoints return added Item/Collection instead of Item/Collection from request ([#424](https://github.com/stac-utils/stac-fastapi/pull/424))
- Application no longer breaks on startup when pagination extension is not included ([#444](https://github.com/stac-utils/stac-fastapi/pull/444))

## [2.3.0] - 2022-01-18

### Added

- Add link with rel-type of 'service-doc', pointing to HTML API documentation ([#298](https://github.com/stac-utils/stac-fastapi/pull/298))

### Changed

- Refactor to remove hardcoded search request models. Request models are now dynamically created based on the enabled extensions.
  ([#213](https://github.com/stac-utils/stac-fastapi/pull/213))
- Change example data to use correct `type` for the example Joplin collection ([#314](https://github.com/stac-utils/stac-fastapi/pull/314))
- Changed the geometry type in the Item model from Polygon to Geometry.
- Upgrade pgstac backend to use version 0.4.2 ([#321](https://github.com/stac-utils/stac-fastapi/pull/321))
- STAC 1.0.0-beta.4 conformance classes updated ([#298](https://github.com/stac-utils/stac-fastapi/pull/298))
- Upgrade pgstac backend to use version 0.4.3 ([#326](https://github.com/stac-utils/stac-fastapi/pull/326))

### Removed

- The tiles extension and all tiles links, added for demonstration purposes, have been removed. ([#309](https://github.com/stac-utils/stac-fastapi/pull/309))

### Fixed

- Import error using `importlib.util` ([#325](https://github.com/stac-utils/stac-fastapi/pull/325))
- Add environment variables required by upgraded pgstac container ([#313](https://github.com/stac-utils/stac-fastapi/pull/313))
- Enabled `ContextExtension` by default ([#207](https://github.com/stac-utils/stac-fastapi/issues/207))
- Content-type response headers for the /search endpoint now reflect the geojson response expected in the STAC api spec ([#220](https://github.com/stac-utils/stac-fastapi/issues/220))
- The minimum `limit` value for searches is now 1 ([#296](https://github.com/stac-utils/stac-fastapi/pull/296))
- Links stored with Collections and Items (e.g. license links) are now returned with those STAC objects ([#282](https://github.com/stac-utils/stac-fastapi/pull/282))
- Content-type response headers for the /api endpoint now reflect those expected in the STAC api spec ([#287](https://github.com/stac-utils/stac-fastapi/pull/287))
- Changed type options for datetime in BaseSearchGetRequest ([#318](https://github.com/stac-utils/stac-fastapi/pull/318))
- Expanded on tests to ensure properly testing get and post searches ([#318](https://github.com/stac-utils/stac-fastapi/pull/318))
- Ensure invalid datetimes result in 400s ([#323](https://github.com/stac-utils/stac-fastapi/pull/323))

## [2.2.0] - 2021-10-19

### Added

- Add CQL2 support ([#308](https://github.com/stac-utils/stac-fastapi/pull/308))
- Add ability to override ItemCollectionUri and SearchGetRequest models ([#271](https://github.com/stac-utils/stac-fastapi/pull/271))
- Added `collections` attribute to list of default fields to include, so that we satisfy the STAC API spec, which requires a `collections` attribute to be output when an item is part of a collection ([#276](https://github.com/stac-utils/stac-fastapi/pull/276))

### Changed

- Update pgstac to 0.4.0 ([#308](https://github.com/stac-utils/stac-fastapi/pull/308))
- Update get_item in sqlalchemy backend to allow for querying for items with same ids but in different collections. ([#275](https://github.com/stac-utils/stac-fastapi/pull/275))

## [2.1.1] - 2021-09-23

### Added

- Add `middlewares` option in `stac_fastapi.api.StacApi` to allow custom middleware configuration ([#267](https://github.com/stac-utils/stac-fastapi/pull/267))
- Support non-interval datetime queries on sqlalchemy backend ([#262](https://github.com/stac-utils/stac-fastapi/pull/262))
- Restrict `limit` parameter in sqlalchemy backend to between 1 and 10,000. ([#251](https://github.com/stac-utils/stac-fastapi/pull/251))
- Fix OAS conformance URL ([#263](https://github.com/stac-utils/stac-fastapi/pull/263))
- Links to children collections from the landing pagge always have a title ([#260](https://github.com/stac-utils/stac-fastapi/pull/260))
- Fix collection links in the `all_collections` method in `pgstac` ([#269](https://github.com/stac-utils/stac-fastapi/pull/269))

### Fixed

- Pin FastAPI to 0.67 to avoid issues with rendering OpenAPI documentation ([#246](https://github.com/stac-utils/stac-fastapi/pull/246))
- Add `stac_version` to default search attributes ([#268](https://github.com/stac-utils/stac-fastapi/pull/268))
- pgstac backend specifies collection_id when fetching a single item ([#279](https://github.com/stac-utils/stac-fastapi/pull/270))

## [2.1.0] - 2021-08-26

### Added

- Added filter extension. ([#165](https://github.com/stac-utils/stac-fastapi/pull/165))
- Add Support for CQL JSON to PGStac Backend ([#209](https://github.com/stac-utils/stac-fastapi/pull/209))
- Added item_serializer and item_table to BulkTransactionsClient in sqlalchemy backend ([#210](https://github.com/stac-utils/stac-fastapi/pull/210))
- Enable conformance class configuration ([#214](https://github.com/stac-utils/stac-fastapi/pull/214))
- Add/fix landing page links ([#229](https://github.com/stac-utils/stac-fastapi/pull/229))
- Correct response codes for bad/unusable bboxes ([#235](https://github.com/stac-utils/stac-fastapi/pull/235))
- Add a "method" field for search links ([#236](https://github.com/stac-utils/stac-fastapi/pull/236))
- Add extension schemas to landing ([#237](https://github.com/stac-utils/stac-fastapi/pull/237))

### Removed

- Remove shapely from stac_fastapi.pgstac requirements ([#225](https://github.com/stac-utils/stac-fastapi/pull/225))

### Changed

- Update to STAC API 1.0.0-beta.3 ([#239](https://github.com/stac-utils/stac-fastapi/pull/239))

### Fixed

- Make collection title optional in landing page links ([#198](https://github.com/stac-utils/stac-fastapi/pull/198))
- Preserve relative paths on link generation ([#199](https://github.com/stac-utils/stac-fastapi/pull/199))
- Fix collection endpoint return value to match spec (fixes regression) ([#232](https://github.com/stac-utils/stac-fastapi/pull/232))
- Return empty item collection instead of error when searching ([#233](https://github.com/stac-utils/stac-fastapi/pull/233))
- Correct response codes for bad/unusable bboxes ([#235](https://github.com/stac-utils/stac-fastapi/pull/235))
- Update pgstac to return 400 on invalid date parameter ([#240](https://github.com/stac-utils/stac-fastapi/pull/240))

## [2.0.0] - 2021-07-26

- Refactor stac-fastapi into submodules ([#106](https://github.com/)stac-utils/stac-fastapi/pull/106)
- Add pgstac backend ([#126](https://github.com/stac-utils/stac-fastapi/pull/126))
- Upgrade to stac-pydantic 2.0.0 and stac-spec 1.0.0 ([#181](https://github.com/stac-utils/stac-fastapi/pull/181))

## [1.1.0] - 2021-01-28

- Improve how the library declares API extensions ([#54](https://github.com/stac-utils/arturo-stac-api/pull/54))
- Add postgres bulk transactions client ([#59](https://github.com/stac-utils/arturo-stac-api/pull/59))
- Update TiTiler version ([#61](https://github.com/stac-utils/arturo-stac-api/pull/61))
- Use attrs instead of dataclasses ([#73](https://github.com/stac-utils/arturo-stac-api/pull/73))
- Remove postgres database connection from API layer ([#74](https://github.com/stac-utils/arturo-stac-api/pull/74))
- Fix `pre-commit` config ([#75](https://github.com/stac-utils/arturo-stac-api/pull/75))

## [1.0.0] - 2020-09-28

- First PyPi release!

[7.2.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.1.0..7.2.0>
[7.1.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/7.0.0..7.1.0>
[7.0.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.4.1..7.0.0>
[6.4.1]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.4.0..6.4.1>
[6.4.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.3.1..6.4.0>
[6.3.1]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.3.0..6.3.1>
[6.3.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.2.2..6.3.0>
[6.2.2]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.2.1..6.2.2>
[6.2.1]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.2.0..6.2.1>
[6.2.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.1.5..6.2.0>
[6.1.5]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.1.4..6.1.5>
[6.1.4]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.1.3..6.1.4>
[6.1.3]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.1.2..6.1.3>
[6.1.2]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.1.1..6.1.2>
[6.1.1]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.1.0..6.1.1>
[6.1.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.0.2..6.1.0>
[6.0.2]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.0.1..6.0.2>
[6.0.1]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/6.0.0..6.0.1>
[6.0.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/5.0.3..6.0.0>
[5.0.3]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/5.0.2..5.0.3>
[5.0.2]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/5.0.1..5.0.2>
[5.0.1]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/5.0.0..5.0.1>
[5.0.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/4.0.3..5.0.0>
[4.0.3]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/4.0.2..4.0.3>
[4.0.2]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/4.0.1..4.0.2>
[4.0.1]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/4.0.0..4.0.1>
[4.0.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/3.0.1..4.0.0>
[3.0.1]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/3.0.0..3.0.1>
[3.0.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/2.5.0..3.0.0>
[2.5.0]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/2.4.11..2.5.0>
[2.4.11]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/2.4.10..2.4.11>
[2.4.10]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/2.4.9..2.4.10>
[2.4.9]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/2.4.8..2.4.9>
[2.4.8]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/2.4.7..2.4.8>
[2.4.7]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/2.4.6..2.4.7>
[2.4.6]: <https://github.com/stac-utils/stac-fastapi-pgstac/compare/2.4.5..2.4.6>
[2.4.5]: <https://github.com/stac-utils/stac-fastapi/compare/2.4.4..2.4.5>
[2.4.4]: <https://github.com/stac-utils/stac-fastapi/compare/2.4.3..2.4.4>
[2.4.3]: <https://github.com/stac-utils/stac-fastapi/compare/2.4.2..2.4.3>
[2.4.2]: <https://github.com/stac-utils/stac-fastapi/compare/2.4.1..2.4.2>
[2.4.1]: <https://github.com/stac-utils/stac-fastapi/compare/2.4.0..2.4.1>
[2.4.0]: <https://github.com/stac-utils/stac-fastapi/compare/2.3.0..2.4.0>
[2.3.0]: <https://github.com/stac-utils/stac-fastapi/compare/2.2.0..2.3.0>
[2.2.0]: <https://github.com/stac-utils/stac-fastapi/compare/2.1.1..2.2.0>
[2.1.1]: <https://github.com/stac-utils/stac-fastapi/compare/2.1.0..2.1.1>
[2.1.0]: <https://github.com/stac-utils/stac-fastapi/compare/2.1.0..main>
[2.0.0]: <https://github.com/stac-utils/stac-fastapi/compare/1.1.0..2.0.0>
[1.1.0]: <https://github.com/stac-utils/stac-fastapi/compare/1.0.0..1.1.0>
[1.0.0]: <https://github.com/stac-utils/stac-fastapi/tree/1.0.0>
