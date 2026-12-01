<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Google APIs — Sheets, Drive, Calendar, YouTube & Workspace Admin in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-google/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-google/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-google/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-google?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/google/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="License: MIT"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-google</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

A [VGI](https://github.com/query-farm/vgi-python) worker that queries **Google
APIs from DuckDB/SQL**. A discovery-driven core (works against ~any Google REST
API via Google's first-party discovery documents and
[`google-api-python-client`](https://github.com/googleapis/google-api-python-client)),
**curated table adapters** for the high-demand "as SQL" APIs (Sheets, Drive,
Calendar, YouTube), and a **raw escape hatch** for the long tail. One worker,
because the hard part — Google auth — is shared.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/google/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'google' AS google (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-google@v0.5.0 vgi-google-worker'
);

-- Discover the Sheets API's reachable versions via the Discovery Service.
SELECT name, version, title
FROM google.main.google_apis()
WHERE name LIKE '%sheets%'
ORDER BY name
LIMIT 5;

-- Browse the Drive v3 methods you can invoke through google_call.
SELECT method, http_method
FROM google.main.google_methods('drive', 'v3')
ORDER BY method
LIMIT 5;

-- Read a header sheet range, projecting a named column from each row.
SELECT row_number, record ->> '$.name' AS name
FROM google.main.google_sheet('1AbC...', 'Sheet1!A1:Z', header := true)
WHERE row_number <= 100
ORDER BY row_number;
```

## Documentation

- **[Orchard: Query Google APIs — Sheets, Drive, Calendar, YouTube & Workspace Admin](https://query.farm/products/orchard/connectors/google/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/google/#catalog): the full list of functions and tables with their arguments and columns.
- [Executed notebooks](notebooks/README.md): worked analyses using the published worker.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

MIT, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
