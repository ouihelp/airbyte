# Source Ximi GraphQL

Airbyte source connector for the Ximi GraphQL API. Currently exposes a single
incremental stream, `intervacations`, returning the intervention fields needed
by the Ouihelp data warehouse (`entityId`, `mTime`, `start`, `paidTravelTime`,
`paidInactivityTime`, `paidTravelDistance`).

The connector mirrors the logic used by `sync_intervacations_to_datawarehouse.py`
in the `hourtin2` repo: it signs each request with a short-lived RS512 JWT
built from `user_id` / `rsa_private_key` / `partition_id`, paginates the
`interventions` connection with `first` / `after`, sorts by `MTIME_ASC`, and
cursors on `mTime`.

Datetime fields (`mTime`, `start`) are returned by the Ximi API as naive
strings expressed in **Europe/Paris** local time. The connector parses them
with the proper timezone (handling CET/CEST DST transitions) and emits
RFC 3339 values in UTC with a `Z` suffix, so destinations such as Postgres
accept them without serialization errors.

## Filters applied to the `interventions` query

| Run | Filters sent |
| --- | --- |
| First run | `start >= start_date` (if configured) AND `start < first_day_of(current_month + start_lookahead_months)` |
| Subsequent runs | `mTime > <last_mTime_from_state>` AND `start >= start_date` (if configured) AND `start < first_day_of(current_month + start_lookahead_months)` |

The `start` upper bound is recomputed at the start of each sync, so a
long-lived connection naturally rolls forward as months pass.

## Configuration

| Field | Required | Description |
| --- | --- | --- |
| `api_url` | yes | Base URL of the Ximi API. `/api/graphql` is appended. |
| `user_id` | yes | User id used as the JWT `sub` claim (secret). |
| `rsa_private_key` | yes | PEM-encoded RSA private key used to sign the RS512 JWT (secret). |
| `partition_id` | no | JWT `partition` claim. Default `2` (prestataire). |
| `start_date` | no | ISO 8601 UTC lower bound applied to the intervention `start` field (business start datetime). Independent from the incremental cursor, which remains based on `mTime`. |
| `start_lookahead_months` | no | Number of months to look ahead from the current month for the upper bound on `start`. Default `3`, min `1`, max `24`. |
| `page_size` | no | GraphQL page size. Default `200`. |

## Local development

Install the Airbyte tooling once (global, via `uv` and `brew`):

```bash
brew install uv                                     # if not already installed
uv tool install poethepoet                          # provides `poe`
uv tool install poetry                              # required by `poe install`
uv tool install --upgrade 'airbyte-cdk[dev]'        # optional but recommended
```

Then from this directory:

```bash
poe install                                         # runs `poetry install --all-extras`
poetry run source-ximi-graphql spec
poetry run source-ximi-graphql check --config secrets/config.json
poetry run source-ximi-graphql discover --config secrets/config.json
poetry run source-ximi-graphql read --config secrets/config.json --catalog integration_tests/configured_catalog.json

# Tests
poe test-unit-tests
poe test-integration-tests
```

Run `poe` with no argument to list all available tasks (lint, format, CDK pinning, etc.).

Place real credentials in `secrets/config.json` (gitignored) following the
schema of `integration_tests/sample_config.json`.

## Adding streams

New streams should subclass `XimiGraphQLStream` (for full refresh) or combine
it with `IncrementalMixin` as `Intervacations` does, providing:

- `query`: the GraphQL document.
- `data_field`: the top-level field under `data` holding the connection
  (`items` + `pageInfo`).
- `_graphql_variables(...)`: the variable block passed to the query.

Register the new stream in `SourceXimiGraphql.streams` and add its JSON schema
under `source_ximi_graphql/schemas/`.

## Deploy on Dockerhub 

We use account `ludivineouihelp`, but this can be replaced by whatever account.
Get latest tag on https://hub.docker.com/r/ludivineouihelp/source-ximi-graphql/tags.
Replace new-tag by your version number.
```shell
docker build --platform linux/amd64 . -t airbyte/source-ximi-graphql:new-tag
docker tag airbyte/source-ximi-graphql:new-tag ludivineouihelp/source-ximi-graphql:new-tag
docker login # if not already logged
docker push ludivineouihelp/source-ximi-graphql:new-tag
```

When bumping the image, keep `pyproject.toml` (`version`) and `metadata.yaml`
(`dockerImageTag`) in sync with the new tag.

## Changelog

### 0.1.0

Breaking change to the semantics of `start_date` and to the schema of
`intervacations`, plus a Postgres-compatibility fix.

- **`start_date`** now filters the `start` field of interventions (business
  start datetime), not `mTime`. The incremental cursor remains `mTime` so
  retroactive updates to existing interventions are still captured.
- **`start_lookahead_months`** (new optional integer config, default `3`):
  introduces a permanent upper bound `start < first_day_of(current_month + N)`
  to avoid loading interventions scheduled too far into the future. The bound
  is recomputed at every sync.
- The incremental filter on `mTime` switched from `>=` to `>`, so the exact
  cursor record is no longer re-fetched at every sync.
- The `mTime` filter is no longer applied during the very first sync — only
  the `start` filters are. From the second sync onwards, `mTime > <state>` is
  added.
- The `intervacations` schema now includes the `start` field.
- `mTime` and `start` are normalized from Europe/Paris to UTC (RFC 3339 with
  `Z` suffix) before being emitted, fixing `DESTINATION_SERIALIZATION_ERROR`
  on Postgres destinations.

**Migration**: after upgrading existing connections, **Reset data** so the
new semantics apply uniformly. Otherwise the persisted `mTime` cursor will
keep filtering as before and the new `start` filters will be redundant.

### 0.0.0

Initial release. Single incremental stream `intervacations` with `mTime` as
both filter watermark and cursor; `start_date` seeded the initial cursor.