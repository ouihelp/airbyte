# Source Ximi GraphQL

Airbyte source connector for the Ximi GraphQL API. Currently exposes a single
incremental stream, `intervacations`, returning the intervention fields needed
by the Ouihelp data warehouse (`entityId`, `mTime`, `paidTravelTime`,
`paidInactivityTime`, `paidTravelDistance`).

The connector mirrors the logic used by `sync_intervacations_to_datawarehouse.py`
in the `hourtin2` repo: it signs each request with a short-lived RS512 JWT
built from `user_id` / `rsa_private_key` / `partition_id`, paginates the
`interventions` connection with `first` / `after`, sorts by `MTIME_ASC`, and
cursors on `mTime`.

## Configuration

| Field | Required | Description |
| --- | --- | --- |
| `api_url` | yes | Base URL of the Ximi API. `/api/graphql` is appended. |
| `user_id` | yes | User id used as the JWT `sub` claim (secret). |
| `rsa_private_key` | yes | PEM-encoded RSA private key used to sign the RS512 JWT (secret). |
| `partition_id` | no | JWT `partition` claim. Default `2` (prestataire). |
| `start_date` | no | ISO 8601 UTC lower bound for `mTime`. Used as the initial cursor. |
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