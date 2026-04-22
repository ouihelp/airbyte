FROM docker.io/airbyte/python-connector-base:4.1.0@sha256:1d1aa21d34e851df4e8a87b391c27724c06e2597608e7161f4d167be853bd7b6

WORKDIR /airbyte/integration_code

COPY pyproject.toml poetry.lock* ./
RUN poetry install --only main --no-root

COPY source_ximi_graphql ./source_ximi_graphql
RUN poetry install --only main

ENV AIRBYTE_ENTRYPOINT="cd /airbyte/integration_code && poetry run source-ximi-graphql"
ENTRYPOINT ["poetry", "run", "source-ximi-graphql"]

LABEL io.airbyte.name=ouihelp/airbyte-source-ximi-graphql
