import sys

from airbyte_cdk.entrypoint import launch

from source_ximi_graphql import SourceXimiGraphql


def run() -> None:
    source = SourceXimiGraphql()
    launch(source, sys.argv[1:])
