"""Initialize schemas for separately owned service databases."""
import argparse
from app.config import Settings
from app.db import SCHEMA
from integration.schema import CORE_SCHEMA,UPSTREAM_SCHEMA,DOWNSTREAM_SCHEMA
from integration.settings import service_db


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("service",choices=["core","upstream","downstream","all"])
    args=parser.parse_args()
    if args.service in ("core","all"):
        Settings.from_env().database().initialize({**SCHEMA, **CORE_SCHEMA})
        print("Core schema initialized")
    if args.service in ("upstream","all"):
        service_db("upstream").initialize(UPSTREAM_SCHEMA)
        print("Upstream schema initialized")
    if args.service in ("downstream","all"):
        service_db("downstream").initialize(DOWNSTREAM_SCHEMA)
        print("Downstream schema initialized")


if __name__=="__main__":
    main()
