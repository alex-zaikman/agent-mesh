"""Persist the host's bucket definitions independently of the task journal."""

from __future__ import annotations

from pathlib import Path

from sqlalchemy import URL, Boolean, Column, Integer, MetaData, String, Table, select
from sqlalchemy.engine import Engine

from agentmesh.contract.errors import ContractError
from agentmesh.contract.storage import Bucket

metadata = MetaData()
buckets = Table(
    "buckets",
    metadata,
    Column("name", String, primary_key=True),
    Column("kind", String, nullable=False),
    Column("quota", Integer, nullable=False),
    Column("limit", Integer, nullable=False),
    Column("ttl", Integer, nullable=False),
    Column("version", Integer, nullable=False),
    Column("ready", Boolean, nullable=False),
)


def catalog_url(directory: Path) -> URL:
    return URL.create("sqlite", database=str(directory / "state.sqlite"))


class Catalog:
    def __init__(self, engine: Engine, definitions: tuple[Bucket, ...]) -> None:
        self.engine = engine
        metadata.create_all(engine)
        with engine.connect() as db:
            self.saved = {row.name: row.ready for row in db.execute(select(buckets))}
            for bucket in definitions:
                if (
                    bucket.name in self.saved
                    and db.execute(select(buckets).filter_by(**_fields(bucket))).first()
                    is None
                ):
                    raise ContractError("incompatible retained bucket")

    def reserve(self, bucket: Bucket) -> None:
        with self.engine.begin() as db:
            db.execute(buckets.insert().values(**_fields(bucket), ready=False))

    def confirm(self, bucket: Bucket) -> None:
        with self.engine.begin() as db:
            db.execute(buckets.update().filter_by(name=bucket.name).values(ready=True))


def _fields(bucket: Bucket) -> dict[str, str | int]:
    return {
        "name": bucket.name,
        "kind": bucket.kind.value,
        "quota": bucket.quota,
        "limit": bucket.limit,
        "ttl": bucket.ttl,
        "version": 1,
    }
