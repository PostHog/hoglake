"""One DuckDB connection per engine; the only thing that differs is the catalog.

Every engine is reached through DuckDB v2.0.1 and its own extension, so the
query engine, Parquet writer and object store are the same for all three.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field

import duckdb
import httpx

EXT_DIR = os.environ.get("SCALING_EXT_DIR", "/Users/gwyang/projects/catalog-scaling-deps/ext")
EXTENSIONS = {
    # One directory per build: DuckDB derives the entrypoint from the file name.
    "ducklake-release": f"{EXT_DIR}/ducklake-08089b16dc/ducklake.duckdb_extension",
    "ducklake-main": f"{EXT_DIR}/ducklake-c4c50e75/ducklake.duckdb_extension",
    # The release build with data inlining off (v3): separates inlining's per-table Postgres tables from the rest.
    "ducklake-noinline": f"{EXT_DIR}/ducklake-08089b16dc/ducklake.duckdb_extension",
    "hoglake": f"{EXT_DIR}/hoglake-f04f85c6/hoglake.duckdb_extension",
}
PG_PORTS = {"ducklake-release": 5541, "ducklake-main": 5544, "ducklake-noinline": 5545, "hoglake": 5542}
PG_CONTAINERS = {"ducklake-release": "pg-ducklake", "ducklake-main": "pg-ducklake-main",
                 "ducklake-noinline": "pg-ducklake-noinline", "hoglake": "pg-hoglake"}
# SCALING_PG_DB puts every line in a fresh database of the same name (v3: one database per run).
# For Hoglake the server must point at the same database (HOGLAKE_JDBC_URL).
PG_DB = {engine: os.environ.get("SCALING_PG_DB") or default for engine, default in
         {"ducklake-release": "ducklake", "ducklake-main": "ducklake", "ducklake-noinline": "ducklake",
          "hoglake": "hoglake"}.items()}
HOGLAKE_API = os.environ.get("SCALING_HOGLAKE_API", "http://127.0.0.1:8180")
# One bucket per run (protocol v2). A catalog database restored from a
# pg_dump still names its run's bucket, and a server started on it will
# expire and clean up files there, so runs never share a bucket.
S3 = {"endpoint": "127.0.0.1:9100", "key": "bench", "secret": "bench-secret",
      "bucket": os.environ.get("SCALING_S3_BUCKET", "")}
TUNED_RETRY = {"ducklake_max_retry_count": 100, "ducklake_retry_wait_ms": 20, "ducklake_retry_backoff": 1.05}


def pg_dsn(engine: str) -> str:
    return f"host=127.0.0.1 port={PG_PORTS[engine]} dbname={PG_DB[engine]} user=bench password=bench"


@dataclass
class Lake:
    """A DuckDB process-local connection attached to one catalog as `lake`."""

    engine: str
    catalog: str
    retry: str = "default"
    threads: int = 4
    memory_limit: str = "4GB"
    con: duckdb.DuckDBPyConnection | None = field(default=None, repr=False)

    @property
    def is_ducklake(self) -> bool:
        return self.engine.startswith("ducklake")

    @property
    def schema(self) -> str:
        # DuckLake's default schema is `main`; Hoglake needs an explicit namespace.
        return "lake.main" if self.is_ducklake else "lake.bench"

    def rel(self, table: str) -> str:
        return f"{self.schema}.{table}"

    def data_path(self) -> str:
        if not S3["bucket"]:
            raise RuntimeError("set SCALING_S3_BUCKET to this run's bucket (make it with `ladder.py new-bucket`)")
        return f"s3://{S3['bucket']}/{self.engine}/{self.catalog}/"

    def connect(self, *, create: bool = False) -> "Lake":
        con = duckdb.connect(config={"allow_unsigned_extensions": True})
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"SET threads = {self.threads}")
        con.execute(f"SET memory_limit = '{self.memory_limit}'")
        con.execute("LOAD httpfs")
        con.execute(
            "CREATE SECRET bench_s3 (TYPE s3, KEY_ID '{key}', SECRET '{secret}', REGION 'us-east-1', "
            "ENDPOINT '{endpoint}', URL_STYLE 'path', USE_SSL false)".format(**S3)
        )
        if self.is_ducklake:
            con.execute("LOAD postgres")
            con.execute(f"LOAD '{EXTENSIONS[self.engine]}'")
            if self.retry == "tuned":
                for key, value in TUNED_RETRY.items():
                    con.execute(f"SET {key} = {value}")
            con.execute(
                f"ATTACH 'ducklake:postgres:{pg_dsn(self.engine)}' AS lake "
                f"(DATA_PATH '{self.data_path()}', METADATA_SCHEMA '{self.catalog}'"
                + (", DATA_INLINING_ROW_LIMIT 0" if self.engine == "ducklake-noinline" else "")
                + ")"
            )
        else:
            con.execute(f"LOAD '{EXTENSIONS[self.engine]}'")
            if create:
                r = httpx.post(
                    f"{HOGLAKE_API}/v1/catalogs",
                    json={"name": self.catalog, "data_path": self.data_path()},
                    headers={"X-Hoglake-Author": "catalog-scaling"},
                    timeout=60,
                )
                if r.status_code not in (200, 201, 409):
                    raise RuntimeError(f"create catalog: {r.status_code} {r.text[:300]}")
            con.execute(f"ATTACH 'hoglake:{self.catalog}' AS lake (ENDPOINT '{HOGLAKE_API}')")
            if create:
                con.execute("CREATE SCHEMA IF NOT EXISTS lake.bench")
        self.con = con
        return self

    def execute(self, sql: str, params=None):
        return self.con.execute(sql, params) if params is not None else self.con.execute(sql)

    def timed(self, sql: str) -> tuple[float, str | None]:
        """Wall seconds for one statement; the error class if it failed."""
        t = time.perf_counter()
        try:
            self.con.execute(sql)
            return time.perf_counter() - t, None
        except duckdb.Error as exc:
            return time.perf_counter() - t, f"{type(exc).__name__}: {str(exc).splitlines()[0][:300]}"

    def versions(self) -> dict:
        rows = self.con.execute(
            "SELECT extension_name, extension_version FROM duckdb_extensions() "
            "WHERE loaded AND extension_name IN ('ducklake','hoglake','postgres_scanner','httpfs','parquet') "
            "ORDER BY 1"
        ).fetchall()
        return {"duckdb": duckdb.__version__, **{name: version for name, version in rows}}

    def close(self) -> None:
        if self.con is not None:
            self.con.close()
            self.con = None
