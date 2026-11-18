"""Worker-side steps against an in-memory object store and (when available) a real Postgres."""
import json
import os
import shutil

import pandas as pd
import pytest

from dag_factory import runtime
from dag_factory.storage import FileInfo, matches


class Store:
    """Minimal stand-in for the GCS client and the boto3 S3 client, backed by a dict."""
    def __init__(self):
        self.data = {}                                           # (bucket, key) -> bytes

    # listing used by runtime via storage.list_objects (monkeypatched below)
    def infos(self, bucket, patterns):
        return [FileInfo(k, len(v), None) for (b, k), v in sorted(self.data.items())
                if b == bucket and any(matches(p, k) for p in patterns)]

    # gcs-style
    def bucket(self, name):
        store = self

        class Blob:
            def __init__(self, key): self.key = key
            def download_to_filename(self, path): open(path, "wb").write(store.data[(name, self.key)])
            def upload_from_filename(self, path): store.data[(name, self.key)] = open(path, "rb").read()

        class Bucket:
            def blob(self, key): return Blob(key)
            def copy_blob(self, blob, dest_bucket, new_name): store.data[(dest_bucket.name, new_name)] = store.data[(name, blob.key)]
        b = Bucket()
        b.name = name
        return b

    # s3-style
    def download_file(self, bucket, key, path): open(path, "wb").write(self.data[(bucket, key)])
    def upload_file(self, path, bucket, key): self.data[(bucket, key)] = open(path, "rb").read()
    def copy(self, src, bucket, key): self.data[(bucket, key)] = self.data[(src["Bucket"], src["Key"])]


@pytest.fixture
def store(monkeypatch):
    s = Store()
    monkeypatch.setattr(runtime, "client", lambda medium, conn: s)
    monkeypatch.setattr(runtime, "list_objects", lambda medium, bucket, patterns, conn, cli=None: s.infos(bucket, patterns))
    return s


def loc(medium, bucket, *patterns, fmt="csv"):
    return {"medium": medium, "bucket": bucket, "patterns": list(patterns), "format": fmt, "conn_id": "c", "skip_leading_rows": 1}


@pytest.mark.parametrize("src_medium, dst_medium", [("gcs", "gcs"), ("gcs", "s3"), ("s3", "gcs"), ("s3", "s3")])
def test_copy_between_any_two_media_keeps_subfolders(store, src_medium, dst_medium):
    store.data[("raw", "orders/2026/a.csv")] = b"a"
    store.data[("raw", "orders/b.csv")] = b"b"
    store.data[("raw", "orders/skip.txt")] = b"x"
    n = runtime.copy_objects(source=loc(src_medium, "raw", "orders/*.csv"), dest=loc(dst_medium, "out", "mirror/part-*.csv"))
    assert n == 2
    assert {k: v for k, v in store.data.items() if k[0] == "out"} == {("out", "mirror/2026/a.csv"): b"a", ("out", "mirror/b.csv"): b"b"}


def test_copy_of_nothing_fails_loudly(store):
    with pytest.raises(ValueError, match="no objects match"):
        runtime.copy_objects(source=loc("gcs", "raw", "nope/*.csv"), dest=loc("s3", "out", "x/"))


# ---- files -> postgres, against a real database ----
pgserver = pytest.importorskip("pgserver")
psycopg2 = pytest.importorskip("psycopg2")


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    server = pgserver.get_server(tmp_path_factory.mktemp("pg"))
    yield server
    server.cleanup()


@pytest.fixture(params=["psycopg2", "psycopg3"])
def conn_factory(pg, monkeypatch, request):
    """The loader must work with both drivers (the Compose setup installs psycopg 3, Airflow itself uses psycopg2)."""
    import airflow.providers.postgres.hooks.postgres as hooks
    if request.param == "psycopg3":
        psycopg = pytest.importorskip("psycopg")
        connect = lambda: psycopg.connect(pg.get_uri())
    else:
        connect = lambda: psycopg2.connect(pg.get_uri())

    class Hook:
        def __init__(self, postgres_conn_id): pass
        def get_conn(self): return connect()
    monkeypatch.setattr(hooks, "PostgresHook", Hook)
    con = psycopg2.connect(pg.get_uri())
    con.autocommit = True
    cur = con.cursor()
    cur.execute("DROP TABLE IF EXISTS orders; CREATE TABLE orders (id int, name text, qty int, meta jsonb)")
    yield cur
    con.close()


def rows(cur):
    cur.execute("SELECT id, name, qty, meta FROM orders ORDER BY id")
    return cur.fetchall()


def test_load_csv_json_and_parquet(store, conn_factory):
    frame = pd.DataFrame({"id": [1, 2, 3], "name": ["a", "b", None], "qty": [10, None, 30]})
    store.data[("lake", "o/1.csv")] = frame.to_csv(index=False).encode()
    store.data[("lake", "j/1.json")] = b"\n".join(json.dumps(r).encode() for r in [
        {"id": 4, "name": "d", "qty": 1, "meta": {"k": [1, 2]}}])
    os.makedirs("/tmp/pqtest", exist_ok=True)
    pd.DataFrame({"id": [5], "name": ["e"], "qty": [5]}).to_parquet("/tmp/pqtest/x.parquet")
    store.data[("lake", "p/1.parquet")] = open("/tmp/pqtest/x.parquet", "rb").read()

    args = dict(conn_id="pg", table="orders", chunk_rows=2)
    assert runtime.load_files_to_postgres(source=loc("s3", "lake", "o/*.csv"), **args) == 3
    assert runtime.load_files_to_postgres(source=loc("gcs", "lake", "j/*.json", fmt="json"), **args) == 1
    assert runtime.load_files_to_postgres(source=loc("gcs", "lake", "p/*.parquet", fmt="parquet"), **args) == 1
    result = rows(conn_factory)
    assert [r[0] for r in result] == [1, 2, 3, 4, 5]
    assert result[2][1] is None and result[1][2] is None and result[0][2] == 10     # NULLs stay NULL, ints stay ints
    assert result[3][3] == {"k": [1, 2]}                                            # nested value -> jsonb


def test_truncate_and_load_is_atomic(store, conn_factory):
    conn_factory.execute("INSERT INTO orders(id, name) VALUES (99, 'old')")
    store.data[("lake", "a.csv")] = b"id,name\n1,x\n"
    store.data[("lake", "b.csv")] = b"id,nope\n2,y\n"                               # column does not exist
    with pytest.raises(Exception):
        runtime.load_files_to_postgres(source=loc("s3", "lake", "*.csv"), conn_id="pg", table="orders", write_mode="truncate")
    assert [r[0] for r in rows(conn_factory)] == [99]                               # old data untouched
    store.data.pop(("lake", "b.csv"))
    runtime.load_files_to_postgres(source=loc("s3", "lake", "*.csv"), conn_id="pg", table="orders", write_mode="truncate")
    assert [r[0] for r in rows(conn_factory)] == [1]


def test_no_files_is_an_error(store, conn_factory):
    with pytest.raises(ValueError, match="no files match"):
        runtime.load_files_to_postgres(source=loc("s3", "lake", "none/*.csv"), conn_id="pg", table="orders")
