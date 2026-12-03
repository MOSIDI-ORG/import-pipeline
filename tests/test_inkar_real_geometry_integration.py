"""Opt-in INKAR tests using real codes and delivered municipal land geometries.

This test requires a fresh disposable local PostGIS database selected with
MOSIDI_REAL_SAMPLE_TEST_DSN. It reads only a bounded prefix of the audited
Gemeindeebene COPY block and uses example values in a disposable database.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import unittest

try:
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
except ImportError:  # pragma: no cover - optional PostgreSQL integration runtime
    psycopg = None
    conninfo_to_dict = None

from mosidi_importservice.engine import Record
from mosidi_importservice.inkar_bulk import apply_inkar_bulk_import, prepare_inkar_bulk_import
from mosidi_importservice.postgres_store import PostgresStore
from mosidi_importservice.regional_cli import CallableGuard
from mosidi_importservice.staging import stage_records


RUNTIME = Path(os.environ.get("MOSIDI_TEST_RUNTIME") or (Path(__file__).resolve().parents[2] / "_HOME_RUNTIME"))
DUMP = RUNTIME / "auftragseingang_20261125" / "dump_nov_2026.sql"
COMPARE = RUNTIME / "inkar_eingang_20261126" / "INKAR_DUMP_GEOMETRY_COMPARE_20261126.json"
KEY_INDEX = RUNTIME / "inkar_eingang_20261126" / "inkar_2025_gemeinden_key_index.sqlite3"
TEMP_ROOT = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())
SOURCE_ID = "INKAR"
COPY_START = 10_987_354
COPY_END = 75_270_180
COPY_ROW_LIMIT = 8 * 1024 * 1024
INDEX_PREFIX_LIMIT = 20_000
COPY_SAMPLE_ROW_LIMIT = 1_000
SAMPLE_SIZE = 3

_DSN = os.environ.get("MOSIDI_REAL_SAMPLE_TEST_DSN")
_DB = conninfo_to_dict(_DSN) if _DSN and conninfo_to_dict else {}
_SAFE_DB = bool(
    _DB
    and _DB.get("host") == "127.0.0.1"
    and _DB.get("port") == "25436"
    and _DB.get("dbname", "").startswith("mosidi_inkar_sample_it_")
)
_ENABLED = bool(psycopg and _SAFE_DB)


def _guard() -> None:
    if not TEMP_ROOT.is_dir():
        raise OSError("Approved D: test-temp root is unavailable")
    CallableGuard([TEMP_ROOT])()


def _proof_and_source_stat() -> tuple[dict, tuple[int, int]]:
    proof = json.loads(COMPARE.read_text(encoding="utf-8"))
    if (proof.get("schema") != "mosidi-inkar-dump-geometry-compare-v1"
            or proof.get("source_file") != str(DUMP)
            or proof.get("stage_marker_complete") is not True
            or proof.get("index_complete_before_after") is not True
            or proof.get("copy", {}).get("copy_closed") is not True
            or proof.get("file_stat", {}).get("copy_start_offset") != COPY_START
            or proof.get("file_stat", {}).get("copy_end_offset_including_terminator") != COPY_END):
        raise AssertionError("Existing complete dump/COPY evidence is incomplete")
    stat = DUMP.stat()
    expected = proof["file_stat"]
    if (stat.st_size != expected.get("size_after")
            or stat.st_mtime_ns != expected.get("mtime_ns_after")
            or expected.get("unchanged") is not True):
        raise AssertionError("Dump file no longer matches the audited source stat")
    return proof, (stat.st_size, stat.st_mtime_ns)


def _sample_codes() -> tuple[list[str], tuple[int, int]]:
    before = KEY_INDEX.stat()
    uri = f"file:{KEY_INDEX.as_posix()}?mode=ro&immutable=1"
    codes: list[str] = []
    with sqlite3.connect(uri, uri=True) as db:
        meta = dict(db.execute("SELECT name,value FROM meta"))
        if meta.get("complete") != "1":
            raise AssertionError("INKAR key index is not marked complete")
        rows = db.execute(
            "SELECT key FROM keys ORDER BY key LIMIT ?", (INDEX_PREFIX_LIMIT,)
        )
        for (raw_key,) in rows:
            key = json.loads(raw_key)
            if (isinstance(key, list) and len(key) == 5
                    and isinstance(key[0], str)
                    and re.fullmatch(r"[0-9]{8}", key[0])
                    and key[0] not in codes):
                codes.append(key[0])
                if len(codes) == SAMPLE_SIZE:
                    break
    after = KEY_INDEX.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise AssertionError("INKAR key index changed during bounded seek")
    if len(codes) != SAMPLE_SIZE:
        raise AssertionError("Bounded sorted-index prefix did not yield three canonical codes")
    return codes, (after.st_size, after.st_mtime_ns)


def _read_real_geometries(codes: list[str], expected_stat: tuple[int, int]) -> dict[str, str]:
    found: dict[str, str] = {}
    guard = _guard
    guard()
    next_guard = COPY_START + 16 * 1024 * 1024
    rows_read = 0
    with DUMP.open("rb") as stream:
        stream.seek(COPY_START)
        while stream.tell() < COPY_END and len(found) < len(codes):
            line = stream.readline(COPY_ROW_LIMIT + 1)
            if not line or len(line) > COPY_ROW_LIMIT:
                raise AssertionError("COPY sample row is missing or exceeds its bound")
            if line.rstrip(b"\r\n") == b"\\.":
                break
            rows_read += 1
            if rows_read > COPY_SAMPLE_ROW_LIMIT or stream.tell() > COPY_END:
                raise AssertionError("Geometry lookup exceeded its bounded COPY-row range")
            if stream.tell() >= next_guard:
                guard()
                next_guard = stream.tell() + 16 * 1024 * 1024
            fields = line.rstrip(b"\r\n").split(b"\t")
            if len(fields) != 28:
                raise AssertionError("Gemeindeebene COPY row has an unexpected shape")
            try:
                gf = fields[5].decode("ascii")
                ags = fields[9].decode("ascii")
                ewkb_hex = fields[1].decode("ascii")
            except UnicodeDecodeError as exc:
                raise AssertionError("COPY sample contains non-ASCII key or geometry encoding") from exc
            if ags not in codes or gf != "4":
                continue
            if (len(ewkb_hex) % 2 or not re.fullmatch(r"[0-9a-fA-F]+", ewkb_hex)
                    or len(ewkb_hex) > COPY_ROW_LIMIT):
                raise AssertionError("Selected land geometry is not bounded hexadecimal EWKB")
            raw = bytes.fromhex(ewkb_hex)
            if len(raw) < 9 or raw[0] not in (0, 1):
                raise AssertionError("Selected land geometry has an invalid EWKB header")
            byteorder = "little" if raw[0] == 1 else "big"
            type_word = int.from_bytes(raw[1:5], byteorder)
            srid = int.from_bytes(raw[5:9], byteorder) if type_word & 0x20000000 else None
            if type_word & 0xFF != 6 or srid != 4326:
                raise AssertionError("Selected geometry is not an EWKB MultiPolygon in SRID 4326")
            found[ags] = ewkb_hex
    after = DUMP.stat()
    if (after.st_size, after.st_mtime_ns) != expected_stat:
        raise AssertionError("Dump changed while reading its bounded COPY sample")
    if set(found) != set(codes):
        raise AssertionError("The selected INKAR codes lack unique gf=4 dump geometries")
    return found


@unittest.skipUnless(_ENABLED, "requires isolated local MOSIDI_REAL_SAMPLE_TEST_DSN")
class INKARRealGeometryPreflightTests(unittest.TestCase):
    def test_real_dump_geometries_with_dump_derived_schema(self):
        guard = _guard
        guard()
        proof, dump_stat = _proof_and_source_stat()
        self.assertEqual(proof["copy"]["gf4_rows_for_inkar_codes"], 10_946)
        self.assertEqual(proof["matching_inkar_code_counts"]["multiple_gf4_rows"], 0)
        codes, index_stat = _sample_codes()
        geometries = _read_real_geometries(codes, dump_stat)

        connection = psycopg.connect(_DSN, connect_timeout=15)
        postgis_was_present = False
        setup_committed = False
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT current_database(),host(inet_server_addr()),inet_server_port(),pg_backend_pid()")
                database, host, port, own_pid = cursor.fetchone()
                self.assertEqual((database, host, port), (_DB["dbname"], "127.0.0.1", 25436))
                cursor.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()")
                self.assertEqual(cursor.fetchone()[0], 0, "test database has other active sessions")
                cursor.execute(
                    "SELECT count(*) FROM pg_namespace n WHERE n.nspname NOT IN "
                    "('pg_catalog','pg_toast','information_schema','public') AND NOT EXISTS ("
                    "SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid "
                    "WHERE d.classid='pg_namespace'::regclass AND d.objid=n.oid AND d.deptype='e')"
                )
                self.assertEqual(cursor.fetchone()[0], 0, "test database has non-extension application schemas")
                cursor.execute(
                    "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                    "WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f') "
                    "AND NOT EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid "
                    "WHERE d.classid='pg_class'::regclass AND d.objid=c.oid AND d.deptype='e')"
                )
                self.assertEqual(cursor.fetchone()[0], 0, "test database contains non-extension public relations")
                cursor.execute("SELECT to_regnamespace('pipeline_meta')")
                self.assertIsNone(cursor.fetchone()[0], "test database already has importer state")
                cursor.execute("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='postgis')")
                postgis_was_present = cursor.fetchone()[0]
                if not postgis_was_present:
                    cursor.execute("CREATE EXTENSION postgis")
                cursor.execute("CREATE SEQUENCE public.dashboard_data_de_id_seq AS integer")
                cursor.execute(
                    "CREATE TABLE public.dashboard_data_de ("
                    "indikator text, kennziffer text, wert numeric, zeitbezug integer, "
                    "granularity varchar(50), source varchar(200), data_type varchar(50), "
                    "wert_percentile double precision, "
                    "id integer DEFAULT nextval('public.dashboard_data_de_id_seq'::regclass) PRIMARY KEY)"
                )
                cursor.execute(
                    "ALTER SEQUENCE public.dashboard_data_de_id_seq "
                    "OWNED BY public.dashboard_data_de.id"
                )
                cursor.execute(
                    'CREATE TABLE public."Gemeindeebene" '
                    '(id integer PRIMARY KEY, geom geometry(MultiPolygon,4326), '
                    'objid varchar(16), beginn date, ade integer, gf integer, bsg integer, '
                    'lkz varchar(2), ars varchar(12), ags varchar(8), sdv_ars varchar(12), '
                    'gen varchar(60), bez varchar(60), ibz integer, bem varchar(60), nbd varchar(4), '
                    'sn_l varchar(2), sn_r varchar(1), sn_k varchar(2), sn_v1 varchar(2), '
                    'sn_v2 varchar(2), sn_g varchar(3), fk_s3 varchar(2), nuts varchar(5), '
                    'ars_0 varchar(12), nationalco varchar(8), wsk date, dlm_id varchar(16))'
                )
                for feature_id, ags in enumerate(codes, start=1):
                    cursor.execute(
                        'INSERT INTO public."Gemeindeebene"(id,ags,gf,geom) '
                        "VALUES (%s,%s,4,public.ST_GeomFromEWKB(decode(%s,'hex')))"
                        "RETURNING public.ST_IsValid(geom),public.ST_IsEmpty(geom),public.ST_SRID(geom)",
                        (feature_id, ags, geometries[ags]),
                    )
                    self.assertEqual(cursor.fetchone(), (True, False, 4326))
            connection.commit()
            setup_committed = True
            PostgresStore(connection).provision()

            records = [
                Record(
                    json.dumps(["real-dump-geometry", ags], separators=(",", ":")),
                    {"columns": {
                        "indikator": "real-dump-geometry-preflight",
                        "kennziffer": ags,
                        "wert": "1",
                        "zeitbezug": 2025,
                        "granularity": "Gemeindeebene",
                        "source": SOURCE_ID,
                        "data_type": None,
                    }},
                )
                for ags in codes
            ]
            with tempfile.TemporaryDirectory(prefix="mosidi-real-geometry-", dir=TEMP_ROOT) as temp_name:
                stage = Path(temp_name) / "real_geometry_sample.jsonl.gz"
                stage_records(records, stage, guard, finalize=lambda: None)
                prepared = prepare_inkar_bulk_import(
                    connection, stage, SOURCE_ID, lambda record: record, guard
                )
                self.assertEqual((prepared.status, prepared.records), ("validated_no_changes", SAMPLE_SIZE))
                with connection.cursor() as cursor:
                    cursor.execute("SELECT count(*) FROM public.dashboard_data_de")
                    self.assertEqual(cursor.fetchone()[0], 0, "preflight changed persistent attributes")
                connection.rollback()
                first = apply_inkar_bulk_import(
                    connection, stage, SOURCE_ID, lambda record: record, guard
                )
                repeated = apply_inkar_bulk_import(
                    connection, stage, SOURCE_ID, lambda record: record, guard
                )
                self.assertEqual((first.records, first.added, first.changed, first.deleted),
                                 (SAMPLE_SIZE, SAMPLE_SIZE, 0, 0))
                self.assertEqual((repeated.records, repeated.added, repeated.changed, repeated.deleted),
                                 (SAMPLE_SIZE, 0, 0, 0))
                with connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT count(*),bool_and(public.ST_IsValid(geom) AND NOT public.ST_IsEmpty(geom) "
                        "AND public.ST_SRID(geom)=4326) FROM public.\"Gemeindeebene\""
                    )
                    self.assertEqual(cursor.fetchone(), (SAMPLE_SIZE, True))
                    cursor.execute(
                        "SELECT count(*), count(*) FILTER (WHERE wert_percentile IS NOT NULL) "
                        "FROM public.dashboard_data_de"
                    )
                    self.assertEqual(cursor.fetchone(), (SAMPLE_SIZE, 0))
                connection.rollback()
        finally:
            if setup_committed:
                connection.rollback()
                with connection.cursor() as cursor:
                    cursor.execute("DROP SCHEMA IF EXISTS pipeline_meta CASCADE")
                    cursor.execute("DROP TABLE IF EXISTS public.dashboard_data_de")
                    cursor.execute('DROP TABLE IF EXISTS public."Gemeindeebene"')
                    if not postgis_was_present:
                        cursor.execute("DROP EXTENSION IF EXISTS postgis")
                connection.commit()
            connection.close()
            self.assertEqual((KEY_INDEX.stat().st_size, KEY_INDEX.stat().st_mtime_ns), index_stat)


if __name__ == "__main__":
    unittest.main()
