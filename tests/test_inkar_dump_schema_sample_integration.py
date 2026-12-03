"""Opt-in 100k INKAR sample with delivered dump schema and real gf=4 geometry.

Requires the existing sample controller's MOSIDI_REAL_SAMPLE_STAGE and
MOSIDI_REAL_SAMPLE_TEST_DSN. The example indicator mapping is deliberately
labelled as unapproved. This is a bounded integration test, not an acceptance.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import unittest

try:
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
except ImportError:  # pragma: no cover - optional integration runtime
    psycopg = None
    conninfo_to_dict = None

from mosidi_importservice.engine import Record
from mosidi_importservice.inkar_bulk import INKARBulkError, apply_inkar_bulk_import
from mosidi_importservice.inkar_target_staging import stage_inkar_attributes
from mosidi_importservice.postgres_store import PostgresStore
from mosidi_importservice.regional_cli import CallableGuard
from mosidi_importservice.staging import _decode_line, iter_stage_records, stage_records


RUNTIME = Path(os.environ.get("MOSIDI_TEST_RUNTIME") or (Path(__file__).resolve().parents[2] / "_HOME_RUNTIME"))
EXPECTED_STAGE = RUNTIME / "inkar_eingang_20261126" / "inkar_2025_gemeinden.jsonl.gz"
MANIFEST = RUNTIME / "inkar_eingang_20261126" / "INGEST_MANIFEST.json"
DUMP = RUNTIME / "auftragseingang_20261125" / "dump_nov_2026.sql"
GEOMETRY_PROOF = RUNTIME / "inkar_eingang_20261126" / "INKAR_DUMP_GEOMETRY_COMPARE_20261126.json"
TEMP_ROOT = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())
STAGE_SIZE = 100_000
SOURCE_ID = "INKAR"
COPY_START = 10_987_354
COPY_END = 75_270_180
COPY_ROW_LIMIT = 8 * 1024 * 1024
EXPECTED_MISSING_CODES = 31
EXPECTED_MISSING_REFERENCES = 186

_STAGE = os.environ.get("MOSIDI_REAL_SAMPLE_STAGE")
_DSN = os.environ.get("MOSIDI_REAL_SAMPLE_TEST_DSN")
_DB = conninfo_to_dict(_DSN) if _DSN and conninfo_to_dict else {}
_PORT = _DB.get("port")
EXPECTED_DATA = RUNTIME / (
    "postgresql_confidential_20261128" if _PORT == "25437" else "postgresql_test"
) / "data"
_SAFE_DSN = bool(
    _DB
    and set(_DB).issubset({"host", "port", "dbname", "user"})
    and _DB.get("host") == "127.0.0.1"
    and _PORT in {"25436", "25437"}
    and _DB.get("user") == "postgres"
    and _DB.get("dbname", "").startswith("mosidi_inkar_sample_it_")
)
_SAFE_STAGE = bool(_STAGE and Path(_STAGE).resolve() == EXPECTED_STAGE.resolve())
_ENABLED = bool(psycopg and _SAFE_DSN and _SAFE_STAGE)


def _guard() -> None:
    if not TEMP_ROOT.is_dir():
        raise OSError("Approved D: test-temp root is unavailable")
    CallableGuard([TEMP_ROOT])()


def _hash_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    next_guard = 64 * 1024 * 1024
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
            if size >= next_guard:
                _guard()
                next_guard += 64 * 1024 * 1024
    return digest.hexdigest(), size


def _verify_stage(path: Path) -> tuple[dict, tuple[int, int]]:
    marker_path = path.with_name(path.name + ".complete.json")
    marker = json.loads(marker_path.read_text(encoding="utf-8"))
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    expected = manifest["stage"]
    if (marker.get("format") != "mosidi-jsonl-gzip-stage-v1"
            or marker.get("complete") is not True
            or marker.get("records") != expected["records"]
            or marker.get("records") < STAGE_SIZE
            or marker.get("compressed_bytes") != expected["compressed_bytes"]
            or marker.get("sha256") != expected["sha256"]
            or expected["file"] != path.name):
        raise AssertionError("Complete INKAR stage marker differs from its ingest manifest")
    before = path.stat()
    digest, size = _hash_file(path)
    if size != marker["compressed_bytes"] or digest != marker["sha256"]:
        raise AssertionError("INKAR stage content differs from its completion marker")
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise AssertionError("INKAR stage changed while its marker hash was checked")
    return marker, (after.st_size, after.st_mtime_ns)


def _verify_dump(expected_stat: tuple[int, int] | None = None) -> tuple[dict, tuple[int, int]]:
    proof = json.loads(GEOMETRY_PROOF.read_text(encoding="utf-8"))
    stat = DUMP.stat()
    fs = proof.get("file_stat", {})
    if (proof.get("schema") != "mosidi-inkar-dump-geometry-compare-v1"
            or proof.get("source_file") != str(DUMP)
            or proof.get("stage_marker_complete") is not True
            or proof.get("copy", {}).get("copy_closed") is not True
            or fs.get("copy_start_offset") != COPY_START
            or fs.get("copy_end_offset_including_terminator") != COPY_END
            or fs.get("unchanged") is not True
            or (stat.st_size, stat.st_mtime_ns) != (fs.get("size_after"), fs.get("mtime_ns_after"))):
        raise AssertionError("Delivered dump no longer matches complete COPY evidence")
    current = (stat.st_size, stat.st_mtime_ns)
    if expected_stat is not None and current != expected_stat:
        raise AssertionError("Delivered dump changed during sample preparation")
    return proof, current


def _copy_real_geometries(cursor, needed_codes: set[str], source_stat: tuple[int, int], proof: dict, guard) -> tuple[set[str], int]:
    """Stream the audited COPY range into a test-only temp text table."""
    found: set[str] = set()
    rows = 0
    gf4 = 0
    guard()
    next_guard = COPY_START + 16 * 1024 * 1024
    cursor.execute(
        "CREATE TEMP TABLE mosidi_dump_geom_hex "
        "(ags text PRIMARY KEY, geom_hex text NOT NULL) ON COMMIT DROP"
    )
    with DUMP.open("rb") as stream:
        stream.seek(COPY_START)
        with cursor.copy("COPY pg_temp.mosidi_dump_geom_hex (ags,geom_hex) FROM STDIN") as copy:
            while stream.tell() < COPY_END:
                line = stream.readline(COPY_ROW_LIMIT + 1)
                if not line or len(line) > COPY_ROW_LIMIT:
                    raise AssertionError("COPY block row is absent or exceeds the size limit")
                if line.rstrip(b"\r\n") == b"\\.":
                    break
                rows += 1
                fields = line.rstrip(b"\r\n").split(b"\t")
                if len(fields) != 28:
                    raise AssertionError("Gemeindeebene COPY row has an unexpected field count")
                gf_raw, ags_raw = fields[5], fields[9]
                try:
                    gf = int(gf_raw)
                    ags = ags_raw.decode("ascii")
                except (ValueError, UnicodeDecodeError) as exc:
                    raise AssertionError("COPY geography key or flag is invalid") from exc
                if gf == 4:
                    gf4 += 1
                if gf == 4 and ags in needed_codes:
                    geom_hex = fields[1].decode("ascii")
                    if (not geom_hex or len(geom_hex) % 2
                            or not re.fullmatch(r"[0-9a-fA-F]+", geom_hex)):
                        raise AssertionError("Selected dump geometry is not hexadecimal EWKB")
                    raw = bytes.fromhex(geom_hex)
                    if len(raw) < 9 or raw[0] not in (0, 1):
                        raise AssertionError("Selected dump geometry has an invalid EWKB header")
                    order = "little" if raw[0] == 1 else "big"
                    type_word = int.from_bytes(raw[1:5], order)
                    srid = int.from_bytes(raw[5:9], order) if type_word & 0x20000000 else None
                    if (type_word & 0xFF) != 6 or srid != 4326:
                        raise AssertionError("Selected geometry is not a MultiPolygon in SRID 4326")
                    copy.write_row((ags, geom_hex))
                    found.add(ags)
                if stream.tell() >= next_guard:
                    guard()
                    next_guard += 16 * 1024 * 1024
            if line.rstrip(b"\r\n") != b"\\.":
                raise AssertionError("Audited COPY terminator was not reached")
            if stream.tell() != COPY_END:
                raise AssertionError("COPY terminator offset differs from the existing proof")
    expected_copy = proof["copy"]
    if rows != expected_copy["copy_rows"] or gf4 != expected_copy["gf4_rows"]:
        raise AssertionError("Bounded COPY scan counts differ from the full comparison proof")
    _verify_dump(source_stat)
    if not found.issubset(needed_codes):
        raise AssertionError("COPY geometry selection exceeded the mapped sample")
    guard()
    cursor.execute(
        'INSERT INTO public."Gemeindeebene"(ags,gf,geom) '
        "SELECT ags,4,public.ST_GeomFromEWKB(decode(geom_hex,'hex')) "
        "FROM pg_temp.mosidi_dump_geom_hex"
    )
    cursor.execute(
        'SELECT count(*),bool_and(public.ST_IsValid(geom) AND NOT public.ST_IsEmpty(geom) '
        'AND public.ST_SRID(geom)=4326) FROM public."Gemeindeebene"'
    )
    geometry_count, all_valid = cursor.fetchone()
    if geometry_count != len(found) or all_valid is not True:
        raise AssertionError("Loaded test geographies are incomplete or invalid")
    guard()
    return found, rows


def _fresh_database(connection, db_name: str) -> bool:
    with connection.cursor() as cursor:
        cursor.execute("SELECT current_database(),host(inet_server_addr()),inet_server_port()")
        if cursor.fetchone() != (db_name, "127.0.0.1", int(_PORT)):
            raise AssertionError("Connected PostgreSQL endpoint differs from the isolated DSN")
        cursor.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()")
        if cursor.fetchone()[0] != 0:
            raise AssertionError("Isolated test database has another active session")
        cursor.execute(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f','S') "
            "AND NOT EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid "
            "WHERE d.classid='pg_class'::regclass AND d.objid=c.oid AND d.deptype='e')"
        )
        if cursor.fetchone()[0] != 0:
            raise AssertionError("Test database contains non-extension public relations")
        cursor.execute(
            "SELECT count(*) FROM pg_namespace n WHERE n.nspname NOT IN "
            "('pg_catalog','pg_toast','information_schema','public') AND NOT EXISTS ("
            "SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid "
            "WHERE d.classid='pg_namespace'::regclass AND d.objid=n.oid AND d.deptype='e')"
        )
        if cursor.fetchone()[0] != 0:
            raise AssertionError("Test database contains a non-extension application schema")
        cursor.execute("SELECT to_regnamespace('pipeline_meta')")
        if cursor.fetchone()[0] is not None:
            raise AssertionError("Test database already has importer state")
        cursor.execute("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='postgis')")
        return bool(cursor.fetchone()[0])


def _database_guard(connection):
    with connection.cursor() as cursor:
        cursor.execute("SHOW data_directory")
        raw_path = cursor.fetchone()[0]
        cursor.execute("SHOW temp_tablespaces")
        temp_tablespaces = cursor.fetchone()[0]
    if temp_tablespaces.strip():
        raise AssertionError("Test database uses a separate PostgreSQL temp tablespace; its reserve is not monitored")
    if not isinstance(raw_path, str) or not re.match(r"^[A-Za-z]:[\\/]", raw_path):
        raise AssertionError("Local PostgreSQL data directory is not a measurable Windows path")
    data_directory = Path(raw_path.replace("/", "\\"))
    try:
        resolved_data = data_directory.resolve(strict=True)
        resolved_expected = EXPECTED_DATA.resolve(strict=True)
    except OSError as exc:
        raise AssertionError("Owned PostgreSQL test data directory cannot be resolved") from exc
    if resolved_data != resolved_expected or not resolved_data.is_dir():
        raise AssertionError("PostgreSQL data directory differs from the owned test cluster")

    pg_wal = resolved_data / "pg_wal"
    is_junction = getattr(pg_wal, "is_junction", lambda: False)
    if (not pg_wal.is_dir() or pg_wal.is_symlink() or is_junction()
            or pg_wal.resolve(strict=True) != pg_wal
            or pg_wal.stat().st_dev != resolved_data.stat().st_dev):
        raise AssertionError("PostgreSQL WAL is not an ordinary directory on the test data volume")
    pg_tblspc = resolved_data / "pg_tblspc"
    is_junction = getattr(pg_tblspc, "is_junction", lambda: False)
    if (not pg_tblspc.is_dir() or pg_tblspc.is_symlink() or is_junction()
            or pg_tblspc.resolve(strict=True) != pg_tblspc
            or pg_tblspc.stat().st_dev != resolved_data.stat().st_dev
            or any(pg_tblspc.iterdir())):
        raise AssertionError("PostgreSQL test cluster has a linked or nonempty tablespace directory")
    return CallableGuard([TEMP_ROOT, resolved_data])


@unittest.skipUnless(_ENABLED, "requires the existing isolated sample controller's stage and DSN")
class INKARDumpSchemaSampleIntegrationTests(unittest.TestCase):
    def test_first_100k_rows_with_dump_schema_and_real_geometries(self):
        source = Path(_STAGE)
        _guard()
        source_marker, source_stat = _verify_stage(source)
        dump_proof, dump_stat = _verify_dump()
        self.assertEqual(source_marker["records"], 33_547_606)
        self.assertEqual(dump_proof["copy"]["copy_closed"], True)

        with tempfile.TemporaryDirectory(prefix="mosidi-inkar-dump-sample-", dir=TEMP_ROOT) as temp_name:
            temp = Path(temp_name)
            raw_sample = temp / "raw_100k.jsonl.gz"
            mapped_sample = temp / "mapped_100k.jsonl.gz"
            guard = _guard

            def first_raw_records():
                with gzip.open(source, "rb") as stream:
                    for _ in range(STAGE_SIZE):
                        line = stream.readline(1024 * 1024 + 1)
                        if not line or len(line) > 1024 * 1024:
                            raise AssertionError("Source stage ended before 100,000 records")
                        yield _decode_line(line, 1024 * 1024)

            def verify_source_unchanged() -> None:
                self.assertEqual(_verify_stage(source), (source_marker, source_stat))

            raw_result = stage_records(
                first_raw_records(), raw_sample, guard, finalize=verify_source_unchanged
            )
            self.assertEqual(raw_result.records, STAGE_SIZE)

            # EXAMPLE ONLY: this indicator concatenation is not fachlich approved.
            mapping = {
                "source_id": SOURCE_ID,
                "granularity": "Gemeindeebene",
                "indicator_fields": ["Bereich", "Kuerzel", "Indikator"],
            }
            mapped = stage_inkar_attributes(raw_sample, mapped_sample, mapping, guard)
            self.assertTrue(mapped.mapping.complete)
            self.assertEqual(mapped.mapping.rows_mapped, STAGE_SIZE)
            counts: dict[str, int] = {}
            for record in iter_stage_records(mapped_sample, guard):
                code = record.value["columns"]["kennziffer"]
                if not re.fullmatch(r"[0-9]{8}", code):
                    raise AssertionError("Mapped sample contains a noncanonical municipality code")
                counts[code] = counts.get(code, 0) + 1
            self.assertEqual(sum(counts.values()), STAGE_SIZE)

            connection = psycopg.connect(_DSN, connect_timeout=15)
            postgis_was_present = False
            setup_committed = False
            try:
                postgis_was_present = _fresh_database(connection, _DB["dbname"])
                database_guard = _database_guard(connection)
                database_guard()
                with connection.cursor() as cursor:
                    if not postgis_was_present:
                        cursor.execute("CREATE EXTENSION postgis")
                    cursor.execute(
                        # DDL-equivalent empty-test sequence; the dump's production high-water mark is not copied.
                        "CREATE SEQUENCE public.dashboard_data_de_id_seq AS integer "
                        "START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1"
                    )
                    cursor.execute(
                        "CREATE TABLE public.dashboard_data_de ("
                        "indikator text, kennziffer text, wert numeric, zeitbezug integer, "
                        "granularity character varying(50), source character varying(200), "
                        "data_type character varying(50), wert_percentile double precision, "
                        "id integer NOT NULL DEFAULT nextval('public.dashboard_data_de_id_seq'::regclass), "
                        "CONSTRAINT dashboard_data_de_pkey PRIMARY KEY (id))"
                    )
                    cursor.execute(
                        "ALTER SEQUENCE public.dashboard_data_de_id_seq "
                        "OWNED BY public.dashboard_data_de.id"
                    )
                    cursor.execute(
                        'CREATE TABLE public."Gemeindeebene" '
                        '(ags varchar(8) NOT NULL, gf integer NOT NULL, geom geometry(MultiPolygon,4326) NOT NULL)'
                    )
                    geometry_codes, _ = _copy_real_geometries(
                        cursor, set(counts), dump_stat, dump_proof, database_guard
                    )
                    missing_counts = {code: count for code, count in counts.items() if code not in geometry_codes}
                    self.assertEqual(len(missing_counts), EXPECTED_MISSING_CODES)
                    self.assertEqual(sum(missing_counts.values()), EXPECTED_MISSING_REFERENCES)
                connection.commit()
                setup_committed = True
                database_guard()
                PostgresStore(connection).provision()

                with self.assertRaisesRegex(INKARBulkError, r"missing=31"):
                    apply_inkar_bulk_import(
                        connection, mapped_sample, SOURCE_ID, lambda row: row, database_guard
                    )
                with connection.cursor() as cursor:
                    cursor.execute("SELECT count(*) FROM public.dashboard_data_de")
                    self.assertEqual(cursor.fetchone()[0], 0)
                    cursor.execute("SELECT count(*) FROM pipeline_meta.mosidi_import_record_map")
                    self.assertEqual(cursor.fetchone()[0], 0)
                    cursor.execute("SELECT count(*) FROM pipeline_meta.mosidi_import_change_history")
                    self.assertEqual(cursor.fetchone()[0], 0)
                connection.rollback()

                first = apply_inkar_bulk_import(
                    connection, mapped_sample, SOURCE_ID, lambda row: row, database_guard,
                    missing_geography="omit_and_delete_owned",
                )
                self.assertEqual(first.status, "applied_with_geography_omissions")
                self.assertEqual(set(first.omitted_geography_codes), set(missing_counts))
                self.assertEqual(
                    (first.source_records, first.accepted_records, first.omitted_geography_records,
                     len(first.omitted_geography_codes), first.added, first.changed, first.deleted,
                     first.omitted_geography_deleted, first.source_absent_deleted),
                    (STAGE_SIZE, STAGE_SIZE - EXPECTED_MISSING_REFERENCES, EXPECTED_MISSING_REFERENCES,
                     EXPECTED_MISSING_CODES, STAGE_SIZE - EXPECTED_MISSING_REFERENCES, 0, 0, 0, 0),
                )
                repeat = apply_inkar_bulk_import(
                    connection, mapped_sample, SOURCE_ID, lambda row: row, database_guard,
                    missing_geography="omit_and_delete_owned",
                )
                self.assertEqual(repeat.status, "applied_with_geography_omissions")
                self.assertEqual(set(repeat.omitted_geography_codes), set(missing_counts))
                self.assertEqual(
                    (repeat.source_records, repeat.accepted_records, repeat.omitted_geography_records,
                     len(repeat.omitted_geography_codes), repeat.added, repeat.changed, repeat.deleted,
                     repeat.omitted_geography_deleted, repeat.source_absent_deleted),
                    (STAGE_SIZE, STAGE_SIZE - EXPECTED_MISSING_REFERENCES, EXPECTED_MISSING_REFERENCES,
                     EXPECTED_MISSING_CODES, 0, 0, 0, 0, 0),
                )
                with connection.cursor() as cursor:
                    cursor.execute("SELECT count(*),count(DISTINCT id),min(id),max(id) FROM public.dashboard_data_de")
                    self.assertEqual(cursor.fetchone(), (STAGE_SIZE - EXPECTED_MISSING_REFERENCES,
                                                         STAGE_SIZE - EXPECTED_MISSING_REFERENCES,
                                                         1, STAGE_SIZE - EXPECTED_MISSING_REFERENCES))
                    cursor.execute("SELECT count(*) FROM pipeline_meta.mosidi_import_record_map WHERE source_id=%s AND active", (SOURCE_ID,))
                    self.assertEqual(cursor.fetchone()[0], STAGE_SIZE - EXPECTED_MISSING_REFERENCES)
                    cursor.execute("SELECT count(*) FROM pipeline_meta.mosidi_import_change_history WHERE source_id=%s AND operation='add'", (SOURCE_ID,))
                    self.assertEqual(cursor.fetchone()[0], STAGE_SIZE - EXPECTED_MISSING_REFERENCES)
                    cursor.execute(
                        'SELECT count(*),bool_and(public.ST_IsValid(geom) AND NOT public.ST_IsEmpty(geom) '
                        'AND public.ST_SRID(geom)=4326) FROM public."Gemeindeebene"'
                    )
                    self.assertEqual(cursor.fetchone(), (len(geometry_codes), True))
                    cursor.execute("SELECT count(*) FROM public.dashboard_data_de WHERE wert_percentile IS NOT NULL")
                    self.assertEqual(cursor.fetchone()[0], 0)
                connection.rollback()

                # Explicit retention keeps every source value, while making the
                # missing geometry count and the affected codes observable.
                retained = apply_inkar_bulk_import(
                    connection, mapped_sample, SOURCE_ID, lambda row: row, database_guard,
                    missing_geography="retain_with_warning",
                )
                self.assertEqual(retained.status, "applied_with_unreferenced_geographies")
                self.assertEqual(set(retained.unreferenced_geography_codes), set(missing_counts))
                self.assertEqual(
                    (retained.source_records, retained.accepted_records,
                     retained.omitted_geography_records, retained.unreferenced_geography_records,
                     retained.added, retained.changed, retained.deleted),
                    (STAGE_SIZE, STAGE_SIZE, 0, EXPECTED_MISSING_REFERENCES,
                     EXPECTED_MISSING_REFERENCES, 0, 0),
                )
                repeat_retained = apply_inkar_bulk_import(
                    connection, mapped_sample, SOURCE_ID, lambda row: row, database_guard,
                    missing_geography="retain_with_warning",
                )
                self.assertEqual((repeat_retained.added, repeat_retained.changed, repeat_retained.deleted,
                                  repeat_retained.unreferenced_geography_records),
                                 (0, 0, 0, EXPECTED_MISSING_REFERENCES))
                with connection.cursor() as cursor:
                    cursor.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source=%s", (SOURCE_ID,))
                    self.assertEqual(cursor.fetchone()[0], STAGE_SIZE)
                    cursor.execute("SELECT count(*) FROM pipeline_meta.mosidi_import_record_map "
                                   "WHERE source_id=%s AND active", (SOURCE_ID,))
                    self.assertEqual(cursor.fetchone()[0], STAGE_SIZE)
                connection.rollback()
            finally:
                try:
                    if setup_committed:
                        connection.rollback()
                        with connection.cursor() as cursor:
                            cursor.execute("DROP SCHEMA IF EXISTS pipeline_meta CASCADE")
                            cursor.execute("DROP TABLE IF EXISTS public.dashboard_data_de")
                            cursor.execute("DROP TABLE IF EXISTS public.\"Gemeindeebene\"")
                            cursor.execute("DROP SEQUENCE IF EXISTS public.dashboard_data_de_id_seq")
                            if not postgis_was_present:
                                cursor.execute("DROP EXTENSION IF EXISTS postgis")
                        connection.commit()
                finally:
                    connection.close()
            self.assertEqual(_verify_dump(dump_stat)[1], dump_stat)


if __name__ == "__main__":
    unittest.main()
