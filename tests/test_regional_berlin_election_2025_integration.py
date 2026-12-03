"""Opt-in local PostGIS integration for the supplied Berlin 2025 election ZIP.

Requires MOSIDI_BERLIN_ELECTION_TEST_DSN for a fresh disposable database on
127.0.0.1:25436 named mosidi_berlin_election_it_*. Uses the delivered 12 real
Bezirke geometries from the bounded COPY block in the local dump. No server is
started, no network is used, and this is not production acceptance.
"""
from __future__ import annotations

import copy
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
except ImportError:  # pragma: no cover - opt-in QGIS/PostgreSQL runtime
    psycopg = None
    conninfo_to_dict = None

from mosidi_importservice.postgres_store import PostgresStore
from mosidi_importservice.municipality_reference import CSVGeographyCheckedStore
from mosidi_importservice.regional_cli import CallableGuard
from mosidi_importservice.regional_pipeline import run_regional_sources


RUNTIME = Path(os.environ.get("MOSIDI_TEST_RUNTIME") or (Path(__file__).resolve().parents[2] / "_HOME_RUNTIME"))
PROJECT = RUNTIME.parent / "mosidi-importservice"
EXAMPLE = PROJECT / "examples" / "regional_election_berlin_2025.example.json"
ZIP = RUNTIME / "statistik_eingang_20261125" / "14111-01-04-4-B_de_flat.zip"
DUMP = RUNTIME / "auftragseingang_20261125" / "dump_nov_2026.sql"
DUMP_PROOF = RUNTIME / "inkar_eingang_20261126" / "INKAR_DUMP_GEOMETRY_COMPARE_20261126.json"
EXPECTED_DATA = RUNTIME / "postgresql_test" / "data"
TEMP_ROOT = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())
COPY_START = 56_462  # first data line after COPY public."Bezirke" header
COPY_END = 952_709  # byte immediately after the COPY terminator
COPY_ROWS = 12
COPY_ROW_LIMIT = 8 * 1024 * 1024
SOURCE_ID = "regionalstatistik:14111-01-04-4-B:berlin-bezirke:2025"
DISTRICT_CODES = {f"{number:02d}" for number in range(1, 13)}

_DSN = os.environ.get("MOSIDI_BERLIN_ELECTION_TEST_DSN")
_DB: dict[str, str] = {}
_DSN_PARSE_ERROR = False
if _DSN and conninfo_to_dict:
    try:
        _DB = conninfo_to_dict(_DSN)
    except Exception:
        _DSN_PARSE_ERROR = True


def _safe_test_endpoint() -> bool:
    return bool(
        _DB and not _DSN_PARSE_ERROR
        and _DB.get("host") == "127.0.0.1"
        and _DB.get("port") == "25436"
        and _DB.get("dbname", "").startswith("mosidi_berlin_election_it_")
    )


def _guard() -> None:
    if not TEMP_ROOT.is_dir():
        raise AssertionError("Approved D: test-temp root is unavailable")
    CallableGuard([TEMP_ROOT])()


def _sha256(path: Path, guard) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
            if size % (16 * 1024 * 1024) < len(chunk):
                guard()
    return digest.hexdigest(), size


def _verify_dump(expected_stat: tuple[int, int] | None = None) -> tuple[dict, tuple[int, int]]:
    proof = json.loads(DUMP_PROOF.read_text(encoding="utf-8"))
    stat = DUMP.stat()
    expected = proof.get("file_stat", {})
    current = (stat.st_size, stat.st_mtime_ns)
    if (proof.get("schema") != "mosidi-inkar-dump-geometry-compare-v1"
            or proof.get("source_file") != str(DUMP)
            or proof.get("stage_marker_complete") is not True
            or proof.get("copy", {}).get("copy_closed") is not True
            or expected.get("unchanged") is not True
            or current != (expected.get("size_after"), expected.get("mtime_ns_after"))
            or (expected_stat is not None and current != expected_stat)):
        raise AssertionError("Original dump differs from the checked local source")
    return proof, current


def _copy_district_geometries(cursor, expected_stat: tuple[int, int], proof: dict, guard) -> set[str]:
    codes: set[str] = set()
    rows = 0
    consumed = 0
    digest = hashlib.sha256()
    guard()
    cursor.execute(
        "CREATE TEMP TABLE mosidi_berlin_district_geom_hex "
        "(nationalco text PRIMARY KEY, geom_hex text NOT NULL) ON COMMIT DROP"
    )
    with DUMP.open("rb") as stream:
        stream.seek(COPY_START)
        with cursor.copy(
            "COPY pg_temp.mosidi_berlin_district_geom_hex(nationalco,geom_hex) FROM STDIN"
        ) as copy_writer:
            while stream.tell() < COPY_END:
                line = stream.readline(COPY_ROW_LIMIT + 1)
                if not line or len(line) > COPY_ROW_LIMIT or stream.tell() > COPY_END:
                    raise AssertionError("District COPY row is absent or exceeds its bound")
                digest.update(line)
                consumed += len(line)
                if line.rstrip(b"\r\n") == b"\\.":
                    break
                fields = line.rstrip(b"\r\n").split(b"\t")
                if len(fields) != 8:
                    raise AssertionError("District COPY field count differs from the checked header")
                try:
                    geom_hex = fields[1].decode("ascii")
                    nationalco = fields[3].decode("ascii")
                except UnicodeDecodeError as exc:
                    raise AssertionError("District geometry or code is not ASCII") from exc
                if nationalco not in DISTRICT_CODES or nationalco in codes:
                    raise AssertionError("District COPY has an unexpected or duplicate code")
                if (not geom_hex or len(geom_hex) % 2
                        or not re.fullmatch(r"[0-9a-fA-F]+", geom_hex)):
                    raise AssertionError("District EWKB is not bounded hexadecimal")
                raw = bytes.fromhex(geom_hex)
                if len(raw) < 9 or raw[0] not in (0, 1):
                    raise AssertionError("District EWKB header is invalid")
                order = "little" if raw[0] == 1 else "big"
                type_word = int.from_bytes(raw[1:5], order)
                srid = int.from_bytes(raw[5:9], order) if type_word & 0x20000000 else None
                if type_word & 0xFF != 6 or srid != 4326:
                    raise AssertionError("District geometry is not MultiPolygon EWKB in SRID 4326")
                copy_writer.write_row((nationalco, geom_hex))
                codes.add(nationalco)
                rows += 1
                if rows % 4 == 0:
                    guard()
            if stream.tell() != COPY_END or line.rstrip(b"\r\n") != b"\\.":
                raise AssertionError("District COPY terminator differs from the bounded source range")
    guard()
    _verify_dump(expected_stat)
    if rows != COPY_ROWS or codes != DISTRICT_CODES:
        raise AssertionError("District COPY does not contain exactly the twelve mapped Bezirke")

    # Verify the bounded original bytes stayed stable while they were read.
    check = hashlib.sha256()
    with DUMP.open("rb") as stream:
        stream.seek(COPY_START)
        remaining = COPY_END - COPY_START
        while remaining:
            block = stream.read(min(1024 * 1024, remaining))
            if not block:
                raise AssertionError("District COPY range ended early on recheck")
            check.update(block)
            remaining -= len(block)
    if check.digest() != digest.digest() or consumed != COPY_END - COPY_START:
        raise AssertionError("District COPY bytes changed during test preparation")
    cursor.execute(
        'INSERT INTO public."Bezirke"(nationalco,geom) '
        "SELECT nationalco,public.ST_GeomFromEWKB(decode(geom_hex,'hex')) "
        "FROM pg_temp.mosidi_berlin_district_geom_hex"
    )
    cursor.execute(
        'SELECT count(*),count(DISTINCT nationalco),bool_and('
        "ST_GeometryType(geom)='ST_MultiPolygon' AND public.ST_IsValid(geom) "
        "AND NOT public.ST_IsEmpty(geom) AND public.ST_SRID(geom)=4326) "
        'FROM public."Bezirke"'
    )
    if cursor.fetchone() != (12, 12, True):
        raise AssertionError("Loaded district geometries are incomplete or invalid")
    return codes


def _assert_fresh_database(connection, db_name: str) -> bool:
    with connection.cursor() as cursor:
        cursor.execute("SELECT current_database(),host(inet_server_addr()),inet_server_port()")
        if cursor.fetchone() != (db_name, "127.0.0.1", 25436):
            raise AssertionError("Connected endpoint is not the explicit local test database")
        cursor.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()")
        if cursor.fetchone()[0] != 0:
            raise AssertionError("Test database has another active session")
        cursor.execute(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f','S') "
            "AND NOT EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid "
            "WHERE d.classid='pg_class'::regclass AND d.objid=c.oid AND d.deptype='e')"
        )
        if cursor.fetchone()[0] != 0:
            raise AssertionError("Test database contains pre-existing public relations")
        cursor.execute(
            "SELECT count(*) FROM pg_namespace n WHERE n.nspname NOT IN "
            "('pg_catalog','pg_toast','information_schema','public') AND NOT EXISTS ("
            "SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid "
            "WHERE d.classid='pg_namespace'::regclass AND d.objid=n.oid AND d.deptype='e')"
        )
        if cursor.fetchone()[0] != 0:
            raise AssertionError("Test database contains a pre-existing application schema")
        cursor.execute("SELECT to_regnamespace('pipeline_meta'), EXISTS(SELECT 1 FROM pg_extension WHERE extname='postgis')")
        schema, postgis = cursor.fetchone()
        if schema is not None:
            raise AssertionError("Test database already contains importer state")
        cursor.execute("SELECT extname FROM pg_extension ORDER BY extname")
        extensions = {row[0] for row in cursor.fetchall()}
        if extensions - {"plpgsql", "postgis"}:
            raise AssertionError("Test database contains an unexpected extension")
        return bool(postgis)


def _database_guard(connection):
    with connection.cursor() as cursor:
        cursor.execute("SHOW data_directory")
        raw_path = cursor.fetchone()[0]
        cursor.execute("SHOW temp_tablespaces")
        temp_tablespaces = cursor.fetchone()[0]
    if temp_tablespaces.strip() or not isinstance(raw_path, str) or not re.match(r"^[A-Za-z]:[\\/]", raw_path):
        raise AssertionError("Test database uses an unmonitored tablespace or non-local data path")
    data_dir = Path(raw_path.replace("/", "\\")).resolve(strict=True)
    expected = EXPECTED_DATA.resolve(strict=True)
    if data_dir != expected or not data_dir.is_dir():
        raise AssertionError("PostgreSQL data directory is not the existing isolated test cluster")
    for name in ("pg_wal", "pg_tblspc"):
        item = data_dir / name
        if (not item.is_dir() or item.is_symlink()
                or getattr(item, "is_junction", lambda: False)()
                or item.resolve(strict=True) != item
                or item.stat().st_dev != data_dir.stat().st_dev):
            raise AssertionError(f"PostgreSQL {name} is linked or outside the measured volume")
    if any((data_dir / "pg_tblspc").iterdir()):
        raise AssertionError("PostgreSQL test cluster has a configured tablespace")
    return CallableGuard([TEMP_ROOT, data_dir])


@unittest.skipUnless(psycopg and _DSN, "requires explicit MOSIDI_BERLIN_ELECTION_TEST_DSN")
class BerlinElection2025IntegrationTests(unittest.TestCase):
    def test_120_mapped_records_with_real_district_geometries_and_repeat(self):
        if not _safe_test_endpoint():
            self.fail("DSN must explicitly identify the local 127.0.0.1:25436 mosidi_berlin_election_it_* database")
        if not TEMP_ROOT.is_dir() or not EXAMPLE.is_file() or not ZIP.is_file() or not DUMP.is_file():
            self.fail("Required local input or approved test-temp directory is missing")
        source_hash, source_size = _sha256(ZIP, _guard)
        source_stat = ZIP.stat()
        proof, dump_stat = _verify_dump()
        self.assertEqual(proof["source_file"], str(DUMP))

        config = json.loads(EXAMPLE.read_text(encoding="utf-8"))
        self.assertEqual(len(config.get("sources", [])), 1)
        plan_template = copy.deepcopy(config["sources"][0])
        self.assertEqual(plan_template["id"], SOURCE_ID)
        plan_template["source"]["path"] = str(ZIP)
        crosswalk = plan_template["mapping"]["geo_crosswalk"]["entries"]
        self.assertEqual(len(crosswalk), 12)
        self.assertEqual(len({entry["source"] for entry in crosswalk}), 12)
        self.assertEqual({entry["target"] for entry in crosswalk}, DISTRICT_CODES)

        connection = psycopg.connect(_DSN, connect_timeout=15)
        try:
            postgis_present = _assert_fresh_database(connection, _DB["dbname"])
            database_guard = _database_guard(connection)
            database_guard()
            with connection.cursor() as cursor:
                if not postgis_present:
                    cursor.execute("CREATE EXTENSION postgis")
                cursor.execute("CREATE SEQUENCE public.dashboard_data_de_id_seq AS integer")
                cursor.execute(
                    "CREATE TABLE public.dashboard_data_de ("
                    "indikator text, kennziffer text, wert numeric, zeitbezug integer, "
                    "granularity varchar(50), source varchar(200), data_type varchar(50), "
                    "wert_percentile double precision, "
                    "id integer DEFAULT nextval('public.dashboard_data_de_id_seq'::regclass) PRIMARY KEY)"
                )
                cursor.execute("ALTER SEQUENCE public.dashboard_data_de_id_seq OWNED BY public.dashboard_data_de.id")
                cursor.execute(
                    'CREATE TABLE public."Bezirke"('
                    "nationalco varchar(2) PRIMARY KEY, geom geometry(MultiPolygon,4326) NOT NULL)"
                )
                _copy_district_geometries(cursor, dump_stat, proof, database_guard)
            connection.commit()
            database_guard()
            store = PostgresStore(connection)
            store.provision()
            checked_store = CSVGeographyCheckedStore(store, connection)

            with tempfile.TemporaryDirectory(prefix="mosidi-berlin-election-", dir=TEMP_ROOT) as temp_name:
                temp = Path(temp_name)

                def run_once(label: str) -> dict:
                    plan = copy.deepcopy(plan_template)
                    plan["stage_path"] = str((temp / f"{label}.jsonl.gz").resolve())
                    report_path = (temp / f"{label}-report.json").resolve()
                    result = run_regional_sources([plan], checked_store, database_guard,
                                                  report_destination=report_path)
                    self.assertTrue(report_path.is_file())
                    self.assertEqual(json.loads(report_path.read_text(encoding="utf-8")), result)
                    self.assertEqual(len(result["sources"]), 1)
                    return result["sources"][0]

                first = run_once("first")
                self.assertEqual((first["status"], first["input_rows"], first["filtered_rows"],
                                  first["skipped_rows"], first["geography_mapped"],
                                  first["quality_counts"], first["added"], first["changed"], first["deleted"]),
                                 ("success", 49_230, 49_110, 0, 120, {"e": 120}, 120, 0, 0))
                repeated = run_once("repeat")
                self.assertEqual((repeated["status"], repeated["input_rows"], repeated["filtered_rows"],
                                  repeated["skipped_rows"], repeated["geography_mapped"],
                                  repeated["added"], repeated["changed"], repeated["deleted"]),
                                 ("success", 49_230, 49_110, 0, 120, 0, 0, 0))

            database_guard()
            with connection.cursor() as cursor:
                cursor.execute("SELECT count(*),count(DISTINCT (indikator,kennziffer,zeitbezug,source)) "
                               "FROM public.dashboard_data_de WHERE source=%s", (SOURCE_ID,))
                self.assertEqual(cursor.fetchone(), (120, 120))
                cursor.execute("SELECT count(DISTINCT kennziffer) FROM public.dashboard_data_de WHERE source=%s",
                               (SOURCE_ID,))
                self.assertEqual(cursor.fetchone()[0], 12)
                cursor.execute("SELECT array_agg(DISTINCT kennziffer ORDER BY kennziffer) "
                               "FROM public.dashboard_data_de WHERE source=%s", (SOURCE_ID,))
                self.assertEqual(set(cursor.fetchone()[0]), DISTRICT_CODES)
                cursor.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source=%s AND wert_percentile IS NOT NULL",
                               (SOURCE_ID,))
                self.assertEqual(cursor.fetchone()[0], 0)
                cursor.execute('SELECT count(*),count(DISTINCT nationalco),bool_and('
                               "ST_GeometryType(geom)='ST_MultiPolygon' AND ST_IsValid(geom) "
                               "AND NOT ST_IsEmpty(geom) AND ST_SRID(geom)=4326) FROM public.\"Bezirke\"")
                self.assertEqual(cursor.fetchone(), (12, 12, True))
            self.assertEqual((ZIP.stat().st_size, ZIP.stat().st_mtime_ns),
                             (source_stat.st_size, source_stat.st_mtime_ns))
            self.assertEqual(_sha256(ZIP, database_guard), (source_hash, source_size))
            self.assertEqual((DUMP.stat().st_size, DUMP.stat().st_mtime_ns), dump_stat)
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
