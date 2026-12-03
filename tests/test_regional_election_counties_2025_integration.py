"""Opt-in real-CSV/PostGIS test for the configured 2025 county election sample.

Requires MOSIDI_COUNTY_ELECTION_TEST_DSN for a fresh disposable database on
127.0.0.1:25436 named mosidi_county_election_it_*. Uses the bounded, checked
Landkreise COPY block from the delivered dump. Never starts PostgreSQL; this
test is not a full import or acceptance.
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
EXAMPLE = PROJECT / "examples" / "regional_election_counties_2025.example.json"
ZIP = RUNTIME / "statistik_eingang_20261125" / "14111-01-04-4-B_de_flat.zip"
DUMP = RUNTIME / "auftragseingang_20261125" / "dump_nov_2026.sql"
GEO_PROOF = RUNTIME / "statistik_eingang_20261125" / "WAHL_LANDKREISE_GEO_PRUEFUNG_20261126.json"
EXPECTED_DATA = RUNTIME / "postgresql_test" / "data"
TEMP_ROOT = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())
COPY_START = 146_435_170  # first data line following the checked Landkreise header
COPY_END = 163_636_417  # byte after the checked COPY terminator
COPY_ROWS = 433
COPY_ROW_LIMIT = 64 * 1024 * 1024
SOURCE_ID = "regionalstatistik:14111-01-04-4-B:landkreise:2025"
EXPECTED_CONFIG_SHA256 = "95536caeab82fddbbdd0f39a3b9492a468507f85be6b88ce1f0f01b0d55870c7"
EXPECTED_CONFIG_CANONICAL_SHA256 = "620d8123ddb4610df1935995ad6405ec54e74402a0bee57d10e64602ce9e1c70"
EXPECTED_COPY_SHA256 = "210dee1a3fad26129a3df9628a87c338297a17435881b451cebd0cad1c13fa5c"

_DSN = os.environ.get("MOSIDI_COUNTY_ELECTION_TEST_DSN")
_DB: dict[str, str] = {}
_DSN_PARSE_ERROR = False
if _DSN and conninfo_to_dict:
    try:
        _DB = conninfo_to_dict(_DSN)
    except Exception:
        _DSN_PARSE_ERROR = True


def _safe_test_endpoint() -> bool:
    return bool(_DB and not _DSN_PARSE_ERROR and _DB.get("host") == "127.0.0.1"
                and _DB.get("port") == "25436"
                and _DB.get("dbname", "").startswith("mosidi_county_election_it_"))


def _guard() -> None:
    if not TEMP_ROOT.is_dir():
        raise AssertionError("Approved D: test-temp root is unavailable")
    CallableGuard([TEMP_ROOT])()


def _sha256(path: Path, guard) -> tuple[str, int]:
    digest, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
            if size % (16 * 1024 * 1024) < len(chunk):
                guard()
    return digest.hexdigest(), size


def _verify_inputs() -> tuple[dict, tuple[int, int]]:
    proof = json.loads(GEO_PROOF.read_text(encoding="utf-8"))
    stat = DUMP.stat()
    if (proof.get("schema") != "mosidi-election-county-geometry-check-v1"
            or proof.get("status") != "complete"
            or proof.get("copy_rows") != COPY_ROWS
            or proof.get("configured_codes") != 398
            or proof.get("single_reference_codes") != 398
            or proof.get("geometries_valid") != 398
            or proof.get("geometries_unsafe") != 0
            or proof.get("geometries_malformed") != 0
            or proof.get("copy_start") != COPY_START or proof.get("copy_end") != COPY_END
            or proof.get("copy_sha256") != EXPECTED_COPY_SHA256
            or proof.get("config_sha256") != EXPECTED_CONFIG_SHA256
            or proof.get("dump_size") != stat.st_size or proof.get("dump_mtime_ns") != stat.st_mtime_ns):
        raise AssertionError("County geometry proof or original dump identity changed")
    config = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    canonical = json.dumps(config, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    if hashlib.sha256(canonical).hexdigest() != EXPECTED_CONFIG_CANONICAL_SHA256:
        raise AssertionError("County example mapping differs from the checked geography audit")
    return proof, (stat.st_size, stat.st_mtime_ns)


def _copy_county_geometries(cursor, expected_stat: tuple[int, int], codes: set[str], guard) -> None:
    seen: set[str] = set()
    rows = 0
    digest, consumed = hashlib.sha256(), 0
    guard()
    cursor.execute("CREATE TEMP TABLE mosidi_county_geom_hex(ags text PRIMARY KEY,geom_hex text NOT NULL) ON COMMIT DROP")
    with DUMP.open("rb") as stream:
        stream.seek(COPY_START)
        with cursor.copy("COPY pg_temp.mosidi_county_geom_hex(ags,geom_hex) FROM STDIN") as writer:
            while stream.tell() < COPY_END:
                line = stream.readline(COPY_ROW_LIMIT + 1)
                if not line or len(line) > COPY_ROW_LIMIT or stream.tell() > COPY_END:
                    raise AssertionError("County COPY row is missing or exceeds its byte bound")
                digest.update(line)
                consumed += len(line)
                if line.rstrip(b"\r\n") == b"\\.":
                    break
                fields = line.rstrip(b"\r\n").split(b"\t")
                if len(fields) != 28:
                    raise AssertionError("County COPY row differs from the checked table shape")
                try:
                    geom_hex, gf, ags = fields[1].decode("ascii"), fields[5].decode("ascii"), fields[9].decode("ascii")
                except UnicodeDecodeError as exc:
                    raise AssertionError("County geometry keys are not ASCII") from exc
                if ags in codes and gf == "4":
                    if ags in seen or not geom_hex or len(geom_hex) % 2 or not re.fullmatch(r"[0-9a-fA-F]+", geom_hex):
                        raise AssertionError("Configured county has duplicate or malformed land geometry")
                    raw = bytes.fromhex(geom_hex)
                    if len(raw) < 9 or raw[0] not in (0, 1):
                        raise AssertionError("County EWKB header is invalid")
                    order = "little" if raw[0] == 1 else "big"
                    type_word = int.from_bytes(raw[1:5], order)
                    srid = int.from_bytes(raw[5:9], order) if type_word & 0x20000000 else None
                    if type_word & 0xFF != 6 or srid != 4326:
                        raise AssertionError("County geometry is not MultiPolygon EWKB/4326")
                    writer.write_row((ags, geom_hex))
                    seen.add(ags)
                rows += 1
                if rows % 32 == 0:
                    guard()
            if stream.tell() != COPY_END or line.rstrip(b"\r\n") != b"\\.":
                raise AssertionError("County COPY terminator differs from checked range")
    _guard_dump_unchanged(expected_stat)
    if rows != COPY_ROWS or seen != codes or consumed != COPY_END - COPY_START or digest.hexdigest() != EXPECTED_COPY_SHA256:
        raise AssertionError("Bounded county COPY is incomplete or changed")
    cursor.execute('INSERT INTO public."Landkreise"(ags,gf,geom) SELECT ags,4,public.ST_GeomFromEWKB(decode(geom_hex,\'hex\')) FROM pg_temp.mosidi_county_geom_hex')
    cursor.execute('SELECT count(*),count(DISTINCT ags),bool_and(gf=4 AND ST_GeometryType(geom)=\'ST_MultiPolygon\' AND ST_IsValid(geom) AND NOT ST_IsEmpty(geom) AND ST_SRID(geom)=4326) FROM public."Landkreise"')
    if cursor.fetchone() != (398, 398, True):
        raise AssertionError("Inserted county geometries are incomplete or invalid")


def _guard_dump_unchanged(expected_stat: tuple[int, int]) -> None:
    stat = DUMP.stat()
    if (stat.st_size, stat.st_mtime_ns) != expected_stat:
        raise AssertionError("Original dump changed during bounded geometry read")


def _assert_fresh_database(connection, db_name: str) -> bool:
    with connection.cursor() as cursor:
        cursor.execute("SELECT current_database(),host(inet_server_addr()),inet_server_port()")
        if cursor.fetchone() != (db_name, "127.0.0.1", 25436):
            raise AssertionError("Connected endpoint is not the named local test database")
        cursor.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()")
        if cursor.fetchone()[0]:
            raise AssertionError("Test database has another active session")
        cursor.execute("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f','S') AND NOT EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid WHERE d.classid='pg_class'::regclass AND d.objid=c.oid AND d.deptype='e')")
        if cursor.fetchone()[0]:
            raise AssertionError("Test database contains pre-existing public relations")
        cursor.execute("SELECT count(*) FROM pg_namespace n WHERE n.nspname NOT IN ('pg_catalog','pg_toast','information_schema','public') AND NOT EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid WHERE d.classid='pg_namespace'::regclass AND d.objid=n.oid AND d.deptype='e')")
        if cursor.fetchone()[0]:
            raise AssertionError("Test database contains a pre-existing application schema")
        cursor.execute("SELECT to_regnamespace('pipeline_meta'), EXISTS(SELECT 1 FROM pg_extension WHERE extname='postgis')")
        schema, postgis = cursor.fetchone()
        if schema is not None:
            raise AssertionError("Test database already contains importer state")
        cursor.execute("SELECT extname FROM pg_extension ORDER BY extname")
        if set(row[0] for row in cursor.fetchall()) - {"plpgsql", "postgis"}:
            raise AssertionError("Unexpected extension in test database")
        return bool(postgis)


def _database_guard(connection):
    with connection.cursor() as cursor:
        cursor.execute("SHOW data_directory")
        raw_path = cursor.fetchone()[0]
        cursor.execute("SHOW temp_tablespaces")
        tablespaces = cursor.fetchone()[0]
    if tablespaces.strip() or not isinstance(raw_path, str) or not re.match(r"^[A-Za-z]:[\\/]", raw_path):
        raise AssertionError("Database uses unmonitored tablespace or nonlocal storage")
    data_dir = Path(raw_path.replace("/", "\\")).resolve(strict=True)
    expected = EXPECTED_DATA.resolve(strict=True)
    if data_dir != expected or not data_dir.is_dir():
        raise AssertionError("PostgreSQL is not the isolated HOME test cluster")
    for name in ("pg_wal", "pg_tblspc"):
        item = data_dir / name
        if not item.is_dir() or item.is_symlink() or getattr(item, "is_junction", lambda: False)() or item.resolve(strict=True) != item or item.stat().st_dev != data_dir.stat().st_dev:
            raise AssertionError(f"PostgreSQL {name} is linked or outside the measured volume")
    if any((data_dir / "pg_tblspc").iterdir()):
        raise AssertionError("PostgreSQL cluster has an unmonitored tablespace")
    return CallableGuard([TEMP_ROOT, data_dir])


@unittest.skipUnless(psycopg and _DSN, "requires explicit MOSIDI_COUNTY_ELECTION_TEST_DSN")
class CountyElection2025IntegrationTests(unittest.TestCase):
    def test_398_counties_3980_values_and_repeat(self):
        if not _safe_test_endpoint():
            self.fail("DSN must identify local 127.0.0.1:25436 mosidi_county_election_it_* database")
        if not TEMP_ROOT.is_dir() or not EXAMPLE.is_file() or not ZIP.is_file() or not DUMP.is_file() or not GEO_PROOF.is_file():
            self.fail("Required checked local input or approved test-temp root is missing")
        proof, dump_stat = _verify_inputs()
        config = json.loads(EXAMPLE.read_text(encoding="utf-8"))
        self.assertEqual(len(config.get("sources", [])), 1)
        template = copy.deepcopy(config["sources"][0])
        self.assertEqual(template["id"], SOURCE_ID)
        self.assertEqual(template["mapping"]["source_id"], SOURCE_ID)
        self.assertEqual(template["mapping"]["granularity"], "Landkreise")
        codes = set(template["mapping"]["filters"]["1_variable_attribute_code"])
        self.assertEqual(len(codes), 398)
        self.assertEqual(len(template["mapping"]["indicator_fields"]), 5)
        source_hash, source_size = _sha256(ZIP, _guard)
        source_stat = ZIP.stat()
        connection = psycopg.connect(_DSN, connect_timeout=15)
        try:
            postgis = _assert_fresh_database(connection, _DB["dbname"])
            database_guard = _database_guard(connection)
            database_guard()
            with connection.cursor() as cursor:
                if not postgis:
                    cursor.execute("CREATE EXTENSION postgis")
                cursor.execute("CREATE SEQUENCE public.dashboard_data_de_id_seq AS integer")
                cursor.execute("CREATE TABLE public.dashboard_data_de(indikator text,kennziffer text,wert numeric,zeitbezug integer,granularity varchar(50),source varchar(200),data_type varchar(50),wert_percentile double precision,id integer DEFAULT nextval('public.dashboard_data_de_id_seq'::regclass) PRIMARY KEY)")
                cursor.execute("ALTER SEQUENCE public.dashboard_data_de_id_seq OWNED BY public.dashboard_data_de.id")
                cursor.execute('CREATE TABLE public."Landkreise"(ags text PRIMARY KEY,gf integer NOT NULL,geom geometry(MultiPolygon,4326) NOT NULL)')
                _copy_county_geometries(cursor, dump_stat, codes, database_guard)
            connection.commit()
            database_guard()
            store = PostgresStore(connection)
            store.provision()
            checked_store = CSVGeographyCheckedStore(store, connection)
            with tempfile.TemporaryDirectory(prefix="mosidi-county-election-", dir=TEMP_ROOT) as temp_name:
                temp = Path(temp_name)
                def run_once(label: str) -> dict:
                    plan = copy.deepcopy(template)
                    plan["source"]["path"] = str(ZIP)
                    plan["stage_path"] = str((temp / f"{label}.jsonl.gz").resolve())
                    report_path = (temp / f"{label}-report.json").resolve()
                    report = run_regional_sources([plan], checked_store, database_guard, report_destination=report_path)
                    self.assertTrue(report_path.is_file())
                    self.assertEqual(json.loads(report_path.read_text(encoding="utf-8")), report)
                    self.assertEqual(len(report["sources"]), 1)
                    return report["sources"][0]
                first = run_once("first")
                self.assertEqual(first["status"], "success")
                self.assertEqual((first["input_rows"], first["filtered_rows"], first["skipped_rows"], first["quality_counts"]),
                                 (49230, 45250, 0, {"e": 3980}))
                self.assertEqual((first["geography_mapped"], first["added"], first["changed"], first["deleted"]), (0, 3980, 0, 0))
                repeated = run_once("repeat")
                self.assertEqual(repeated["status"], "success")
                self.assertEqual((repeated["geography_mapped"], repeated["added"], repeated["changed"], repeated["deleted"]), (0, 0, 0, 0))
            database_guard()
            with connection.cursor() as cursor:
                cursor.execute("SELECT count(*),count(DISTINCT (indikator,kennziffer,zeitbezug,source)) FROM public.dashboard_data_de WHERE source=%s", (SOURCE_ID,))
                self.assertEqual(cursor.fetchone(), (3980, 3980))
                cursor.execute("SELECT count(DISTINCT kennziffer),count(DISTINCT indikator),count(*) FILTER (WHERE wert_percentile IS NOT NULL) FROM public.dashboard_data_de WHERE source=%s", (SOURCE_ID,))
                self.assertEqual(cursor.fetchone(), (398, 10, 0))
                cursor.execute('SELECT count(*),count(DISTINCT ags),bool_and(gf=4 AND ST_GeometryType(geom)=\'ST_MultiPolygon\' AND ST_IsValid(geom) AND NOT ST_IsEmpty(geom) AND ST_SRID(geom)=4326) FROM public."Landkreise"')
                self.assertEqual(cursor.fetchone(), (398, 398, True))
            self.assertEqual((ZIP.stat().st_size, ZIP.stat().st_mtime_ns), (source_stat.st_size, source_stat.st_mtime_ns))
            self.assertEqual(_sha256(ZIP, database_guard), (source_hash, source_size))
            self.assertEqual((DUMP.stat().st_size, DUMP.stat().st_mtime_ns), dump_stat)
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
