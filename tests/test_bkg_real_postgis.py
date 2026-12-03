"""Opt-in end-to-end BKG repair test against a disposable local PostGIS DB.

The operator supplies the pinned BKG GeoPackage and a JSON list of the 32
eight-digit test AGS values. This module never downloads data or creates,
starts, or removes a database. The dedicated database lifecycle belongs to
the external test controller.
"""
from __future__ import annotations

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
from mosidi_importservice.inkar_bulk import apply_inkar_bulk_import
from mosidi_importservice.postgres_store import PostgresStore
from mosidi_importservice.staging import stage_records


_ENV_DSN = "MOSIDI_BKG_TEST_DSN"
_ENV_GPKG = "MOSIDI_BKG_TEST_GPKG"
_ENV_AGS = "MOSIDI_BKG_TEST_AGS_JSON"
_ENV_NAMES = (_ENV_DSN, _ENV_GPKG, _ENV_AGS)
_DB_NAME = re.compile(r"^mosidi_bkg_it_[a-z0-9][a-z0-9_]{0,40}$")
_AGS_PATTERN = re.compile(r"^[0-9]{8}$")
_OPTED_IN = any(os.environ.get(name) for name in _ENV_NAMES)


def _validate_endpoint(parts: dict[str, str]) -> str:
    """Return the allowed database name or reject any non-isolated endpoint."""
    host = parts.get("host", "")
    port = parts.get("port", "")
    database = parts.get("dbname", "")
    if host != "127.0.0.1" or port != "25436" or not _DB_NAME.fullmatch(database):
        raise ValueError(
            "BKG integration requires host 127.0.0.1, port 25436, and a "
            "database named mosidi_bkg_it_<unique-suffix>"
        )
    return database


def _load_ags_json(path: Path) -> tuple[str, ...]:
    """Read the explicitly supplied JSON list; never embed project AGS values."""
    path = Path(path)
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise ValueError("AGS JSON must be an existing absolute, non-symlink file")
    try:
        values = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ValueError("AGS JSON is unreadable or invalid") from exc
    return _validate_ags_values(values)


def _validate_ags_values(values: object) -> tuple[str, ...]:
    """Validate already-decoded JSON without exposing or embedding project data."""
    if (type(values) is not list or len(values) != 32
            or any(not isinstance(value, str) or not _AGS_PATTERN.fullmatch(value)
                   for value in values)
            or len(set(values)) != 32):
        raise ValueError("AGS JSON must be a list of exactly 32 unique eight-digit strings")
    return tuple(values)


def _read_opt_in() -> tuple[str, Path, tuple[str, ...]]:
    configured = {name: os.environ.get(name) for name in _ENV_NAMES}
    if any(not value for value in configured.values()):
        raise RuntimeError("Set all three MOSIDI_BKG_TEST_* environment variables")
    if conninfo_to_dict is None:
        raise RuntimeError("psycopg 3 is required for the opt-in PostGIS test")
    dsn = configured[_ENV_DSN]
    assert dsn is not None
    _validate_endpoint(conninfo_to_dict(dsn))
    gpkg = Path(configured[_ENV_GPKG] or "")
    if not gpkg.is_absolute() or gpkg.is_symlink() or not gpkg.is_file():
        raise RuntimeError("BKG GeoPackage must be an existing absolute, non-symlink file")
    ags_path = Path(configured[_ENV_AGS] or "")
    return dsn, gpkg, _load_ags_json(ags_path)


def _identity_mapper(record: Record) -> Record:
    return record


class BKGTestInputTests(unittest.TestCase):
    def test_endpoint_is_limited_to_disposable_loopback_database(self):
        self.assertEqual(_validate_endpoint({
            "host": "127.0.0.1", "port": "25436", "dbname": "mosidi_bkg_it_local1",
        }), "mosidi_bkg_it_local1")
        for endpoint in (
            {"host": "localhost", "port": "25436", "dbname": "mosidi_bkg_it_local1"},
            {"host": "127.0.0.1", "port": "5432", "dbname": "mosidi_bkg_it_local1"},
            {"host": "127.0.0.1", "port": "25436", "dbname": "postgres"},
        ):
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                _validate_endpoint(endpoint)

    def test_ags_input_requires_32_unique_eight_digit_strings(self):
        values = [f"{index:08d}" for index in range(32)]
        self.assertEqual(_validate_ags_values(values), tuple(values))
        for invalid in (values[:-1], values + [values[0]], values[:-1] + [10000000]):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                _validate_ags_values(invalid)


@unittest.skipUnless(_OPTED_IN, "set the three MOSIDI_BKG_TEST_* variables to opt in")
class BKGRealPostGISTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsn, cls.gpkg, cls.ags = _read_opt_in()
        cls.connection = psycopg.connect(cls.dsn)
        try:
            with cls.connection.cursor() as cursor:
                cursor.execute("SELECT current_database(), host(inet_server_addr()), inet_server_port()")
                database, host, port = cursor.fetchone()
                if database != _validate_endpoint(conninfo_to_dict(cls.dsn)) or host != "127.0.0.1" or port != 25436:
                    raise RuntimeError("Connected PostGIS endpoint differs from the explicitly allowed test DSN")
                cursor.execute(
                    "SELECT to_regclass('public.dashboard_data_de'), "
                    "to_regclass('public.\"Gemeindeebene\"'), to_regnamespace('pipeline_meta')"
                )
                if any(value is not None for value in cursor.fetchone()):
                    raise RuntimeError("Refusing a database that already contains MOSIDI target objects")
                cursor.execute("CREATE EXTENSION IF NOT EXISTS postgis")
                cursor.execute(
                    "CREATE TABLE public.dashboard_data_de ("
                    "id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
                    "indikator text NOT NULL, kennziffer text NOT NULL, wert numeric NOT NULL, "
                    "zeitbezug integer NOT NULL, granularity varchar(50) NOT NULL, "
                    "source varchar(200) NOT NULL, data_type varchar(50))"
                )
                cursor.execute(
                    'CREATE TABLE public."Gemeindeebene" ('
                    "id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
                    "ags varchar(8) NOT NULL, ars varchar(12) NOT NULL, gen varchar(60) NOT NULL, "
                    "gf integer NOT NULL, geom geometry(MultiPolygon,4326) NOT NULL)"
                )
                cursor.execute(
                    'INSERT INTO public."Gemeindeebene" (ags,ars,gen,gf,geom) VALUES '
                    "('99000001','990000000001','unbeteiligter Bestand',4,"
                    "ST_Multi(ST_GeomFromText('POLYGON((13 52,13.01 52,13.01 52.01,13 52))',4326)))"
                )
                cursor.execute(
                    "INSERT INTO public.dashboard_data_de "
                    "(indikator,kennziffer,wert,zeitbezug,granularity,source) VALUES "
                    "('old municipality','99000001',1,2022,'Gemeindeebene','INKAR'),"
                    "('old district','99000001',2,2022,'Landkreise','INKAR'),"
                    "('old state','99000001',3,2022,'Bundesländer','INKAR'),"
                    "('foreign','99000001',4,2022,'Gemeindeebene','another-source')"
                )
            cls.connection.commit()
            PostgresStore(cls.connection).provision()
        except Exception:
            cls.connection.close()
            raise

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "connection"):
            cls.connection.close()

    def stage(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        stage_path = Path(temporary.name) / "synthetic-inkar-stage.jsonl.gz"
        records = (
            Record(
                f"bkg-integration-{index:02d}",
                {"columns": {
                    "indikator": "bkg-integration-test",
                    "kennziffer": ags,
                    "wert": "1.25",
                    "zeitbezug": 2023,
                    "granularity": "Gemeindeebene",
                    "source": "INKAR",
                    "data_type": "synthetic-integration-test",
                }},
            )
            for index, ags in enumerate(self.ags)
        )
        evidence = stage_records(records, stage_path, lambda: None, finalize=lambda: None)
        return stage_path, evidence.sha256

    def _apply(self, stage_path: Path, stage_sha256: str):
        return apply_inkar_bulk_import(
            self.connection, stage_path, "INKAR", _identity_mapper, lambda: None,
            bkg_geopackage_path=self.gpkg,
            expected_stage_sha256=stage_sha256,
            replace_source_scope=True,
        )

    def test_actual_bkg_insert_apply_idempotence_and_rollback(self):
        stage_path, stage_sha256 = self.stage()
        with self.connection.cursor() as cursor:
            cursor.execute(
                'SELECT ags,ars,gen,gf,public.ST_AsEWKB(geom) '
                'FROM public."Gemeindeebene" WHERE ags=%s AND gf=4',
                ("99000001",),
            )
            original_geometry = cursor.fetchone()
        self.connection.commit()
        self.assertIsNotNone(original_geometry)

        # A target-table trigger raises after the BKG inserter has returned,
        # forcing the caller-owned import transaction to roll the geometry back.
        with self.connection.cursor() as cursor:
            cursor.execute(
                "CREATE FUNCTION public.mosidi_bkg_it_fail_target_insert() "
                "RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE expected integer; "
                "found integer; BEGIN "
                "SELECT count(DISTINCT kennziffer) INTO expected "
                "FROM pg_temp.mosidi_inkar_bulk_stage; "
                "SELECT count(DISTINCT i.kennziffer) INTO found "
                "FROM pg_temp.mosidi_inkar_bulk_stage i "
                'JOIN public."Gemeindeebene" g ON g.ags=i.kennziffer AND g.gf=4; '
                "IF found <> expected THEN "
                "RAISE EXCEPTION 'BKG rows absent before forced rollback'; END IF; "
                "RAISE EXCEPTION 'intentional BKG integration rollback'; END $$"
            )
            cursor.execute(
                "CREATE TRIGGER mosidi_bkg_it_fail_target_insert "
                "BEFORE INSERT ON public.dashboard_data_de FOR EACH ROW "
                "EXECUTE FUNCTION public.mosidi_bkg_it_fail_target_insert()"
            )
        self.connection.commit()
        with self.assertRaises(psycopg.Error) as raised:
            self._apply(stage_path, stage_sha256)
        self.assertEqual(raised.exception.diag.message_primary,
                         "intentional BKG integration rollback")
        self.assertEqual(self.connection.info.transaction_status.name, "IDLE")
        with self.connection.cursor() as cursor:
            cursor.execute(
                'SELECT count(*) FROM public."Gemeindeebene" WHERE ags=ANY(%s) AND gf=4',
                (list(self.ags),),
            )
            self.assertEqual(cursor.fetchone()[0], 0)
            cursor.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source='INKAR'")
            self.assertEqual(cursor.fetchone()[0], 3)
        self.connection.commit()
        with self.connection.cursor() as cursor:
            cursor.execute("DROP TRIGGER mosidi_bkg_it_fail_target_insert ON public.dashboard_data_de")
            cursor.execute("DROP FUNCTION public.mosidi_bkg_it_fail_target_insert()")
        self.connection.commit()

        first = self._apply(stage_path, stage_sha256)
        self.assertEqual(first.bkg_geometries_inserted, 32)
        self.assertEqual((first.added, first.changed, first.deleted, first.unmanaged_replaced_deleted),
                         (32, 0, 3, 3))
        with self.connection.cursor() as cursor:
            cursor.execute(
                'SELECT count(*), count(*) FILTER (WHERE geom IS NOT NULL AND public.ST_IsValid(geom) '
                'AND public.ST_SRID(geom)=4326 AND public.ST_NDims(geom)=2 '
                "AND public.ST_GeometryType(geom)='ST_MultiPolygon') "
                'FROM public."Gemeindeebene" WHERE ags=ANY(%s) AND gf=4',
                (list(self.ags),),
            )
            self.assertEqual(cursor.fetchone(), (32, 32))
            cursor.execute(
                'SELECT ags,ars,gen,gf,public.ST_AsEWKB(geom) '
                'FROM public."Gemeindeebene" WHERE ags=%s AND gf=4',
                ("99000001",),
            )
            self.assertEqual(cursor.fetchone(), original_geometry)
            cursor.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source='another-source'")
            self.assertEqual(cursor.fetchone()[0], 1)
        self.connection.commit()

        repeated = self._apply(stage_path, stage_sha256)
        self.assertEqual(repeated.bkg_geometries_inserted, 0)
        self.assertEqual((repeated.added, repeated.changed, repeated.deleted), (0, 0, 0))
        self.assertEqual(self.connection.info.transaction_status.name, "IDLE")
