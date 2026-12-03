"""Opt-in sample application of the received real INKAR stage.

Requires MOSIDI_REAL_SAMPLE_STAGE and MOSIDI_REAL_SAMPLE_TEST_DSN. The optional
MOSIDI_REAL_SAMPLE_SIZE permits a bounded sample up to 100,000 rows. The target
database must be a fresh, disposable local PostGIS database. Geometries are
synthetic and the selected target identity is illustrative; this is not a full
import or a functional acceptance test.
"""
from __future__ import annotations

import hashlib
import gzip
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

try:
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
except ImportError:  # pragma: no cover - opt-in runtime dependency
    psycopg = None
    conninfo_to_dict = None

from mosidi_importservice.inkar_bulk import apply_inkar_bulk_import
from mosidi_importservice.inkar_bulk_cli import main as bulk_cli_main, run as run_bulk_cli
from mosidi_importservice.inkar_target_staging import stage_inkar_attributes
from mosidi_importservice.postgres_store import PostgresStore
from mosidi_importservice.regional_cli import CallableGuard
from mosidi_importservice.staging import _decode_line, iter_stage_records, stage_records


SOURCE_STAGE = os.environ.get("MOSIDI_REAL_SAMPLE_STAGE")
DSN = os.environ.get("MOSIDI_REAL_SAMPLE_TEST_DSN")
DB = conninfo_to_dict(DSN) if DSN and conninfo_to_dict else {}
SAFE_DSN = bool(
    DB
    and DB.get("host") == "127.0.0.1"
    and DB.get("port") == "25436"
    and DB.get("dbname", "").startswith("mosidi_inkar_sample_it_")
)
SAFE_STAGE = bool(SOURCE_STAGE and Path(SOURCE_STAGE).is_absolute())
ENABLED = bool(psycopg and SAFE_DSN and SAFE_STAGE)
TEMP_ROOT = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())
SOURCE_ID = "integration:inkar-real-sample"
SAMPLE_SIZE = int(os.environ.get("MOSIDI_REAL_SAMPLE_SIZE", "1000"))
if not 1 <= SAMPLE_SIZE <= 100_000:
    raise ValueError("Real sample size must be between 1 and 100,000 records")


def _verify_file_against_marker(path: Path) -> dict:
    marker_path = path.with_name(path.name + ".complete.json")
    marker = json.loads(marker_path.read_text(encoding="utf-8"))
    if (not isinstance(marker, dict) or marker.get("format") != "mosidi-jsonl-gzip-stage-v1"
            or marker.get("complete") is not True or not isinstance(marker.get("records"), int)
            or marker["records"] < SAMPLE_SIZE
            or not isinstance(marker.get("sha256"), str)
            or not isinstance(marker.get("compressed_bytes"), int)):
        raise AssertionError("Input stage has no valid completion metadata")
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
            if size % (64 * 1024 * 1024) == 0:
                _guard()
    if size != marker["compressed_bytes"] or digest.hexdigest() != marker["sha256"]:
        raise AssertionError("Input stage SHA-256 or byte count differs from its marker")
    return marker


def _guard() -> None:
    if not TEMP_ROOT.is_dir():
        raise AssertionError("Approved D: test-temp root is unavailable")
    CallableGuard([TEMP_ROOT])()


@unittest.skipUnless(ENABLED, "requires explicit real-stage path and isolated local MOSIDI_REAL_SAMPLE_TEST_DSN")
class INKARRealSampleIntegrationTests(unittest.TestCase):
    def test_source_sample_apply_and_repeat(self):
        source_path = Path(SOURCE_STAGE)
        source_marker = _verify_file_against_marker(source_path)
        with tempfile.TemporaryDirectory(prefix="mosidi-inkar-sample-", dir=TEMP_ROOT) as temp_name:
            temp_dir = Path(temp_name)
            raw_sample = temp_dir / "inkar_sample_raw.jsonl.gz"
            target_sample = temp_dir / "inkar_sample_target.jsonl.gz"
            cli_target_sample = temp_dir / "inkar_sample_cli_target.jsonl.gz"
            # This is a bounded sample, not a second complete 33-million-row
            # parse. The source stage was previously fully verified; its exact
            # completed bytes are hashed both before and after this read.
            # A streaming sample keeps the test bounded as its row count grows.
            # The finalizer rechecks the complete original before the sample is published.
            def verify_source_unchanged():
                self.assertEqual(_verify_file_against_marker(source_path), source_marker)

            with gzip.open(source_path, "rb") as stream:
                records = (_decode_line(stream.readline(1024 * 1024 + 1), 1024 * 1024)
                           for _ in range(SAMPLE_SIZE))
                stage_records(records, raw_sample, _guard, finalize=verify_source_unchanged)
            mapped = stage_inkar_attributes(
                raw_sample,
                target_sample,
                {
                    "source_id": SOURCE_ID,
                    "granularity": "Gemeindeebene",
                    "indicator_fields": ["Bereich", "Kuerzel", "Indikator"],
                },
                _guard,
            )
            self.assertTrue(mapped.mapping.complete)
            self.assertEqual(mapped.mapping.rows_mapped, SAMPLE_SIZE)
            map_report_path = temp_dir / "inkar_map_report.json"
            with redirect_stdout(io.StringIO()) as output:
                map_exit_code = bulk_cli_main([
                    "map", "--source-stage", str(raw_sample), "--target-stage", str(cli_target_sample),
                    "--source-id", SOURCE_ID, "--indicator-field", "Bereich",
                    "--indicator-field", "Kuerzel", "--indicator-field", "Indikator",
                    "--report", str(map_report_path),
                ])
            map_report = json.loads(output.getvalue())
            self.assertEqual(map_exit_code, 0, map_report)
            self.assertEqual((map_report["status"], map_report["source_records"],
                              map_report["target_records"]),
                             ("mapped", SAMPLE_SIZE, SAMPLE_SIZE))
            self.assertEqual(json.loads(map_report_path.read_text(encoding="utf-8")), map_report)
            self.assertEqual(map_report["target_sha256"], mapped.stage.sha256)
            codes = sorted({record.value["columns"]["kennziffer"]
                            for record in iter_stage_records(cli_target_sample, _guard)})
            self.assertGreater(len(codes), 0)

            connection = psycopg.connect(DSN)
            try:
                with connection.cursor() as cur:
                    cur.execute("SELECT current_database(),host(inet_server_addr()),inet_server_port()")
                    self.assertEqual(cur.fetchone(), (DB["dbname"], "127.0.0.1", 25436))
                    cur.execute("SELECT to_regclass('public.dashboard_data_de'), "
                                "to_regclass('public.\"Gemeindeebene\"'), "
                                "to_regnamespace('pipeline_meta')")
                    self.assertEqual(cur.fetchone(), (None, None, None),
                                     "refusing to adopt an existing test database namespace")
                    reserved_public = [
                        "mosidi_import_record_map", "mosidi_import_schema_migrations",
                        "mosidi_import_change_history", "mosidi_wfs_features",
                        "mosidi_wfs_change_history", "mosidi_wfs_schema_migrations",
                    ]
                    cur.execute(
                        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                        "WHERE n.nspname='public' AND c.relname=ANY(%s) "
                        "AND c.relkind IN ('r','p','v','m','f')",
                        (reserved_public,),
                    )
                    self.assertEqual(cur.fetchall(), [],
                                     "refusing to adopt existing public importer objects")
                    cur.execute("CREATE EXTENSION postgis")
                    cur.execute(
                        "CREATE TABLE public.dashboard_data_de ("
                        "id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
                        "indikator text NOT NULL, kennziffer varchar(8) NOT NULL, wert numeric NOT NULL, "
                        "zeitbezug integer NOT NULL, granularity varchar(50) NOT NULL, "
                        "source varchar(200) NOT NULL, data_type varchar(50))"
                    )
                    cur.execute(
                        'CREATE TABLE public."Gemeindeebene" ('
                        "ags varchar(8) NOT NULL, gf integer NOT NULL, geom geometry(Polygon,4326) NOT NULL)"
                    )
                    for index, ags in enumerate(codes):
                        x = 10.0 + index * 0.01
                        cur.execute(
                            'INSERT INTO public."Gemeindeebene"(ags,gf,geom) '
                            "VALUES (%s,4,ST_GeomFromText(%s,4326))",
                            (ags, f"POLYGON(({x} 50,{x + 0.005} 50,{x + 0.005} 50.005,{x} 50.005,{x} 50))"),
                        )
                connection.commit()
                PostgresStore(connection).provision()

                report_path = temp_dir / "inkar_check_report.json"
                with patch.dict(os.environ, {"MOSIDI_DATABASE_DSN": DSN}):
                    cli_report, exit_code = run_bulk_cli("check", str(cli_target_sample), SOURCE_ID, str(report_path))
                if SAMPLE_SIZE <= 5_000:
                    self.assertEqual(exit_code, 0, cli_report)
                    self.assertEqual((cli_report["status"], cli_report["stage_records"]),
                                     ("validated_no_changes", SAMPLE_SIZE))
                else:
                    self.assertEqual((exit_code, cli_report["error"]), (2, "stage_marker_over_limit"))
                self.assertEqual(json.loads(report_path.read_text(encoding="utf-8")), cli_report)

                first = apply_inkar_bulk_import(
                    connection, cli_target_sample, SOURCE_ID, lambda record: record, _guard
                )
                repeated = apply_inkar_bulk_import(
                    connection, cli_target_sample, SOURCE_ID, lambda record: record, _guard
                )
                self.assertEqual((first.records, first.added, first.changed, first.deleted),
                                 (SAMPLE_SIZE, SAMPLE_SIZE, 0, 0))
                self.assertEqual((repeated.records, repeated.added, repeated.changed,
                                  repeated.deleted), (SAMPLE_SIZE, 0, 0, 0))
                with connection.cursor() as cur:
                    cur.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source=%s",
                                (SOURCE_ID,))
                    self.assertEqual(cur.fetchone()[0], SAMPLE_SIZE)
                    relations = (
                        ("public.dashboard_data_de", "target"),
                        ("pipeline_meta.mosidi_import_record_map", "ownership"),
                        ("pipeline_meta.mosidi_import_change_history", "history"),
                    )
                    sizes = {}
                    for relation, label in relations:
                        cur.execute("SELECT pg_total_relation_size(%s::regclass)", (relation,))
                        sizes[label] = cur.fetchone()[0]
                print("INKAR real source sample records:", SAMPLE_SIZE)
                print("INKAR sample-only table+index bytes (not a full-import estimate):", sizes)
            finally:
                connection.close()


if __name__ == "__main__":
    unittest.main()
