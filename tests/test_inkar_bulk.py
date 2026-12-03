import unittest
import os
from pathlib import Path
import tempfile
from unittest.mock import MagicMock, patch

try:
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
except ImportError:  # pragma: no cover - optional PostgreSQL integration runtime
    psycopg = None
    conninfo_to_dict = None

from mosidi_importservice.engine import Record
from mosidi_importservice.inkar_bulk import (
    INKARBulkError, _add_bkg_geometries_if_requested, _mapped_values,
    _normalize_geography_reference, _normalize_retained_geographies,
)
from mosidi_importservice.inkar_bulk import apply_inkar_bulk_import, prepare_inkar_bulk_import
from mosidi_importservice.postgres_store import PostgresStore
from mosidi_importservice.staging import StageError, stage_records


def raw_record(key="[\"001\"]"):
    return Record(key, {"raw": True})


def mapped(record):
    return Record(record.key, {"columns": {
        "indikator": "Arbeitslosenquote",
        "kennziffer": "00123",
        "wert": "7.00",
        "zeitbezug": 2025,
        "granularity": "Gemeinden",
        "source": "inkar-2025",
        "data_type": "rate",
    }})


class INKARBulkMappingTests(unittest.TestCase):
    def test_explicit_replacement_checks_legacy_before_stage_without_requiring_stage_table(self):
        from mosidi_importservice.inkar_bulk_apply import _validate_replacement_destination
        cursor = MagicMock()
        cursor.fetchall.return_value = [(1,), (2,)]
        cursor.fetchone.side_effect = [None, None, (False,)]
        with patch.object(PostgresStore, "_prepare_namespace"), \
             patch.object(PostgresStore, "_validate_migrations"), \
             patch.object(PostgresStore, "_validate_map"), \
             patch.object(PostgresStore, "_validate_history"):
            _validate_replacement_destination(cursor, "INKAR", check_stage_collisions=False)
        self.assertFalse(any("pg_temp.mosidi_inkar_bulk_stage" in call.args[0]
                             for call in cursor.execute.call_args_list))

    def test_replacement_flag_rejects_non_inkar_source_before_database_access(self):
        with self.assertRaisesRegex(INKARBulkError, "source INKAR"):
            apply_inkar_bulk_import(None, "unused", "another-source", lambda r: r,
                                    lambda: None, replace_source_scope=True)

    def test_bkg_repair_prepares_only_missing_allowed_codes_and_reports_count(self):
        cursor = type("Cursor", (), {"commands": [], "execute": lambda self, query, params=None:
                                     self.commands.append(query)})()
        prepared = object()
        with patch("mosidi_importservice.inkar_bulk._municipality_geography_status",
                   return_value=(2, 0, 0, ["01001001", "01001002"])), \
             patch("mosidi_importservice.inkar_bulk.prepare_bkg_geometry_stage",
                   return_value=prepared) as prepare, \
             patch("mosidi_importservice.inkar_bulk.add_missing_bkg_municipalities",
                   return_value={"matched": 0, "inserted": 1}) as add:
            inserted = _add_bkg_geometries_if_requested(
                cursor, Path("bkg.gpkg"), ("public", "Gemeindeebene"), lambda: None,
                ("01001002",),
            )
        self.assertEqual(inserted, 1)
        self.assertEqual(prepare.call_args.kwargs["allowed_ags"], ["01001002"])
        add.assert_called_once_with(cursor, prepared)
        self.assertTrue(cursor.commands[0].startswith("LOCK TABLE"))

    def test_bkg_repair_aborts_ambiguous_or_invalid_geometries_before_source_read(self):
        cursor = type("Cursor", (), {"execute": lambda self, query, params=None: None})()
        for status in ((1, 1, 0, ["01001001"]), (1, 0, 1, ["01001001"])):
            with self.subTest(status=status), \
                 patch("mosidi_importservice.inkar_bulk._municipality_geography_status",
                       return_value=status), \
                 patch("mosidi_importservice.inkar_bulk.prepare_bkg_geometry_stage") as prepare:
                with self.assertRaisesRegex(INKARBulkError, "unsafe"):
                    _add_bkg_geometries_if_requested(
                        cursor, "bkg.gpkg", ("public", "Gemeindeebene"), lambda: None, None,
                    )
                prepare.assert_not_called()

    def test_bkg_repair_never_targets_a_custom_geography_table(self):
        cursor = type("Cursor", (), {"execute": lambda self, query, params=None:
                                     self.fail("must not acquire table lock")})()
        with patch("mosidi_importservice.inkar_bulk._municipality_geography_status") as status:
            with self.assertRaisesRegex(INKARBulkError, "only for public.Gemeindeebene"):
                _add_bkg_geometries_if_requested(
                    cursor, "bkg.gpkg", ("test_ref", "gemeinden"), lambda: None, None,
                )
        status.assert_not_called()

    def test_stream_row_keeps_source_key_and_converts_decimal(self):
        values = _mapped_values(raw_record(), "inkar-2025", mapped)
        self.assertEqual(values[0], '["001"]')
        self.assertEqual(str(values[3]), "7.00")
        self.assertEqual(values[4:], (2025, "Gemeinden", "inkar-2025", "rate"))

    def test_source_mismatch_or_key_rewrite_fails_closed(self):
        with self.assertRaises(INKARBulkError):
            _mapped_values(raw_record(), "different-source", mapped)
        with self.assertRaises(INKARBulkError):
            _mapped_values(raw_record(), "inkar-2025", lambda r: Record("rewritten", mapped(r).value))

    def test_invalid_value_fails_before_copy(self):
        def bad_value(record):
            result = mapped(record)
            result.value["columns"]["wert"] = "NaN"
            return result
        with self.assertRaises(INKARBulkError):
            _mapped_values(raw_record(), "inkar-2025", bad_value)

    def test_missing_geography_allowlist_requires_explicit_retention_and_valid_unique_codes(self):
        self.assertEqual(_normalize_retained_geographies("retain_with_warning", ["01001000"]), ("01001000",))
        for policy, codes in (
            ("error", ["01001000"]), ("omit_and_delete_owned", ["01001000"]),
            ("retain_with_warning", "01001000"), ("retain_with_warning", ["1001000"]),
            ("retain_with_warning", ["01001000", "01001000"]),
        ):
            with self.subTest(policy=policy, codes=codes), self.assertRaises(INKARBulkError):
                _normalize_retained_geographies(policy, codes)

    def test_geography_reference_requires_safe_schema_and_table_names(self):
        self.assertEqual(_normalize_geography_reference(None), ("public", "Gemeindeebene"))
        self.assertEqual(_normalize_geography_reference(("reference_2023", "gemeinden")),
                         ("reference_2023", "gemeinden"))
        for invalid in ("public.Gemeindeebene", ("public", "table;DROP"), ("pg_catalog", "test"),
                        ("public", 'test"'), ("", "test"), ("public", "x" * 64), (None, "test")):
            with self.subTest(invalid=invalid), self.assertRaises(INKARBulkError):
                _normalize_geography_reference(invalid)


_BULK_DSN = os.environ.get("MOSIDI_BULK_TEST_DSN")
_BULK_DB = conninfo_to_dict(_BULK_DSN) if _BULK_DSN and conninfo_to_dict else {}
_SAFE_BULK_DB = bool(
    _BULK_DB
    and _BULK_DB.get("host") in {"127.0.0.1", "localhost"}
    and _BULK_DB.get("port") == "25436"
    and _BULK_DB.get("dbname", "").startswith("mosidi_inkar_bulk_it_")
)


@unittest.skipUnless(psycopg and _SAFE_BULK_DB,
                     "requires explicit isolated local MOSIDI_BULK_TEST_DSN")
class INKARBulkPreflightIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.connection = psycopg.connect(_BULK_DSN)
        with cls.connection.cursor() as cursor:
            cursor.execute("SELECT current_database(), host(inet_server_addr()), inet_server_port()")
            database, host, port = cursor.fetchone()
            if database != _BULK_DB["dbname"] or host not in {"127.0.0.1", "::1"} or port != 25436:
                raise RuntimeError("Connected endpoint did not match the isolated test DSN")
            cursor.execute("CREATE EXTENSION postgis")
            cursor.execute("CREATE TABLE public.dashboard_data_de (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
                           "indikator text NOT NULL, kennziffer text NOT NULL, wert numeric NOT NULL, "
                           "zeitbezug integer NOT NULL, granularity varchar(50) NOT NULL, "
                           "source varchar(200) NOT NULL, data_type varchar(50))")
            cursor.execute('CREATE TABLE public."Gemeindeebene" (ags text NOT NULL, gf integer NOT NULL, '
                           'geom geometry(Polygon,4326) NOT NULL)')
            cursor.execute('INSERT INTO public."Gemeindeebene" VALUES '
                           "('01001000',4,ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))',4326))")
            cursor.execute("CREATE SCHEMA test_ref")
            cursor.execute("CREATE TABLE test_ref.gemeinden_2023 "
                           "(ags text NOT NULL, gf integer NOT NULL, geom geometry(Polygon,4326) NOT NULL)")
            cursor.execute("INSERT INTO test_ref.gemeinden_2023 VALUES "
                           "('01001000',4,ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))',4326)),"
                           "('99999996',4,ST_GeomFromText('POLYGON((2 2,3 2,3 3,2 2))',4326))")
            cursor.execute("CREATE VIEW test_ref.reference_view AS SELECT * FROM test_ref.gemeinden_2023")
        cls.connection.commit()
        PostgresStore(cls.connection).provision()

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "connection"):
            cls.connection.close()

    def setUp(self):
        self.connection.rollback()
        with self.connection.cursor() as cursor:
            cursor.execute("TRUNCATE public.dashboard_data_de RESTART IDENTITY")
            cursor.execute("DELETE FROM pipeline_meta.mosidi_import_record_map")
            cursor.execute("TRUNCATE pipeline_meta.mosidi_import_change_history RESTART IDENTITY")
        self.connection.commit()

    def stage(self, *records):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        path = Path(temporary.name) / "stage.jsonl.gz"
        stage_records(records, path, lambda: None, finalize=lambda: None)
        return path

    @staticmethod
    def target_record(key="one", geo="01001000"):
        return Record(key, {"columns": {"indikator": "demo", "kennziffer": geo, "wert": "2.5",
                                         "zeitbezug": 2025, "granularity": "Gemeindeebene",
                                         "source": "integration:inkar", "data_type": None}})

    def test_nullable_percentile_column_allows_safe_preflight(self):
        connection = self.connection
        with connection.cursor() as cursor:
            cursor.execute("ALTER TABLE public.dashboard_data_de ADD COLUMN wert_percentile double precision")
        connection.commit()
        try:
            result = prepare_inkar_bulk_import(connection, self.stage(self.target_record()),
                                               "integration:inkar", lambda record: record,
                                               lambda: None)
            self.assertEqual((result.status, result.records), ("validated_no_changes", 1))
            self.assertEqual(connection.info.transaction_status.name, "IDLE")
        finally:
            connection.rollback()
            with connection.cursor() as cursor:
                cursor.execute("ALTER TABLE public.dashboard_data_de DROP COLUMN wert_percentile")
            connection.commit()

    def test_verified_stage_is_applied_repeated_and_changed(self):
        stage = self.stage(self.target_record())
        first = apply_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row, lambda: None)
        self.assertEqual((first.status, first.records, first.added, first.changed, first.deleted),
                         ("applied", 1, 1, 0, 0))
        repeat = apply_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row, lambda: None)
        self.assertEqual((repeat.added, repeat.changed, repeat.deleted), (0, 0, 0))
        changed = self.target_record()
        changed.value["columns"]["wert"] = "3.5"
        result = apply_inkar_bulk_import(self.connection, self.stage(changed), "integration:inkar",
                                         lambda row: row, lambda: None)
        self.assertEqual((result.added, result.changed, result.deleted), (0, 1, 0))
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT wert FROM public.dashboard_data_de WHERE source='integration:inkar'")
            self.assertEqual(str(cursor.fetchone()[0]), "3.5")
        self.connection.rollback()

    def test_corrupt_completed_stage_does_not_change_existing_data(self):
        stage = self.stage(self.target_record())
        apply_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row, lambda: None)
        with stage.open("ab") as stream:
            stream.write(b"corrupt")
        with self.assertRaises(StageError):
            apply_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row, lambda: None)
        self.assertEqual(self.connection.info.transaction_status.name, "IDLE")
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT wert FROM public.dashboard_data_de WHERE source='integration:inkar'")
            self.assertEqual(str(cursor.fetchone()[0]), "2.5")
        self.connection.rollback()

    def test_copy_and_geometry_validation_make_no_persistent_changes(self):
        stage = self.stage(self.target_record())
        result = prepare_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row, lambda: None)
        self.assertEqual((result.status, result.records), ("validated_no_changes", 1))
        self.assertEqual(self.connection.info.transaction_status.name, "IDLE")
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT (SELECT count(*) FROM public.dashboard_data_de), "
                           "(SELECT count(*) FROM pipeline_meta.mosidi_import_record_map), "
                           "(SELECT count(*) FROM pipeline_meta.mosidi_import_change_history), "
                           "to_regclass('pg_temp.mosidi_inkar_bulk_stage')")
            self.assertEqual(cursor.fetchone(), (0, 0, 0, None))
        self.connection.rollback()

    def test_missing_geometry_and_unowned_legacy_rows_fail_without_changes(self):
        missing = self.stage(self.target_record(geo="99999999"))
        with self.assertRaisesRegex(INKARBulkError, "missing=1"):
            prepare_inkar_bulk_import(self.connection, missing, "integration:inkar", lambda row: row, lambda: None)
        with self.connection.cursor() as cursor:
            cursor.execute("INSERT INTO public.dashboard_data_de(indikator,kennziffer,wert,zeitbezug,granularity,source) "
                           "VALUES ('legacy','01001000',9,2025,'Gemeindeebene','integration:inkar')")
        self.connection.commit()
        with self.assertRaisesRegex(INKARBulkError, "lack importer ownership"):
            prepare_inkar_bulk_import(self.connection, self.stage(self.target_record()),
                                      "integration:inkar", lambda row: row, lambda: None)
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT count(*), min(wert) FROM public.dashboard_data_de")
            self.assertEqual(tuple(map(str, cursor.fetchone())), ("1", "9"))
        self.connection.rollback()

    def test_explicit_replacement_runs_through_bulk_import_and_preserves_other_sources(self):
        with self.connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO public.dashboard_data_de(indikator,kennziffer,wert,zeitbezug,granularity,source) VALUES "
                "('old','01001000',9,2024,'Gemeindeebene','INKAR'),"
                "('old county','01001000',4,2024,'Landkreise','INKAR'),"
                "('foreign','01001000',7,2024,'Gemeindeebene','other-source')"
            )
        self.connection.commit()
        record = self.target_record()
        record.value["columns"]["source"] = "INKAR"
        stage = self.stage(record)
        with self.assertRaisesRegex(INKARBulkError, "lack importer ownership"):
            apply_inkar_bulk_import(self.connection, stage, "INKAR", lambda row: row, lambda: None)
        result = apply_inkar_bulk_import(self.connection, stage, "INKAR", lambda row: row,
                                         lambda: None, replace_source_scope=True)
        self.assertEqual((result.added, result.deleted, result.unmanaged_replaced_deleted), (1, 2, 2))
        repeat = apply_inkar_bulk_import(self.connection, stage, "INKAR", lambda row: row,
                                         lambda: None, replace_source_scope=True)
        self.assertEqual((repeat.added, repeat.changed, repeat.deleted), (0, 0, 0))
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT indikator,granularity,source FROM public.dashboard_data_de")
            self.assertEqual(set(cursor.fetchall()), {
                ("demo", "Gemeindeebene", "INKAR"), ("foreign", "Gemeindeebene", "other-source"),
            })
        self.connection.rollback()

    def test_known_unreferenced_codes_are_reported_before_and_after_import(self):
        stage = self.stage(self.target_record("present"), self.target_record("missing", "99999996"))
        kwargs = {"missing_geography": "retain_with_warning",
                  "allowed_missing_geography_codes": ["99999996"]}
        preview = prepare_inkar_bulk_import(self.connection, stage, "integration:inkar",
                                           lambda row: row, lambda: None, **kwargs)
        self.assertEqual((preview.records, preview.unreferenced_geography_records,
                          preview.unreferenced_geography_codes), (2, 1, ("99999996",)))
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM public.dashboard_data_de")
            self.assertEqual(cursor.fetchone()[0], 0)
        self.connection.rollback()
        result = apply_inkar_bulk_import(self.connection, stage, "integration:inkar",
                                         lambda row: row, lambda: None, **kwargs)
        self.assertEqual((result.added, result.unreferenced_geography_records,
                          result.unreferenced_geography_codes), (2, 1, ("99999996",)))

    def test_explicit_reference_table_resolves_code_without_touching_shared_geometries(self):
        stage = self.stage(self.target_record("reference", "99999996"))
        with self.assertRaisesRegex(INKARBulkError, "missing=1"):
            prepare_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row, lambda: None)
        kwargs = {"geography_reference": ("test_ref", "gemeinden_2023")}
        preview = prepare_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row,
                                            lambda: None, **kwargs)
        self.assertEqual((preview.records, preview.unreferenced_geography_records), (1, 0))
        result = apply_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row,
                                         lambda: None, **kwargs)
        self.assertEqual((result.added, result.unreferenced_geography_records), (1, 0))
        with self.connection.cursor() as cursor:
            cursor.execute('SELECT ags FROM public."Gemeindeebene"')
            self.assertEqual(cursor.fetchall(), [("01001000",)])
        self.connection.rollback()

    def test_explicit_reference_applies_missing_code_policies_and_rejects_views(self):
        stage = self.stage(self.target_record("found", "99999996"), self.target_record("missing", "99999995"))
        with self.assertRaisesRegex(INKARBulkError, "existing table"):
            prepare_inkar_bulk_import(self.connection, stage, "integration:inkar", lambda row: row, lambda: None,
                                      geography_reference=("test_ref", "reference_view"))
        reference = ("test_ref", "gemeinden_2023")
        retained = prepare_inkar_bulk_import(
            self.connection, stage, "integration:inkar", lambda row: row, lambda: None,
            geography_reference=reference, missing_geography="retain_with_warning",
            allowed_missing_geography_codes=["99999995"],
        )
        self.assertEqual((retained.unreferenced_geography_records, retained.unreferenced_geography_codes),
                         (1, ("99999995",)))
        result = apply_inkar_bulk_import(
            self.connection, stage, "integration:inkar", lambda row: row, lambda: None,
            geography_reference=reference, missing_geography="omit_and_delete_owned",
        )
        self.assertEqual((result.added, result.omitted_geography_records, result.omitted_geography_codes),
                         (1, 1, ("99999995",)))

    def test_unexpected_missing_code_fails_preflight_and_preserves_prior_import(self):
        kwargs = {"missing_geography": "retain_with_warning",
                  "allowed_missing_geography_codes": ["99999996"]}
        initial = self.stage(self.target_record("present"), self.target_record("known", "99999996"))
        apply_inkar_bulk_import(self.connection, initial, "integration:inkar",
                                lambda row: row, lambda: None, **kwargs)
        changed = self.stage(self.target_record("present"), self.target_record("unexpected", "99999995"))
        for operation in (prepare_inkar_bulk_import, apply_inkar_bulk_import):
            with self.subTest(operation=operation.__name__), self.assertRaisesRegex(
                    INKARBulkError, "Unexpected missing-geography codes"):
                operation(self.connection, changed, "integration:inkar", lambda row: row, lambda: None, **kwargs)
            with self.connection.cursor() as cursor:
                cursor.execute("SELECT kennziffer FROM public.dashboard_data_de ORDER BY kennziffer")
                self.assertEqual([row[0] for row in cursor.fetchall()], ["01001000", "99999996"])
            self.connection.rollback()

    def test_unowned_legacy_stops_before_loading_stage(self):
        with self.connection.cursor() as cursor:
            cursor.execute("INSERT INTO public.dashboard_data_de(indikator,kennziffer,wert,zeitbezug,granularity,source) "
                           "VALUES ('legacy','01001000',9,2025,'Gemeindeebene','integration:inkar')")
        self.connection.commit()
        with patch("mosidi_importservice.inkar_bulk.iter_stage_records") as read_stage:
            with self.assertRaisesRegex(INKARBulkError, "lack importer ownership"):
                prepare_inkar_bulk_import(self.connection, Path.cwd() / "unused-stage",
                                          "integration:inkar", lambda row: row, lambda: None)
            read_stage.assert_not_called()
        self.assertEqual(self.connection.info.transaction_status.name, "IDLE")
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT count(*), min(wert) FROM public.dashboard_data_de")
            self.assertEqual(tuple(map(str, cursor.fetchone())), ("1", "9"))
        self.connection.rollback()

    def test_caller_transaction_is_not_committed_or_rolled_back(self):
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT 1")
        with self.assertRaisesRegex(INKARBulkError, "idle"):
            prepare_inkar_bulk_import(self.connection, Path.cwd() / "unused", "integration:inkar",
                                      lambda row: row, lambda: None)
        self.assertEqual(self.connection.info.transaction_status.name, "INTRANS")
        self.connection.rollback()


if __name__ == "__main__":
    unittest.main()
