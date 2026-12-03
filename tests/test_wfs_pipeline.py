from contextlib import contextmanager
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from mosidi_importservice.engine import ImportFailure, Record
from mosidi_importservice.geometry_validation import GeometryReport
from mosidi_importservice.wfs_mapping import WFSMappingReport
from mosidi_importservice.wfs_pipeline import run_wfs_sources
from mosidi_importservice.wfs_preparation import PreparedWFSGeometryOnly, PreparedWFSImport
from mosidi_importservice.wfs_staging import WFSStageResult


@contextmanager
def project_tempdir():
    base = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())
    root = base / f"wfs_pipeline_{uuid4().hex}"
    root.mkdir()
    try:
        yield root
    finally:
        for child in root.iterdir():
            if child.is_file() or child.is_symlink():
                child.unlink()
        root.rmdir()


class Store:
    def __init__(self):
        self.sources = []

    @contextmanager
    def transaction(self, source_id):
        yield

    def import_prepared(self, source_id, prepared):
        self.sources.append(source_id)
        return {"features_added": 1, "features_changed": 0, "features_deleted": 0,
                "features_geometry_skipped_deleted": 0, "features_source_absent_deleted": 0,
                "geometry_skipped_features": 0,
                "attributes_added": 1, "attributes_changed": 0, "attributes_deleted": 0,
                "skipped_value_deleted": 0, "attributes_geometry_skipped_deleted": 0,
                "source_absent_deleted": 0,
                "skipped_value_action": "omit", "attributes_preserved": 0}


class OmissionStore(Store):
    def import_prepared(self, source_id, prepared):
        self.sources.append(source_id)
        return {"features_added": 1, "features_changed": 0, "features_deleted": 0,
                "features_geometry_skipped_deleted": 0, "features_source_absent_deleted": 0,
                "geometry_skipped_features": 1,
                "attributes_added": 1, "attributes_changed": 0, "attributes_deleted": 0,
                "skipped_value_deleted": 0, "attributes_geometry_skipped_deleted": 0,
                "source_absent_deleted": 0,
                "skipped_value_action": "omit", "attributes_preserved": 0}


class WFSPipelineTests(unittest.TestCase):
    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
    def test_complete_source_omits_individual_invalid_features_and_keeps_scope(self):
        caps = b'''<wfs:WFS_Capabilities xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:ows="http://www.opengis.net/ows/1.1" version="2.0.0"><ows:OperationsMetadata><ows:Operation name="GetFeature"><ows:Parameter name="outputFormat"><ows:Value>application/json</ows:Value></ows:Parameter></ows:Operation></ows:OperationsMetadata><wfs:FeatureTypeList><wfs:FeatureType><wfs:Name>app:gem</wfs:Name></wfs:FeatureType></wfs:FeatureTypeList></wfs:WFS_Capabilities>'''
        schema = b'<xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema"><xsd:element name="ags"/></xsd:schema>'
        hits = b'<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" numberMatched="3" numberReturned="0"/>'
        polygon = {"type": "Polygon", "coordinates": [[[13, 52], [13.1, 52], [13.1, 52.1], [13, 52.1], [13, 52]]]}
        page = {"type": "FeatureCollection", "numberMatched": 3, "numberReturned": 3,
                "features": [
                    {"type": "Feature", "id": "good", "geometry": polygon,
                     "properties": {"ags": "12051000", "ars": "120510000000", "gem_name": "A"}},
                    {"type": "Feature", "id": "bad-geometry", "geometry": {"type": "Polygon", "coordinates": []},
                     "properties": {"ags": "12052000", "ars": "120520000000", "gem_name": "B"}},
                    {"type": "Feature", "id": "bad-key", "geometry": polygon,
                     "properties": None}]}

        def request(_url, params, _timeout, _max_bytes):
            if params["request"] == "GetCapabilities":
                return caps
            if params["request"] == "DescribeFeatureType":
                return schema
            return hits if params.get("resultType") == "hits" else json.dumps(page).encode()

        class GeometryStore(Store):
            def import_municipality_geometries(self, source, prepared):
                if (len(prepared.features), prepared.geometry.skipped, prepared.unkeyed_skipped,
                        prepared.absence_deletion_safe) != (1, 2, 1, False):
                    raise AssertionError("invalid feature handling is inconsistent")
                return {"features_added": 1, "features_changed": 0, "features_retained_absent": 1,
                        "features_deleted": 0, "attributes_written": 0,
                        "target_matched": 0, "target_inserted": 1}

        with project_tempdir() as root:
            source_id = "geometry-only:configured-name"
            plan = {"id": source_id,
                    "source": {"url": "https://example.test/wfs", "type_name": "app:gem",
                               "srs_name": "EPSG:4326", "page_size": 3},
                    "mapping": {"source_id": source_id, "kind": "municipality_geometry"},
                    "stage_path": str(root / "stage.gz")}
            with patch("mosidi_importservice.sources.wfs._request", side_effect=request):
                row = run_wfs_sources([plan], GeometryStore(), lambda: None)["sources"][0]
        self.assertEqual((row["status"], row["input_features"], row["usable_features"]), ("success", 3, 1))
        self.assertEqual(row["features_retained_absent"], 1)
        self.assertEqual(row["features_deleted"], 0)
        self.assertTrue(any("ohne gültigen AGS" in warning for warning in row["warnings"]))

    def test_municipality_geometries_use_target_in_same_source_transaction(self):
        with project_tempdir() as root:
            source_id = "geometry-only:brandenburg-gemeinden"
            plan = {"id": source_id,
                    "source": {"url": "https://isk.geobasis-bb.de/ows/vg_wfs",
                               "type_name": "app:gem", "srs_name": "EPSG:4326"},
                    "mapping": {"source_id": source_id, "kind": "municipality_geometry"},
                    "stage_path": str(root / "stage.gz")}
            feature = Record('["12051000"]', {"properties": {"ags": "12051000"}, "geometry": {}})
            prepared = PreparedWFSGeometryOnly(
                (feature,), GeometryReport(records_read=1, valid=1, complete=True), ("ags",),
                source_id, str(root / "stage.gz"), "0" * 64, 1, 1, True)
            stage = WFSStageResult(root / "stage.gz", root / "marker", 1, 1, "0" * 64)

            class GeometryStore:
                active = False
                committed = False

                @contextmanager
                def transaction(self, source):
                    self.active = True
                    try:
                        yield
                        self.committed = True
                    finally:
                        self.active = False

                def import_municipality_geometries(self, source, data):
                    self.assert_source = source
                    if not self.active or data is not prepared:
                        raise AssertionError("target and observations must share the source transaction")
                    return {"features_added": 1, "features_changed": 0, "features_retained_absent": 0,
                            "features_deleted": 0, "attributes_written": 0,
                            "target_matched": 1, "target_inserted": 0}

            store = GeometryStore()
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source", return_value=stage) as stage_source, \
                 patch("mosidi_importservice.wfs_pipeline.prepare_wfs_geometry_only", return_value=prepared) as prepare:
                row = run_wfs_sources([plan], store, lambda: None)["sources"][0]
            self.assertTrue(store.committed)
            self.assertEqual(store.assert_source, source_id)
            self.assertEqual((row["status"], row["added"], row["target_matched"], row["target_inserted"]),
                             ("success", 1, 1, 0))
            self.assertTrue(row["source_scope_complete"])
            self.assertTrue(prepare.call_args.kwargs["omit_brandenburg_app_gem_feature_issues"])
            self.assertTrue(stage_source.call_args.kwargs["omit_invalid_geometry"])

    def test_failed_municipality_source_does_not_block_the_next_source(self):
        with project_tempdir() as root:
            ids = ("geometry-only:first", "geometry-only:second")
            plans = [{"id": name, "source": {"type_name": "app:gem", "srs_name": "EPSG:4326"},
                      "mapping": {"source_id": name, "kind": "municipality_geometry"},
                      "stage_path": str(root / f"{index}.gz")}
                     for index, name in enumerate(ids)]
            feature = Record('["12051000"]', {"properties": {"ags": "12051000"}, "geometry": {}})
            prepared = [PreparedWFSGeometryOnly(
                (feature,), GeometryReport(records_read=1, valid=1, complete=True), ("ags",),
                name, str(root / f"{index}.gz"), "0" * 64, 1, 1, True)
                for index, name in enumerate(ids)]
            stages = [WFSStageResult(root / f"{index}.gz", root / "marker", 1, 1, "0" * 64)
                      for index in range(2)]

            class GeometryStore:
                committed = []

                @contextmanager
                def transaction(self, source):
                    yield
                    self.committed.append(source)

                def import_municipality_geometries(self, source, data):
                    if source == ids[0]:
                        raise ImportFailure("target write failed")
                    return {"features_added": 1, "features_changed": 0, "features_retained_absent": 0,
                            "features_deleted": 0, "attributes_written": 0,
                            "target_matched": 0, "target_inserted": 1}

            store = GeometryStore()
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source", side_effect=stages), \
                 patch("mosidi_importservice.wfs_pipeline.prepare_wfs_geometry_only", side_effect=prepared):
                rows = run_wfs_sources(plans, store, lambda: None)["sources"]
            self.assertEqual([row["status"] for row in rows], ["error", "success"])
            self.assertEqual(store.committed, [ids[1]])

    def test_municipality_geometry_omission_is_reported_as_warning(self):
        with project_tempdir() as root:
            source_id = "geometry-only:brandenburg-gemeinden"
            plan = {"id": source_id, "source": {"url": "https://isk.geobasis-bb.de/ows/vg_wfs",
                                                   "type_name": "app:gem", "srs_name": "EPSG:4326"},
                    "mapping": {"source_id": source_id, "kind": "municipality_geometry"},
                    "stage_path": str(root / "stage.gz")}
            valid = Record('["12051000"]', {"properties": {"ags": "12051000"}, "geometry": {}})
            invalid = Record("unkeyed", {"properties": {}, "geometry": None})
            quality = GeometryReport(records_read=2, valid=1, skipped=1, complete=True,
                                     unusable_records=[invalid])
            prepared = PreparedWFSGeometryOnly((valid,), quality, ("ags",), source_id,
                                               str(root / "stage.gz"), "0" * 64, 2, 1, True,
                                               unkeyed_skipped=1, absence_deletion_safe=False)
            stage = WFSStageResult(root / "stage.gz", root / "marker", 2, 1, "0" * 64)
            store = Store()
            store.import_municipality_geometries = Mock(return_value={
                "features_added": 1, "features_changed": 0, "features_retained_absent": 1,
                "features_deleted": 0, "attributes_written": 0, "target_matched": 1, "target_inserted": 0})
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source", return_value=stage), \
                 patch("mosidi_importservice.wfs_pipeline.prepare_wfs_geometry_only", return_value=prepared):
                row = run_wfs_sources([plan], store, lambda: None)["sources"][0]
            self.assertEqual((row["status"], row["input_features"], row["usable_features"]), ("success", 2, 1))
            self.assertTrue(any("ausgelassen: 1" in warning for warning in row["warnings"]))
            self.assertTrue(row["source_scope_complete"])
            self.assertTrue(any("ohne gültigen AGS" in warning for warning in row["warnings"]))
            self.assertTrue(any("Quellbeobachtungen blieben erhalten: 1" in warning for warning in row["warnings"]))

    def test_prepare_failure_retains_the_staged_metadata_exception(self):
        with project_tempdir() as root:
            plan = {"id": "source", "source": {}, "mapping": {"source_id": "source"},
                    "stage_path": str(root / "stage.gz")}
            exception = {"code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
                         "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
                         "field": "numberReturned", "reported": 0, "parsed": 1,
                         "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
            stage = WFSStageResult(root / "stage.gz", root / "marker", 1, 1, "0" * 64, (exception,))
            store = Store()
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source", return_value=stage), \
                 patch("mosidi_importservice.wfs_pipeline.prepare_wfs_import", side_effect=ImportFailure("failed")):
                result = run_wfs_sources([plan], store, lambda: None)["sources"][0]
            self.assertEqual(result["status"], "error")
            self.assertEqual(result["metadata_exceptions"], [exception])
            self.assertTrue(result["warnings"])
            self.assertEqual(store.sources, [])

    def test_sources_are_isolated_and_report_has_no_sensitive_url(self):
        with project_tempdir() as root:
            plans = [{"id": name, "source": {"url": "https://service.invalid/?token=secret"},
                      "mapping": {"source_id": name}, "stage_path": str(root / (name + ".gz"))}
                     for name in ("bad", "good")]
            result = PreparedWFSImport(
                (Record('["one"]', {"properties": {"ags": "12345678"}, "geometry": {},
                                     "geometry_repair": {"collapsed_lower_dimension_components": True}}),),
                (Record("one-value", {"columns": {}}),),
                GeometryReport(records_read=1, repaired=1, complete=True),
                WFSMappingReport(features_read=1, values_mapped=1, complete=True),
                ("uuid",), (("value", "test.value"),), (), "error", "good", "Gemeindeebene", "ags")
            stage = WFSStageResult(root / "good.gz", root / "marker", 1, 1, "0" * 64, ({
                "code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
                "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
                "field": "numberReturned", "reported": 0, "parsed": 1,
                "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1,
            },))
            store = Store()
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source",
                       side_effect=[OSError("token=secret"), stage]), \
                 patch("mosidi_importservice.wfs_pipeline.prepare_wfs_import", return_value=result) as prepare:
                report = run_wfs_sources(plans, store, lambda: None, report_destination=root / "report.json",
                                         reference_check=lambda records: None)
            self.assertEqual([row["status"] for row in report["sources"]], ["error", "success"])
            self.assertEqual(store.sources, ["good"])
            self.assertEqual(report["sources"][1]["attributes_added"], 1)
            self.assertEqual(report["sources"][1]["skipped_attributes"], 0)
            self.assertEqual(len(report["sources"][1]["warnings"]), 4)
            self.assertEqual(report["sources"][1]["metadata_exceptions"][0]["parsed"], 1)
            self.assertTrue(prepare.call_args.kwargs["allow_wfs_metadata_exceptions"])
            self.assertEqual(prepare.call_args.kwargs["expected_wfs_metadata_exceptions"], stage.metadata_exceptions)
            self.assertNotIn("secret", json.dumps(report))
            self.assertEqual(json.loads((root / "report.json").read_text(encoding="utf-8")), report)

    def test_reference_check_includes_features_without_mapped_values(self):
        with project_tempdir() as root:
            plan = {"id": "source", "source": {}, "mapping": {"source_id": "source"},
                    "stage_path": str(root / "stage.gz")}
            features = (Record('["one"]', {"properties": {"ags": "12345678"}, "geometry": {}}),
                        Record('["two"]', {"properties": {"ags": "87654321"}, "geometry": {}}))
            prepared = PreparedWFSImport(
                features, (Record("value", {"columns": {}}),),
                GeometryReport(records_read=2, valid=2, complete=True),
                WFSMappingReport(features_read=2, values_mapped=1, values_skipped=1, complete=True),
                ("uuid",), (("value", "test.value"),), (), "skip", "source", "Gemeindeebene", "ags")
            stage = WFSStageResult(root / "stage.gz", root / "marker", 2, 1, "0" * 64)
            checked = []
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source", return_value=stage), \
                 patch("mosidi_importservice.wfs_pipeline.prepare_wfs_import", return_value=prepared):
                report = run_wfs_sources([plan], Store(), lambda: None,
                                         reference_check=lambda refs: checked.extend(refs))
            self.assertEqual(report["sources"][0]["status"], "success")
            self.assertEqual({r.value["columns"]["kennziffer"] for r in checked}, {"12345678", "87654321"})

    def test_omit_counts_full_input_and_reports_geometry_loss(self):
        with project_tempdir() as root:
            plan = {"id": "source", "source": {}, "mapping": {"source_id": "source"},
                    "stage_path": str(root / "stage.gz")}
            valid = Record('["ok"]', {"properties": {"uuid": "ok", "ags": "0001"}, "geometry": {}})
            raw_skip = Record('["bad"]', {"properties": {"uuid": "bad", "ags": "0002"}, "geometry": {}})
            prepared = PreparedWFSImport(
                (valid,), (Record("attribute", {"columns": {}}),),
                GeometryReport(records_read=2, valid=1, skipped=1, complete=True,
                               unusable_records=[raw_skip]),
                WFSMappingReport(features_read=1, values_mapped=1, complete=True),
                ("uuid",), (("value", "test.value"),), (), "error", "source", "Gemeinde", "ags",
                unusable_geometry_action="omit", unusable_geometry_records=(raw_skip,))
            stage = WFSStageResult(root / "stage.gz", root / "marker", 2, 1, "0" * 64)
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source", return_value=stage), \
                 patch("mosidi_importservice.wfs_pipeline.prepare_wfs_import", return_value=prepared):
                report = run_wfs_sources([plan], OmissionStore(), lambda: None,
                                         reference_check=lambda refs: None)
            row = report["sources"][0]
            self.assertEqual((row["status"], row["input_features"], row["usable_features"],
                              row["geometry_skipped_features"]), ("success", 2, 1, 1))
            self.assertTrue(any("Geometrien" in warning for warning in row["warnings"]))
            broken = OmissionStore()
            counts = broken.import_prepared("source", prepared)
            counts.update(features_deleted=2, features_geometry_skipped_deleted=2)
            broken.import_prepared = Mock(return_value=counts)
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source", return_value=stage), \
                 patch("mosidi_importservice.wfs_pipeline.prepare_wfs_import", return_value=prepared):
                invalid_report = run_wfs_sources([plan], broken, lambda: None)
            self.assertEqual(invalid_report["sources"][0]["status"], "error")

    def test_duplicate_sources_and_existing_report_fail_before_fetch(self):
        with project_tempdir() as root:
            plan = {"id": "same", "source": {}, "mapping": {"source_id": "same"},
                    "stage_path": str(root / "stage.gz")}
            with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source") as fetch:
                with self.assertRaises(ImportFailure):
                    run_wfs_sources([plan, plan], Store(), lambda: None)
                with self.assertRaises(ImportFailure):
                    run_wfs_sources([plan], Store(), lambda: None, report_destination=Path(plan["stage_path"]))
                report = root / "report.json"
                report.write_text("preserve", encoding="utf-8")
                with self.assertRaises(ImportFailure):
                    run_wfs_sources([plan], Store(), lambda: None, report_destination=report)
                fetch.assert_not_called()
                self.assertEqual(report.read_text(encoding="utf-8"), "preserve")


if __name__ == "__main__":
    unittest.main()
