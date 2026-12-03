import importlib.util
import unittest

from mosidi_importservice.engine import Record
from unittest.mock import patch

from mosidi_importservice.geometry_validation import (GeometryReport, GeometryValidationError,
                                                        UnrepairableGeometry, validate_wfs_geometries)


@unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
class GeometryValidationTests(unittest.TestCase):
    def record(self, key, geometry):
        return Record(key, {"properties": {"name": key}, "geometry": geometry})

    def test_valid_and_repairable_polygons_are_preserved(self):
        from osgeo import ogr
        valid = {"type": "Polygon", "coordinates": [[[13, 52], [14, 52], [14, 53], [13, 52]]]}
        bowtie = {"type": "Polygon", "coordinates": [[[13, 52], [14, 53], [13, 53], [14, 52], [13, 52]]]}
        report = GeometryReport()
        records = list(validate_wfs_geometries([self.record("v", valid), self.record("r", bowtie)], report))
        self.assertTrue(report.complete)
        self.assertEqual((report.valid, report.repaired, report.skipped), (1, 1, 0))
        self.assertEqual([record.key for record in records], ["v", "r"])
        import json
        self.assertTrue(ogr.CreateGeometryFromJson(json.dumps(records[1].value["geometry"])).IsValid())

    def test_missing_or_invalid_coordinates_are_fatal_even_with_omit_action(self):
        for feature in (self.record("missing", None),
                        self.record("wrong-crs", {"type": "Point", "coordinates": [500000, 5800000]})):
            with self.subTest(feature=feature.key), self.assertRaises(GeometryValidationError):
                list(validate_wfs_geometries([feature], GeometryReport(), unusable_geometry_action="omit"))

    @staticmethod
    def invalid_ogr_candidate(make_valid):
        class Geometry:
            def IsValid(self): return False
            def IsEmpty(self): return False
            def GetCoordinateDimension(self): return 2
            def MakeValid(self): return make_valid()
        return Geometry()

    def test_only_deterministically_unrepairable_topology_can_be_omitted(self):
        from osgeo import ogr
        feature = self.record("bad-topology", {"type": "Point", "coordinates": [13, 52]})
        candidate = self.invalid_ogr_candidate(lambda: type("Empty", (), {
            "IsValid": lambda self: False, "IsEmpty": lambda self: True,
            "GetCoordinateDimension": lambda self: 2})())
        with patch.object(ogr, "CreateGeometryFromJson", return_value=candidate):
            report = GeometryReport()
            self.assertEqual(list(validate_wfs_geometries([feature], report,
                                 unusable_geometry_action="omit")), [])
        self.assertTrue(report.complete)
        self.assertEqual(report.skipped, 1)
        self.assertEqual(report.unusable_records, [feature])

    def test_unrepairable_topology_defaults_to_error_and_infrastructure_errors_are_fatal(self):
        from osgeo import ogr
        feature = self.record("bad-topology", {"type": "Point", "coordinates": [13, 52]})
        empty = type("Empty", (), {"IsValid": lambda self: False, "IsEmpty": lambda self: True,
                                    "GetCoordinateDimension": lambda self: 2})()
        with patch.object(ogr, "CreateGeometryFromJson",
                          return_value=self.invalid_ogr_candidate(lambda: empty)):
            with self.assertRaises(UnrepairableGeometry):
                list(validate_wfs_geometries([feature], GeometryReport()))
        with patch.object(ogr, "CreateGeometryFromJson",
                          return_value=self.invalid_ogr_candidate(lambda: (_ for _ in ()).throw(RuntimeError("GEOS failure")))):
            with self.assertRaises(RuntimeError):
                list(validate_wfs_geometries([feature], GeometryReport(), unusable_geometry_action="omit"))

    def test_fully_collapsed_polygon_is_not_accepted_as_a_point_or_line(self):
        polygons = [
            {"type": "Polygon", "coordinates": [[[13, 52], [13, 52], [13, 52], [13, 52]]]},
            {"type": "Polygon", "coordinates": [[[13, 52], [14, 52], [15, 52], [13, 52]]]},
        ]
        for geometry in polygons:
            feature = self.record("collapsed", geometry)
            with self.subTest(geometry=geometry):
                with self.assertRaises(UnrepairableGeometry):
                    list(validate_wfs_geometries([feature], GeometryReport()))
                report = GeometryReport()
                self.assertEqual(list(validate_wfs_geometries([feature], report,
                                      unusable_geometry_action="omit")), [])
                self.assertEqual((report.skipped, report.complete), (1, True))

    def test_collapsed_line_is_reported_while_polygon_area_is_retained(self):
        polygon = {"type": "Polygon", "coordinates": [[[0, 0], [2, 0], [2, 2], [1, 1], [2, 2], [0, 2], [0, 0]]]}
        report = GeometryReport()
        records = list(validate_wfs_geometries([self.record("area", polygon)], report))
        self.assertEqual((report.repaired, report.repaired_with_collapsed_parts, report.skipped), (1, 1, 0))
        self.assertEqual(records[0].value["geometry"]["type"], "MultiPolygon")
        self.assertTrue(records[0].value["geometry_repair"]["collapsed_lower_dimension_components"])

    def test_early_close_is_not_complete(self):
        report = GeometryReport()
        values = [self.record("p", {"type": "Point", "coordinates": [13, 52]})]
        records = validate_wfs_geometries(values, report)
        next(records)
        records.close()
        self.assertFalse(report.complete)


if __name__ == "__main__":
    unittest.main()
