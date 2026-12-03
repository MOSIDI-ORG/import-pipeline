import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mosidi_importservice.sources.boris import BorisJoinError, join_boris_features


class BorisJoinTests(unittest.TestCase):
    def area(self, fid="DEBB001f", coordinates=None):
        return {"type": "Feature", "id": fid, "geometry": {
            "type": "Polygon", "coordinates": coordinates or [[[13, 52], [14, 52], [13, 52]]]
        }, "properties": {"lage": "flaeche", "gemeinde": {"kennziffer": "12000"}}}

    def fact(self, fid="DEBB001z", href="urn:adv:oid:DEBB001f"):
        return {"type": "Feature", "id": fid, "geometry": None,
                "properties": {"bodenrichtwert": 65.0, "gehoertZu": href, "lage": "fakt"}}

    def test_joins_by_exact_urn_reference_and_preserves_fact_id(self):
        result = join_boris_features([self.fact()], [self.area()],
                                     expected_facts=1, expected_geometries=1)
        self.assertEqual(result.features[0]["id"], "DEBB001z")
        self.assertEqual(result.features[0]["properties"]["boris_area_id"], "DEBB001f")
        self.assertEqual(result.features[0]["properties"]["boris_area"],
                         {"lage": "flaeche", "gemeinde": {"kennziffer": "12000"}})
        self.assertEqual(result.features[0]["properties"]["lage"], "fakt")
        self.assertEqual(result.features[0]["geometry"]["type"], "Polygon")
        self.assertFalse(result.unused_geometry_ids)

    def test_many_facts_may_reference_one_area_without_assuming_one_to_one(self):
        result = join_boris_features(
            [self.fact("DEBB001z"), self.fact("DEBB002z")], [self.area()],
            expected_facts=2, expected_geometries=1)
        self.assertEqual(len(result.features), 2)

    def test_count_mismatch_fails_closed(self):
        with self.assertRaisesRegex(BorisJoinError, "numberMatched"):
            join_boris_features([self.fact()], [self.area()],
                                expected_facts=2, expected_geometries=1)

    def test_missing_reference_target_fails_closed(self):
        with self.assertRaisesRegex(BorisJoinError, "no matching area"):
            join_boris_features([self.fact(href="urn:adv:oid:missing")], [self.area()],
                                expected_facts=1, expected_geometries=1)

    def test_duplicate_area_identifier_is_ambiguous(self):
        with self.assertRaisesRegex(BorisJoinError, "geometry identifier is ambiguous"):
            join_boris_features([self.fact()], [self.area(), self.area()],
                                expected_facts=1, expected_geometries=2)

    def test_duplicate_fact_identifier_fails_closed(self):
        with self.assertRaisesRegex(BorisJoinError, "fact identifier is duplicated"):
            join_boris_features([self.fact(), self.fact()], [self.area()],
                                expected_facts=2, expected_geometries=1)

    def test_unsupported_or_empty_area_geometry_fails_closed(self):
        for geometry in ({"type": "Point", "coordinates": [13, 52]},
                         {"type": "Polygon", "coordinates": []}):
            area = self.area()
            area["geometry"] = geometry
            with self.subTest(geometry=geometry), self.assertRaises(BorisJoinError):
                join_boris_features([self.fact()], [area],
                                    expected_facts=1, expected_geometries=1)

    def test_unreferenced_geometries_are_reported_not_implicitly_joined(self):
        result = join_boris_features([self.fact()], [self.area(), self.area("unused")],
                                     expected_facts=1, expected_geometries=2)
        self.assertEqual(result.unused_geometry_ids, ("unused",))

    def test_reserved_area_namespace_collision_fails_closed(self):
        fact = self.fact()
        fact["properties"]["boris_area"] = "source-value"
        with self.assertRaisesRegex(BorisJoinError, "reserved area namespace"):
            join_boris_features([fact], [self.area()], expected_facts=1, expected_geometries=1)


if __name__ == "__main__":
    unittest.main()
