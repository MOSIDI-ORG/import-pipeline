import unittest

from mosidi_importservice.geography_crosswalk import GeographyCrosswalk, GeographyCrosswalkError
from mosidi_importservice.regional_mapping import MappingReport, RegionalMappingError, iter_regional_records


def crosswalk(entries):
    return {"target_granularity": "Gemeindeebene", "entries": entries}


def entry(source="F00001", target="01234567", valid_from=2020, valid_to=2025):
    return {"source": source, "target": target, "valid_from": valid_from, "valid_to": valid_to,
            "evidence": "verified synthetic reference"}


class GeographyCrosswalkTests(unittest.TestCase):
    def test_time_window_and_leading_zero_are_preserved(self):
        lookup = GeographyCrosswalk(crosswalk([entry(), entry(target="01234568", valid_from=2026, valid_to=2030)]),
                                   "Gemeindeebene")
        self.assertEqual(lookup.lookup("F00001", 2025), "01234567")
        self.assertEqual(lookup.lookup("F00001", 2026), "01234568")
        self.assertIsNone(lookup.lookup("F00001", 2019))

    def test_bezirke_crosswalk_accepts_only_explicit_two_digit_targets(self):
        config = {"target_granularity": "Bezirke", "entries": [
            {"source": "11001001", "target": "01", "valid_from": 2025,
             "valid_to": 2025, "evidence": "verified source crosswalk"}
        ]}
        lookup = GeographyCrosswalk(config, "Bezirke")
        self.assertEqual(lookup.lookup("11001001", 2025), "01")
        for target in ("1", "00", "13", "11001001"):
            bad = {**config, "entries": [{**config["entries"][0], "target": target}]}
            with self.subTest(target=target), self.assertRaises(GeographyCrosswalkError):
                GeographyCrosswalk(bad, "Bezirke")

    def test_overlapping_periods_and_missing_evidence_are_rejected(self):
        for entries in ([entry(), entry(target="01234568", valid_from=2025, valid_to=2030)],
                        [{**entry(), "evidence": ""}]):
            with self.subTest(entries=entries), self.assertRaises(GeographyCrosswalkError):
                GeographyCrosswalk(crosswalk(entries), "Gemeindeebene")

    def test_regional_mapping_requires_a_temporally_valid_crosswalk(self):
        cfg = {"source_id": "statistics:test", "granularity": "Gemeindeebene", "geo_field": "geo",
               "time_field": "time", "value_field": "value", "indicator_fields": ["metric"],
               "key_fields": ["metric", "geo", "time", "level"], "filters": {"level": ["FGEMEIN"]},
               "geo_crosswalk": crosswalk([entry()])}
        row = {"metric": "debt", "geo": "F00001", "time": "2024", "value": "5,25", "level": "FGEMEIN"}
        report = MappingReport()
        mapped = list(iter_regional_records([row], cfg, report))
        self.assertEqual(mapped[0].value["columns"]["kennziffer"], "01234567")
        self.assertEqual(report.geography_mapped, 1)
        with self.assertRaisesRegex(RegionalMappingError, "no evidenced mapping"):
            list(iter_regional_records([{**row, "time": "2019"}], cfg, MappingReport()))

    def test_distinct_source_keys_cannot_collide_in_the_target(self):
        cfg = {"source_id": "statistics:test", "granularity": "Gemeindeebene", "geo_field": "geo",
               "time_field": "time", "value_field": "value", "indicator_fields": ["metric"],
               "key_fields": ["metric", "geo", "time", "level"], "filters": {"level": ["FGEMEIN"]},
               "geo_crosswalk": crosswalk([entry(), entry(source="F00002")])}
        row = {"metric": "debt", "geo": "F00001", "time": "2024", "value": "5", "level": "FGEMEIN"}
        with self.assertRaisesRegex(RegionalMappingError, "same target identity"):
            list(iter_regional_records([row, {**row, "geo": "F00002"}], cfg, MappingReport()))


if __name__ == "__main__":
    unittest.main()
