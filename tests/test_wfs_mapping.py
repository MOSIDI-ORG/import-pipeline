import unittest

from mosidi_importservice.engine import Record
from mosidi_importservice.wfs_mapping import WFSMappingError, WFSMappingReport, iter_wfs_attributes


def config(**overrides):
    result = {"source_id": "wfs:solar", "granularity": "Gemeindeebene", "geo_field": "ags",
              "year_field": "year", "key_fields": ["uuid"],
              "value_fields": {"count": "solar.count", "power": "solar.power"}}
    result.update(overrides)
    return result


def feature(fid="session-fid", **overrides):
    props = {"uuid": "2025-01234567", "ags": "01234567", "year": 2025,
             "count": 4, "power": 12.5}
    props.update(overrides)
    return Record(fid, {"properties": props})


class WFSMappingTests(unittest.TestCase):
    def test_string_fields_map_geographic_key_and_numeric_values(self):
        report = WFSMappingReport()
        rows = list(iter_wfs_attributes(
            [feature(year="2025", count="4", power="12.5")], config(), report))
        self.assertEqual(rows[0].value["columns"]["kennziffer"], "01234567")
        self.assertEqual(rows[0].value["columns"]["zeitbezug"], 2025)
        self.assertEqual(rows[1].value["columns"]["wert"], "12.5")
        self.assertTrue(report.complete)

    def test_preserves_geographic_key_and_uses_stable_feature_property(self):
        report = WFSMappingReport()
        actual = list(iter_wfs_attributes([feature()], config(), report))
        repeat = list(iter_wfs_attributes([feature(fid="other-session-id")], config(), WFSMappingReport()))
        self.assertEqual(actual, repeat)
        self.assertEqual(actual[0].value["columns"], {
            "indikator": "solar.count", "kennziffer": "01234567", "wert": "4",
            "zeitbezug": 2025, "granularity": "Gemeindeebene", "source": "wfs:solar", "data_type": None})
        self.assertEqual(actual[1].value["columns"]["wert"], "12.5")
        self.assertTrue(report.complete)

    def test_duplicate_source_and_target_identities_abort(self):
        for second in (feature(), feature(uuid="other")):
            report = WFSMappingReport()
            with self.subTest(second=second), self.assertRaises(WFSMappingError):
                list(iter_wfs_attributes([feature(), second], config(), report))
            self.assertFalse(report.complete)

    def test_nulls_fail_closed_unless_explicitly_skipped(self):
        with self.assertRaises(WFSMappingError):
            list(iter_wfs_attributes([feature(power=None)], config(), WFSMappingReport()))
        report = WFSMappingReport()
        rows = list(iter_wfs_attributes([feature(power=None)], config(null_policy="skip"), report))
        self.assertEqual(len(rows), 1)
        self.assertEqual(report.values_skipped, 1)
        self.assertTrue(report.complete)

    def test_explicit_sentinel_is_skipped_with_stable_key_only_for_configured_field(self):
        config_with_sentinel = config(value_fields={"count": "solar.count", "power": "solar.power",
                                                    "missing": "solar.missing"},
                                      sentinel_values={"count": [-9999]}, null_policy="skip")
        row = feature(count="-9999.0", power=4, missing=-9999)
        report = WFSMappingReport()
        records = list(iter_wfs_attributes([row], config_with_sentinel, report))
        self.assertEqual([r.key for r in records], ['["2025-01234567","power"]',
                                                   '["2025-01234567","missing"]'])
        self.assertEqual(records[1].value["columns"]["wert"], "-9999")
        self.assertEqual(report.values_skipped, 1)
        self.assertEqual(report.skipped_keys,
                         [( '["2025-01234567","count"]', '["2025-01234567"]', "count")])

    def test_invalid_sentinel_configuration_fails_closed(self):
        for sentinels in ({"not-mapped": [-9999]}, {"count": []}, {"count": [True]}, {"count": ["n/a"]}):
            with self.subTest(sentinels=sentinels), self.assertRaises(WFSMappingError):
                list(iter_wfs_attributes([feature()], config(sentinel_values=sentinels), WFSMappingReport()))

    def test_yyyymm_requires_explicit_format_and_valid_month(self):
        with self.assertRaises(WFSMappingError):
            list(iter_wfs_attributes([feature(year=202412)], config(), WFSMappingReport()))
        result = list(iter_wfs_attributes([feature(year=202412)], config(time_format="YYYYMM"), WFSMappingReport()))
        self.assertEqual(result[0].value["columns"]["zeitbezug"], 2024)
        with self.assertRaises(WFSMappingError):
            list(iter_wfs_attributes([feature(year=202413)], config(time_format="YYYYMM"), WFSMappingReport()))

    def test_invalid_numbers_and_missing_properties_abort(self):
        for value in (True, float("nan"), "1,5", "1e9999"):
            with self.subTest(value=value), self.assertRaises(WFSMappingError):
                list(iter_wfs_attributes([feature(power=value)], config(), WFSMappingReport()))
        with self.assertRaises(WFSMappingError):
            list(iter_wfs_attributes([Record("x", {"properties": {}})], config(), WFSMappingReport()))

    def test_partial_consumption_never_marks_complete(self):
        report = WFSMappingReport()
        it = iter_wfs_attributes([feature()], config(), report)
        next(it)
        it.close()
        self.assertFalse(report.complete)

    def test_empty_and_ambiguous_configuration_fail(self):
        for bad in ({}, config(value_fields={"count": "same", "power": "same"}), config(max_features=0)):
            with self.subTest(config=bad), self.assertRaises(WFSMappingError):
                list(iter_wfs_attributes([feature()], bad, WFSMappingReport()))
        with self.assertRaises(WFSMappingError):
            list(iter_wfs_attributes([], config(), WFSMappingReport()))


if __name__ == "__main__":
    unittest.main()
