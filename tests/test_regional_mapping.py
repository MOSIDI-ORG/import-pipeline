import unittest

from mosidi_importservice.regional_mapping import MappingReport, RegionalMappingError, iter_regional_records


def config(**changes):
    result = {"source_id": "regional:population", "granularity": "Gemeindeebene",
              "geo_field": "geo", "time_field": "time", "value_field": "value",
              "indicator_fields": ["stat", "metric", "dimension"],
              "key_fields": ["stat", "metric", "dimension", "geo", "time", "level"],
              "filters": {"level": ["GEMEIN"]}}
    result.update(changes)
    return result


def row(**changes):
    result = {"stat": "12411", "metric": "BEVSTD", "dimension": "NATD",
              "geo": "07131072", "time": "2025-12-31", "value": "1,25", "level": "GEMEIN"}
    result.update(changes)
    return result


class RegionalMappingTests(unittest.TestCase):
    def test_mapping_preserves_identifiers_and_exact_decimal(self):
        report = MappingReport()
        records = list(iter_regional_records([row(), row(dimension="NATA", value="-")], config(), report))
        self.assertTrue(report.complete)
        self.assertEqual(report.skipped_value_action, "omit")
        self.assertEqual((report.rows_read, report.rows_mapped, report.rows_skipped), (2, 1, 1))
        self.assertEqual(records[0].value["columns"], {
            "indikator": "12411|BEVSTD|NATD", "kennziffer": "07131072", "wert": "1.25",
            "zeitbezug": 2025, "granularity": "Gemeindeebene", "source": "regional:population",
            "data_type": None})

    def test_skipped_value_action_is_explicit_and_validated(self):
        report = MappingReport()
        list(iter_regional_records([row(), row(dimension="NATA", value="-")],
                                   config(skipped_value_action="preserve"), report))
        self.assertEqual(report.skipped_value_action, "preserve")
        with self.assertRaises(RegionalMappingError):
            list(iter_regional_records([row()], config(skipped_value_action="delete-all"), MappingReport()))

    def test_filters_other_levels_and_handles_escaped_dimension(self):
        report = MappingReport()
        records = list(iter_regional_records([row(level="KREISE"), row(dimension="a|b")], config(), report))
        self.assertEqual(report.rows_filtered, 1)
        self.assertEqual(records[0].value["columns"]["indikator"], "12411|BEVSTD|a\\|b")

    def test_source_symbol_is_converted_only_when_configured(self):
        report = MappingReport()
        records = list(iter_regional_records([row(value="-")], config(numeric_symbols={"-": "0"}), report))
        self.assertEqual(records[0].value["columns"]["wert"], "0")
        self.assertEqual(report.warnings, {"configured_numeric_symbol": 1})

    def test_quality_flag_must_be_explicit_and_uniform_for_numeric_values(self):
        report = MappingReport()
        rows = [row(value_q="e"), row(geo="12051000", value="-", value_q="")]
        records = list(iter_regional_records(rows, config(quality_field="value_q", required_quality="e"), report))
        self.assertEqual(len(records), 1)
        self.assertEqual(report.quality_counts, {"e": 1})
        for options, source in (({}, row(value_q="e")),
                                ({"quality_field": "value_q", "required_quality": "e"}, row(value_q="p")),
                                ({"quality_field": "value_q"}, row(value_q="e"))):
            with self.subTest(options=options), self.assertRaises(RegionalMappingError):
                list(iter_regional_records([source], config(**options), MappingReport()))

    def test_decimal_normalization_preserves_numeric_value_without_rounding(self):
        report = MappingReport()
        records = list(iter_regional_records([row(value="-0,000"),
                    row(geo="12051000", value="123456789012345678901234567890,0001")], config(), report))
        self.assertEqual(records[0].value["columns"]["wert"], "0")
        self.assertEqual(records[1].value["columns"]["wert"], "123456789012345678901234567890.0001")

    def test_duplicate_source_or_projected_year_aborts(self):
        for rows in ([row(), row()], [row(time="2025-01-01"), row(time="2025-12-31")]):
            report = MappingReport()
            with self.subTest(rows=rows), self.assertRaises(RegionalMappingError):
                list(iter_regional_records(rows, config(), report))
            self.assertFalse(report.complete)

    def test_rejects_unrepresented_key_dimensions_and_empty_source(self):
        with self.assertRaises(RegionalMappingError):
            list(iter_regional_records([row()], config(key_fields=["geo", "time", "unmapped"]), MappingReport()))
        with self.assertRaises(RegionalMappingError):
            list(iter_regional_records([row(value="-")], config(), MappingReport()))

    def test_incomplete_consumption_is_not_marked_complete(self):
        report = MappingReport()
        records = iter_regional_records([row(), row(geo="12051000")], config(), report)
        next(records)
        records.close()
        self.assertFalse(report.complete)


if __name__ == "__main__":
    unittest.main()
