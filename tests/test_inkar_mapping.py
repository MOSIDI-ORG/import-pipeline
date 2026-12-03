import json
import unittest

from mosidi_importservice.engine import Record
from mosidi_importservice.inkar_mapping import INKARMappingError, INKARMappingReport, iter_inkar_attributes
from mosidi_importservice.sources.inkar import KEY_COLUMNS


def source(**changes):
    row = {"Bereich": "Raumbeobachtung", "ID": "10", "Kuerzel": "alo", "Indikator": "Arbeitslose",
           "Raumbezug": "Gemeinden", "Kennziffer": "01001000", "Name": "Flensburg",
           "Zeitbezug": "2023", "Wert": "123,50"}
    row.update(changes)
    return Record(json.dumps([row[x] for x in KEY_COLUMNS], ensure_ascii=False, separators=(",", ":")), row)


def config(**changes):
    result = {"source_id": "INKAR", "granularity": "Gemeindeebene", "indicator_fields": ["Indikator"]}
    result.update(changes)
    return result


class INKARMappingTests(unittest.TestCase):
    def test_maps_explicit_indicator_and_preserves_stable_key_and_decimal(self):
        original = source()
        report = INKARMappingReport()
        mapped = list(iter_inkar_attributes([original], config(), report))
        self.assertEqual(mapped[0].key, original.key)
        self.assertEqual(mapped[0].value["columns"], {"indikator": "Arbeitslose", "kennziffer": "01001000",
                         "wert": "123.5", "zeitbezug": 2023, "granularity": "Gemeindeebene",
                         "source": "INKAR", "data_type": None})
        self.assertTrue(report.complete)

    def test_composite_indicator_is_explicit(self):
        rows = list(iter_inkar_attributes([source()], config(indicator_fields=["Bereich", "Kuerzel", "Indikator"]),
                                          INKARMappingReport()))
        self.assertEqual(rows[0].value["columns"]["indikator"], "Raumbeobachtung|alo|Arbeitslose")

    def test_invalid_values_and_mismatched_keys_fail_closed(self):
        for record in (source(Wert="-"), source(Raumbezug="Kreise"), Record("wrong", source().value)):
            report = INKARMappingReport()
            with self.subTest(record=record), self.assertRaises(INKARMappingError):
                list(iter_inkar_attributes([record], config(), report))
            self.assertFalse(report.complete)

    def test_partial_consumption_is_not_complete(self):
        report = INKARMappingReport()
        it = iter_inkar_attributes([source(), source(Kennziffer="12051000")], config(), report)
        next(it)
        it.close()
        self.assertFalse(report.complete)


    def test_composite_indicator_preserves_conflicting_values(self):
        from decimal import Decimal

        first = source(Bereich="Bereich A", Kuerzel="A", Indikator="Beispiel", Wert="1,25")
        second = source(Bereich="Bereich A", Kuerzel="B", Indikator="Beispiel", Wert="2,50")
        report = INKARMappingReport()
        mapped = list(iter_inkar_attributes(
            [first, second],
            config(indicator_fields=["Bereich", "Kuerzel", "Indikator"]),
            report,
        ))
        self.assertTrue(report.complete)
        self.assertEqual(report.rows_mapped, 2)
        self.assertEqual({record.key for record in mapped}, {first.key, second.key})
        columns = [record.value["columns"] for record in mapped]
        self.assertEqual(len({row["indikator"] for row in columns}), 2)
        self.assertEqual(len({row["kennziffer"] for row in columns}), 1)
        self.assertEqual(len({row["zeitbezug"] for row in columns}), 1)
        self.assertEqual({Decimal(row["wert"]) for row in columns}, {Decimal("1.25"), Decimal("2.50")})
