import unittest

from mosidi_importservice.sources.inkar import (
    BoundedMemoryKeyIndex, INKARSourceError, REQUIRED_COLUMNS, normalize_inkar_rows,
)


def row(**overrides):
    values = {
        "Bereich": "EU", "ID": "18668", "Kuerzel": "q_alo",
        "Indikator": "Arbeitslosenquote", "Raumbezug": "EU27",
        "Kennziffer": "EU27", "Name": "Europäische Union - 27 Länder (ab 2020)",
        "Zeitbezug": "2021", "Wert": "7,00",
    }
    values.update(overrides)
    return values


class INKARTests(unittest.TestCase):
    def test_2025_fields_and_original_value(self):
        record = next(normalize_inkar_rows([row()]))
        self.assertEqual(record.value["Wert"], "7,00")
        self.assertEqual(record.key, '["EU27","EU","q_alo","Arbeitslosenquote","2021"]')
        self.assertEqual(set(record.value), set(REQUIRED_COLUMNS))

    def test_json_array_keys_do_not_collide_and_preserve_unicode(self):
        first = row(Kennziffer="a|b", Bereich="c", Kuerzel="ü")
        second = row(Kennziffer="a", Bereich="b|c", Kuerzel="ü")
        records = list(normalize_inkar_rows([first, second]))
        self.assertNotEqual(records[0].key, records[1].key)
        self.assertIn("ü", records[0].key)

    def test_empty_key_and_missing_column_fail(self):
        with self.assertRaises(INKARSourceError):
            list(normalize_inkar_rows([row(Kennziffer=" ")]))
        malformed = row()
        del malformed["Kuerzel"]
        with self.assertRaises(INKARSourceError):
            list(normalize_inkar_rows([malformed]))

    def test_duplicate_key_and_explicit_raumbezug_filter(self):
        with self.assertRaises(INKARSourceError):
            list(normalize_inkar_rows([row(), row(ID="other")]))
        records = list(normalize_inkar_rows([row(), row(Raumbezug="DE"), row(Kennziffer="x", Raumbezug="DE")], raumbezug="DE"))
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0].value["Raumbezug"], "DE")

    def test_default_index_limit_fails_cleanly(self):
        with self.assertRaises(INKARSourceError):
            list(normalize_inkar_rows([row(), row(Kennziffer="second")], max_keys=1))

    def test_injected_key_index_checks_uniqueness(self):
        class Index:
            def __init__(self):
                self.keys = set()

            def add(self, key):
                if key in self.keys:
                    return False
                self.keys.add(key)
                return True

        index = Index()
        records = list(normalize_inkar_rows([row(), row(Kennziffer="next")], key_index=index))
        self.assertEqual(len(records), 2)
        self.assertEqual(len(index.keys), 2)
        with self.assertRaises(INKARSourceError):
            list(normalize_inkar_rows([row()], key_index=index))

    def test_memory_index_rejects_invalid_limit(self):
        with self.assertRaises(ValueError):
            BoundedMemoryKeyIndex(0)


if __name__ == "__main__":
    unittest.main()
