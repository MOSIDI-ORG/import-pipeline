import os
import tempfile
import unittest
from pathlib import Path

from mosidi_importservice.inkar_metadata import (
    EXPECTED_SHEETS,
    INKARMetadataCatalog,
    MetadataRecord,
)

try:
    from openpyxl import Workbook
except ImportError:
    Workbook = None


@unittest.skipIf(Workbook is None, "openpyxl is an optional test dependency")
class INKARMetadataTests(unittest.TestCase):
    def make_book(self, path, *, duplicate=False):
        workbook = Workbook()
        workbook.active.title = EXPECTED_SHEETS[0]
        for name in EXPECTED_SHEETS[1:]:
            sheet = workbook.create_sheet(name)
            sheet.append([f"Title: {name}"])
            sheet.append(["Kurzname", "Name", "Algorithmus", "M_ID", "Kürzel",
                          "Anmerkungen", "Statistische Grundlagen", "Gemeinden"])
        de = workbook["Raumbeobachtung DE"]
        de.append(["Demo-Indikator", "Demonstration", None, 77, "demo", None, "basis", "Gemeinden"])
        if duplicate:
            workbook["ZOM"].append(["Demo-Indikator", "Demonstration", None, 77, "demo", None, "basis", "Gemeinden"])
        workbook.save(path)

    def test_exact_match_statuses_and_original_values(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            path = Path(folder) / "metadata.xlsx"
            self.make_book(path)
            catalog = INKARMetadataCatalog.from_xlsx(path)
            self.assertEqual(catalog.lookup("demo", "Demo-Indikator").status, "unique")
            record = catalog.lookup("demo", "Demonstration").record
            self.assertEqual(record.as_dict()["M_ID"], 77)
            self.assertEqual(catalog.lookup("DEMO", "Demo-Indikator").status, "missing")
            self.assertEqual(catalog.lookup("demo", "absent").status, "missing")
            self.assertEqual(catalog.lookup("demo", "Demo-Indikator", sheet="ZOM").status, "missing")

    def test_ambiguous_match_is_never_first_candidate(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            path = Path(folder) / "metadata.xlsx"
            self.make_book(path, duplicate=True)
            catalog = INKARMetadataCatalog.from_xlsx(path)
            result = catalog.lookup("demo", "Demo-Indikator")
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.record)
            self.assertEqual(len(result.candidates), 2)


@unittest.skipIf(Workbook is None, "openpyxl is an optional test dependency")
class INKARMetadataRealWorkbookTests(unittest.TestCase):
    """Optional local evidence test; enabled only for the supplied workbook."""

    def test_supplied_workbook_integrity_and_known_indicator(self):
        filename = os.environ.get("MOSIDI_INKAR_METADATA_WORKBOOK")
        if not filename:
            self.skipTest("no optional metadata workbook was explicitly selected")
        source = Path(filename)
        if not source.is_file():
            self.skipTest("supplied HOME workbook is not available")
        catalog = INKARMetadataCatalog.from_xlsx(source)
        self.assertEqual(len(catalog.sha256), 64)
        self.assertEqual(
            catalog.lookup("q_alo", "Arbeitslosenquote", sheet="Raumbeobachtung EU").status,
            "unique",
        )
        # The bounded CSV row used by the existing INKAR fixture resolves by
        # Kürzel + Indikator; its separate ID is not an M_ID join key.
        sample_csv_row = {
            "ID": "18668",
            "Kuerzel": "q_alo",
            "Indikator": "Arbeitslosenquote",
        }
        result = catalog.lookup(
            sample_csv_row["Kuerzel"], sample_csv_row["Indikator"],
            sheet="Raumbeobachtung EU",
        )
        self.assertEqual(result.status, "unique")
        self.assertNotEqual(str(result.record.as_dict()["M_ID"]), sample_csv_row["ID"])
        # CSV ID is intentionally not accepted as a lookup field.
        self.assertEqual(catalog.lookup("18668", "Arbeitslosenquote").status, "missing")


if __name__ == "__main__":
    unittest.main()
