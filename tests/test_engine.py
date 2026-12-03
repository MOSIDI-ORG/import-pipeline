from contextlib import contextmanager
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mosidi_importservice.adapters import prepare_csv, prepare_wfs
from mosidi_importservice.engine import (
    ImportFailure, PreparedSource, Record, SourcePlan, compare_records,
    run_sources, write_report,
)


class MemoryStore:
    """Nur Testdatenbank mit Rollback; kein Ersatz für PostgreSQL/PostGIS."""

    def __init__(self, records):
        self.records = deepcopy(records)
        self.fail = set()

    @contextmanager
    def transaction(self, source_id):
        before = deepcopy(self.records)
        try:
            yield
        except Exception:
            self.records = before
            raise

    def read_source(self, source_id):
        return self.records.get(source_id, [])

    def replace_source(self, source_id, records):
        self.records[source_id] = list(records)
        if source_id in self.fail:
            raise RuntimeError("simulierter Schreibfehler")


class EngineTests(unittest.TestCase):
    def test_zwei_quelltypen_bis_zum_bericht_und_wiederholung(self):
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            path = Path(folder) / "daten.csv"
            path.write_text("id,wert\n001,42\n", encoding="utf-8")
            feature = {"type": "Feature", "id": "objekt.1", "properties": {"name": "Test"},
                       "geometry": {"type": "Point", "coordinates": [13.0, 52.0]}}
            plans = [
                SourcePlan("wfs", lambda: prepare_wfs({"url": "https://example.invalid"})),
                SourcePlan("csv", lambda: prepare_csv({"source": {"path": str(path)},
                                                       "key_fields": ["id"]})),
            ]
            store = MemoryStore({})
            with patch("mosidi_importservice.adapters.fetch_wfs", return_value=[feature]):
                first = run_sources(plans, store)
                second = run_sources(plans, store)
            self.assertEqual([r["status"] for r in first["sources"]], ["success", "success"])
            self.assertEqual([r["added"] for r in first["sources"]], [1, 1])
            self.assertEqual([(r["added"], r["changed"], r["deleted"]) for r in second["sources"]],
                             [(0, 0, 0), (0, 0, 0)])

    def test_fachliche_aenderungen_vor_ersatz(self):
        before = [Record("a", {"wert": 1}), Record("b", {"wert": 2})]
        after = [Record("a", {"wert": 3}), Record("c", {"wert": 4})]
        self.assertEqual((1, 1, 1), tuple(vars(compare_records(before, after)).values()))

    def test_unvollstaendiger_abruf_erhaelt_altstand_und_andere_quelle_laeuft(self):
        original = [Record("alt", {"wert": 1})]
        store = MemoryStore({"wfs": original, "csv": original})

        def broken_fetch():
            raise TimeoutError("https://example.invalid/?password=geheim")

        plans = [
            SourcePlan("wfs", broken_fetch),
            SourcePlan("csv", lambda: PreparedSource([Record("neu", {"wert": 2})])),
        ]
        report = run_sources(plans, store)
        self.assertEqual(store.records["wfs"], original)
        self.assertEqual(store.records["csv"], [Record("neu", {"wert": 2})])
        self.assertEqual([r["status"] for r in report["sources"]], ["error", "success"])
        self.assertNotIn("geheim", json.dumps(report))

    def test_doppelte_schluessel_und_leerer_abruf_schuetzen_altstand(self):
        original = [Record("alt", {"wert": 1})]
        for prepared in (
            PreparedSource([]),
            PreparedSource([Record("x", {"wert": 1}), Record("x", {"wert": 2})]),
        ):
            with self.subTest(prepared=prepared):
                store = MemoryStore({"quelle": original})
                report = run_sources([SourcePlan("quelle", lambda: prepared)], store)
                self.assertEqual(store.records["quelle"], original)
                self.assertEqual(report["sources"][0]["status"], "error")

    def test_schreibfehler_rollt_quelle_zurueck(self):
        original = [Record("alt", {"wert": 1})]
        store = MemoryStore({"quelle": original})
        store.fail.add("quelle")
        report = run_sources([SourcePlan("quelle", lambda: PreparedSource(
            [Record("neu", {"wert": 2})]))], store)
        self.assertEqual(store.records["quelle"], original)
        self.assertEqual(report["sources"][0]["status"], "error")

    def test_invalid_and_absent_source_deletions_are_counted_separately(self):
        old = [Record("invalid", {"wert": 1}), Record("valid", {"wert": 2}),
               Record("absent", {"wert": 3})]
        store = MemoryStore({"csv": old})
        prepared = PreparedSource(
            [Record("valid", {"wert": 2})], skipped_value_keys=("invalid",),
            skipped_value_action="omit",
        )
        row = run_sources([SourcePlan("csv", lambda: prepared)], store)["sources"][0]
        self.assertEqual((row["deleted"], row["skipped_value_action"],
                          row["skipped_value_deleted"], row["source_absent_deleted"]),
                         (2, "omit", 1, 1))
        self.assertEqual(store.records["csv"], [Record("valid", {"wert": 2})])

    def test_doppelte_quellenkennung_verhindert_jeden_schreibvorgang(self):
        original = [Record("alt", {"wert": 1})]
        store = MemoryStore({"quelle": original})
        plan = SourcePlan("quelle", lambda: PreparedSource([Record("neu", {"wert": 2})]))
        with self.assertRaises(ImportFailure):
            run_sources([plan, plan], store)
        self.assertEqual(store.records["quelle"], original)

    def test_bericht_ist_lesbar_und_utf8(self):
        # Der Testordner liegt ausdrücklich im Projekt, nicht im System-TEMP.
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            path = Path(folder) / "bericht.json"
            write_report({"warnungen": ["Geometrie ungültig"]}, path)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["warnungen"],
                             ["Geometrie ungültig"])
            with self.assertRaises(ImportFailure):
                write_report({"warnungen": []}, path)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["warnungen"],
                             ["Geometrie ungültig"])


if __name__ == "__main__":
    unittest.main()
