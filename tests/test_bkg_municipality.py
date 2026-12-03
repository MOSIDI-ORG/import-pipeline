from __future__ import annotations

import unittest
from unittest.mock import patch

from mosidi_importservice import bkg_municipality as bkg

try:
    from osgeo import gdal, ogr, osr
    gdal.UseExceptions()
    ogr.UseExceptions()
except ImportError:  # pragma: no cover - availability depends on the test runtime
    gdal = ogr = osr = None


class _TransactionStatus:
    name = "INTRANS"


class _ConnectionInfo:
    transaction_status = _TransactionStatus()


class _Connection:
    info = _ConnectionInfo()
    autocommit = False


class _Cursor:
    def __init__(self, existing=(), bad_insert_at=None):
        self.connection = _Connection()
        self.existing = list(existing)
        self.inserted = []
        self.commands = []
        self.result = None
        self.bad_insert_at = bad_insert_at

    def execute(self, query, params=None):
        self.commands.append((query, params))
        self.result = None
        if query.startswith("SELECT id,ags,gf,ars,gen"):
            codes = params[0]
            self.result = [row for row in self.existing if row[1] in codes]
        elif query.startswith("INSERT INTO"):
            ags, ars, name, _geometry = params
            self.inserted.append(ags)
            if self.bad_insert_at == len(self.inserted):
                self.result = (1, ags, 4, ars, name, False, False, 4326, 2, "ST_MultiPolygon")
            else:
                self.result = (len(self.inserted), ags, 4, ars, name, True, True, 4326, 2,
                               "ST_MultiPolygon")
        elif query.startswith("ROLLBACK TO SAVEPOINT"):
            self.inserted.clear()

    def fetchall(self):
        return list(self.result or [])

    def fetchone(self):
        return self.result


@unittest.skipIf(ogr is None, "GDAL/OGR is unavailable")
class BKGPreparationTests(unittest.TestCase):
    codes = ("01001001", "01001002")

    def _source(self, *, duplicate=False, invalid=False):
        driver = ogr.GetDriverByName("MEM")
        dataset = driver.CreateDataSource("")
        spatial_ref = osr.SpatialReference()
        spatial_ref.ImportFromEPSG(25832)
        layer = dataset.CreateLayer("vg250_gem", srs=spatial_ref, geom_type=ogr.wkbUnknown)
        for name, kind in (("AGS", ogr.OFTString), ("ARS", ogr.OFTString),
                           ("GEN", ogr.OFTString), ("GF", ogr.OFTInteger)):
            layer.CreateField(ogr.FieldDefn(name, kind))
        features = [
            ("01001001", "010010000001", "Gemeinde Eins", 4,
             "POLYGON ((500000 5600000, 501000 5600000, 501000 5601000, 500000 5601000, 500000 5600000))"),
            ("01001002", "010010000002", "Gemeinde Zwei", 4,
             "POLYGON ((502000 5600000, 503000 5600000, 503000 5601000, 502000 5601000, 502000 5600000))"),
            ("01001003", "010010000003", "Nicht angefordert", 4,
             "POLYGON ((504000 5600000, 505000 5600000, 505000 5601000, 504000 5601000, 504000 5600000))"),
        ]
        if duplicate:
            features.append(features[0])
        for ags, ars, name, gf, wkt in features:
            feature = ogr.Feature(layer.GetLayerDefn())
            feature.SetField("AGS", ags)
            feature.SetField("ARS", ars)
            feature.SetField("GEN", name)
            feature.SetField("GF", gf)
            geometry = ogr.CreateGeometryFromWkt("POLYGON EMPTY" if invalid and ags == self.codes[0] else wkt)
            feature.SetGeometry(geometry)
            layer.CreateFeature(feature)
            feature = None
        return dataset, layer

    def _prepare(self, layer):
        digest = bkg.BKG_GPKG_SHA256
        with patch.object(bkg, "BKG_GPKG_SHA256", digest):
            return bkg._prepare_layer(layer, allowed_ags=self.codes, source_sha256=digest)

    def test_selects_allowlisted_land_rows_and_retains_source_provenance(self):
        dataset, layer = self._source()
        prepared = self._prepare(layer)
        self.assertEqual(prepared.requested_ags, self.codes)
        self.assertEqual(tuple(row[0] for row in prepared.rows), self.codes)
        self.assertEqual((prepared.source_layer, prepared.reference_date,
                          prepared.source_epsg, prepared.geometry_epsg,
                          prepared.license_id),
                         ("vg250_gem", "2023-12-31", 25832, 4326, "dl-de/by-2-0"))
        self.assertEqual(prepared.source_sha256, bkg.BKG_GPKG_SHA256)
        self.assertEqual(len(prepared.content_sha256), 64)
        for _ags, _ars, _name, geometry_json in prepared.rows:
            geometry = ogr.CreateGeometryFromJson(geometry_json)
            self.assertTrue(geometry.IsValid())
            self.assertEqual(geometry.GetGeometryName().upper(), "POLYGON")
            minx, maxx, miny, maxy = geometry.GetEnvelope()
            self.assertTrue(5 <= minx <= maxx <= 16 and 47 <= miny <= maxy <= 56)
        dataset = None

    def test_rejects_missing_duplicate_or_invalid_land_rows(self):
        dataset, layer = self._source(duplicate=True)
        with self.assertRaises(bkg.BKGGeometryError):
            self._prepare(layer)
        dataset = None
        dataset, layer = self._source(invalid=True)
        with self.assertRaises(bkg.BKGGeometryError):
            self._prepare(layer)
        dataset = None

    def test_requires_exact_coverage_of_dynamic_allowlist_and_pinned_digest(self):
        dataset, layer = self._source()
        with self.assertRaises(bkg.BKGGeometryError):
            bkg._prepare_layer(
                layer, allowed_ags=(*self.codes, "01001004"),
                source_sha256=bkg.BKG_GPKG_SHA256,
            )
        with self.assertRaises(bkg.BKGGeometryError):
            bkg._prepare_layer(
                layer, allowed_ags=self.codes, source_sha256="0" * 64,
            )
        dataset = None

    def test_rejects_duplicate_and_unbounded_allowlists(self):
        with self.assertRaises(bkg.BKGGeometryError):
            bkg._normalize_codes(("01001001", "01001001"))
        with self.assertRaises(bkg.BKGGeometryError):
            bkg._normalize_codes(tuple(f"{i:08d}" for i in range(100_001)))


class BKGTargetTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if ogr is None:
            raise unittest.SkipTest("GDAL/OGR is unavailable")
        cls._source_dataset, layer = BKGPreparationTests()._source()
        digest = bkg.BKG_GPKG_SHA256
        with patch.object(bkg, "BKG_GPKG_SHA256", digest):
            cls.prepared = bkg._prepare_layer(
                layer, allowed_ags=BKGPreparationTests.codes, source_sha256=digest,
            )

    @classmethod
    def tearDownClass(cls):
        cls._source_dataset = None

    def test_inserts_only_missing_rows_and_never_updates_or_deletes(self):
        cursor = _Cursor()
        result = bkg.add_missing_bkg_municipalities(cursor, self.prepared)
        self.assertEqual(result, {"matched": 0, "inserted": 2})
        self.assertEqual(cursor.inserted, list(BKGPreparationTests.codes))
        sql = " ".join(query for query, _params in cursor.commands).upper()
        self.assertIn("INSERT INTO PUBLIC.\"GEMEINDEEBENE\"", sql)
        self.assertFalse(any(query.upper().startswith(("UPDATE ", "DELETE "))
                             for query, _params in cursor.commands))
        self.assertIn("SAVEPOINT", sql)
        self.assertIn("RELEASE SAVEPOINT", sql)

    def test_existing_land_row_is_preserved_and_counted(self):
        ags, ars, name, _geom = self.prepared.rows[0]
        existing = (5, ags, 4, ars, name, True, True, 4326, 2, "ST_MultiPolygon")
        cursor = _Cursor(existing=(existing,))
        result = bkg.add_missing_bkg_municipalities(cursor, self.prepared)
        self.assertEqual(result, {"matched": 1, "inserted": 1})
        self.assertEqual(cursor.inserted, [BKGPreparationTests.codes[1]])
        self.assertFalse(any(query.startswith(("UPDATE", "DELETE"))
                             for query, _params in cursor.commands))

    def test_failure_after_an_insert_rolls_back_to_savepoint(self):
        cursor = _Cursor(bad_insert_at=2)
        with self.assertRaises(bkg.BKGGeometryError):
            bkg.add_missing_bkg_municipalities(cursor, self.prepared)
        self.assertEqual(cursor.inserted, [])
        self.assertTrue(any(query.startswith("ROLLBACK TO SAVEPOINT")
                            for query, _params in cursor.commands))

    def test_requires_existing_transaction(self):
        cursor = _Cursor()
        cursor.connection.autocommit = True
        with self.assertRaises(bkg.BKGGeometryError):
            bkg.add_missing_bkg_municipalities(cursor, self.prepared)

    def test_rejects_tampered_stage_digest_before_sql(self):
        from dataclasses import replace
        tampered = replace(self.prepared, content_sha256="0" * 64)
        cursor = _Cursor()
        with self.assertRaises(bkg.BKGGeometryError):
            bkg.add_missing_bkg_municipalities(cursor, tampered)
        self.assertEqual(cursor.commands, [])


if __name__ == "__main__":
    unittest.main()
