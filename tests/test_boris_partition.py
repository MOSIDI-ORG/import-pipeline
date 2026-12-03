import sys
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch
import xml.etree.ElementTree as ET

try:
    from osgeo import gdal as _gdal  # noqa: F401
except ImportError:
    GDAL_AVAILABLE = False
else:
    GDAL_AVAILABLE = True

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mosidi_importservice.sources.boris_partition import (
    BorisFetchError,
    BorisResponseTooLarge,
    _ServiceProfile,
    _request,
    _sanitized_page,
    _bbox_kvp,
    _element_value,
    _features,
    fetch_boris_partitioned,
)


class BorisPartitionTests(unittest.TestCase):
    def test_http_failure_reports_status_without_url_or_response(self):
        private_url = "https://example.invalid/path?token=private"
        response = urllib.error.HTTPError(private_url, 400, "private server text", {}, None)
        opener = type("Opener", (), {"open": lambda self, *args, **kwargs: (_ for _ in ()).throw(response)})()
        with patch("urllib.request.build_opener", return_value=opener), \
                patch("mosidi_importservice.sources.boris_partition.time.sleep") as sleep:
            with self.assertRaisesRegex(BorisFetchError, "HTTP status 400") as caught:
                _request({"request": "GetCapabilities"}, timeout=1, max_bytes=1024)
        sleep.assert_not_called()
        self.assertNotIn("example.invalid", str(caught.exception))
        self.assertNotIn("token", str(caught.exception))
        self.assertNotIn("private server text", str(caught.exception))

    def test_transient_504_retries_and_succeeds(self):
        private_url = "https://example.invalid/path?token=private"
        failure = urllib.error.HTTPError(private_url, 504, "private server text", {}, None)
        response = MagicMock()
        response.__enter__.return_value = response
        response.geturl.return_value = "https://isk.geobasis-bb.de/ows/boris_wfs"
        response.read.return_value = b"<FeatureCollection/>"
        opener = Mock()
        opener.open.side_effect = [failure, response]
        with patch("urllib.request.build_opener", return_value=opener), \
                patch("mosidi_importservice.sources.boris_partition.time.sleep") as sleep:
            result = _request({"request": "GetFeature", "typeNames": "br:BR_Bodenrichtwert",
                               "resultType": "hits"}, timeout=1, max_bytes=1024)
        self.assertEqual(result, b"<FeatureCollection/>")
        self.assertEqual(opener.open.call_count, 2)
        sleep.assert_called_once_with(0.25)

    def test_transient_http_retries_are_bounded_and_report_only_safe_request_kind(self):
        private_url = "https://example.invalid/path?filter=private"
        failure = urllib.error.HTTPError(private_url, 504, "private server text", {}, None)
        opener = type("Opener", (), {"open": lambda self, *args, **kwargs: (_ for _ in ()).throw(failure)})()
        with patch("urllib.request.build_opener", return_value=opener), \
                patch("mosidi_importservice.sources.boris_partition.time.sleep") as sleep:
            with self.assertRaisesRegex(BorisFetchError, "Fakten-hits request failed \\(HTTP status 504\\)") as caught:
                _request({"request": "GetFeature", "typeNames": "br:BR_Bodenrichtwert",
                          "resultType": "hits", "filter": "private"}, timeout=1, max_bytes=1024)
        self.assertEqual(sleep.call_args_list, [((0.25,),), ((0.5,),)])
        self.assertNotIn("example.invalid", str(caught.exception))
        self.assertNotIn("private", str(caught.exception))
        self.assertNotIn("private server text", str(caught.exception))

    def test_epsg4326_bbox_uses_verified_lat_lon_kvp_axis_order(self):
        self.assertEqual(_bbox_kvp((10.0, 51.0, 14.0, 54.0)),
                         "51,10,54,14,urn:ogc:def:crs:EPSG::4326")

    def test_rejects_dtd_and_unexpected_external_href_without_loading(self):
        with self.assertRaisesRegex(BorisFetchError, "DTD/ENTITY"):
            _sanitized_page(b"<!DOCTYPE x [<!ENTITY e SYSTEM 'file:///x'>]><x/>", fact_layer=True)
        xml = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0"
          xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:br="urn:br"
          xmlns:xlink="http://www.w3.org/1999/xlink" numberMatched="1" numberReturned="1">
          <wfs:member><br:BR_Bodenrichtwert gml:id="F1">
          <br:gehoertZu xlink:href="https://not-allowed.example/geometry"/>
          </br:BR_Bodenrichtwert></wfs:member></wfs:FeatureCollection>'''
        with self.assertRaisesRegex(BorisFetchError, "not a local ADV object ID"):
            _sanitized_page(xml, fact_layer=True)

    def test_preserves_local_join_reference_and_known_codelist_uri_as_values(self):
        xml = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0"
          xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:br="urn:br"
          xmlns:xlink="http://www.w3.org/1999/xlink" numberMatched="1" numberReturned="1">
          <wfs:member><br:BR_Bodenrichtwert gml:id="F1">
          <br:gehoertZu xlink:href="urn:adv:oid:A1"/>
          <br:art xlink:href="https://registry.gdi-de.org/codelist/de.adv-online.gid/BR_Art_Nutzung/1100"/>
          <br:ergaenzung xlink:href="https://registry.gdi-de.org/codelist/de.adv-online.gid/BR_Ergaenzung_Nutzung/1002"/>
          </br:BR_Bodenrichtwert></wfs:member></wfs:FeatureCollection>'''
        cleaned, refs, omitted = _sanitized_page(xml, fact_layer=True)
        self.assertEqual(refs, {"F1": "urn:adv:oid:A1"})
        self.assertTrue(omitted)
        self.assertNotIn(b"xlink:href", cleaned)
        self.assertIn(b"registry.gdi-de.org/codelist/de.adv-online.gid/BR_Art_Nutzung/1100", cleaned)
        features, _ = _features(xml, fact_layer=True, expected=1)
        self.assertEqual(features[0]["properties"]["art"],
                         "https://registry.gdi-de.org/codelist/de.adv-online.gid/BR_Art_Nutzung/1100")
        self.assertEqual(features[0]["properties"]["ergaenzung"],
                         "https://registry.gdi-de.org/codelist/de.adv-online.gid/BR_Ergaenzung_Nutzung/1002")

    def test_rejects_unrecognized_or_malformed_supplement_codelist(self):
        template = '''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0"
          xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:br="urn:br"
          xmlns:xlink="http://www.w3.org/1999/xlink" numberMatched="1" numberReturned="1">
          <wfs:member><br:BR_Bodenrichtwert gml:id="F1">
          <br:gehoertZu xlink:href="urn:adv:oid:A1"/>
          <br:ergaenzung xlink:href="{}"/>
          </br:BR_Bodenrichtwert></wfs:member></wfs:FeatureCollection>'''
        for uri in (
            "https://registry.gdi-de.org/codelist/de.adv-online.gid/BR_Ergaenzung_Nutzung/1002?x=1",
            "https://registry.gdi-de.org/codelist/de.adv-online.gid/BR_Art_Nutzung/1100",
            "https://not-allowed.example/1002",
        ):
            with self.subTest(uri=uri), self.assertRaises(BorisFetchError):
                _sanitized_page(template.format(uri).encode(), fact_layer=True)

    def test_preserves_other_local_references_as_property_values(self):
        xml = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0"
          xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:br="urn:br"
          xmlns:xlink="http://www.w3.org/1999/xlink" numberMatched="1" numberReturned="1">
          <wfs:member><br:BR_Bodenrichtwert gml:id="F1">
          <br:gehoertZu xlink:href="urn:adv:oid:A1"/>
          <br:gemeinde xlink:href="urn:adv:oid:G1"/>
          </br:BR_Bodenrichtwert></wfs:member></wfs:FeatureCollection>'''
        features, _ = _features(xml, fact_layer=True, expected=1)
        self.assertEqual(features[0]["properties"]["gemeinde"], "urn:adv:oid:G1")

    def test_nested_xml_attributes_and_mixed_content_are_preserved(self):
        node = __import__("xml.etree.ElementTree", fromlist=["ElementTree"]).fromstring(
            '<p xmlns="urn:test" uom="EUR">vor<c code="A">wert</c>nach</p>')
        value = _element_value(node)
        self.assertEqual(value["@attributes"]["uom"], "EUR")
        self.assertEqual(value["#content"][0], {"text": "vor"})
        self.assertEqual(value["#content"][1]["element"], "{urn:test}c")
        self.assertEqual(value["#content"][1]["value"]["@attributes"]["code"], "A")
        self.assertEqual(value["#content"][1]["tail"], "nach")

    def test_area_identifier_codespace_and_repeated_identifiers_survive_parser_path(self):
        xml = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0"
          xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:br="urn:br"
          numberMatched="2" numberReturned="2">
          <wfs:member><br:BR_BodenrichtwertFlaeche gml:id="AREA1">
            <gml:identifier codeSpace="urn:example:codespace">source-text-one</gml:identifier>
            <gml:identifier>source-text-two</gml:identifier>
          </br:BR_BodenrichtwertFlaeche></wfs:member>
          <wfs:member><br:BR_BodenrichtwertFlaeche gml:id="AREA2">
            <gml:identifier>source-text-three</gml:identifier>
          </br:BR_BodenrichtwertFlaeche></wfs:member>
          </wfs:FeatureCollection>'''
        ogr_features = [
            {"type": "Feature", "id": "AREA1", "geometry": {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [0, 0]]]},
             "properties": {"identifier": "ogr-alias-one", "gml_id": "AREA1"}},
            {"type": "Feature", "id": "AREA2", "geometry": {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [0, 0]]]},
             "properties": {"identifier": "ogr-alias-two", "gml_id": "AREA2"}},
        ]
        with patch("mosidi_importservice.sources.boris_partition._parse_gml",
                   return_value=ogr_features):
            parsed, _ = _features(xml, fact_layer=False, expected=2)

        self.assertEqual(parsed[0]["properties"]["identifier"], "ogr-alias-one")
        self.assertEqual(parsed[0]["properties"]["gml_id"], "AREA1")
        self.assertEqual(parsed[0]["properties"]["boris_gml_identifier_metadata"], [
            {"text": "source-text-one", "codeSpace": "urn:example:codespace"},
            {"text": "source-text-two", "codeSpace": None},
        ])
        self.assertEqual(parsed[1]["properties"]["boris_gml_identifier_metadata"], [
            {"text": "source-text-three", "codeSpace": None},
        ])

        mismatched = [dict(feature, properties=dict(feature["properties"]))
                      for feature in ogr_features]
        mismatched[0]["id"] = "UNMATCHED"
        with patch("mosidi_importservice.sources.boris_partition._parse_gml",
                   return_value=mismatched):
            with self.assertRaisesRegex(BorisFetchError, "IDs do not match raw GML metadata"):
                _features(xml, fact_layer=False, expected=2)

    @unittest.skipUnless(GDAL_AVAILABLE, "requires working GDAL/OGR Python bindings")
    def test_gml32_fact_reference_and_area_crs_are_parsed(self):
        fact = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0"
          xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:br="urn:br"
          xmlns:xlink="http://www.w3.org/1999/xlink" numberMatched="1" numberReturned="1">
          <wfs:member><br:BR_Bodenrichtwert gml:id="F1">
          <br:bodenrichtwert>65.0</br:bodenrichtwert>
          <br:gehoertZu xlink:href="urn:adv:oid:A1"/>
          </br:BR_Bodenrichtwert></wfs:member></wfs:FeatureCollection>'''
        area = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0"
          xmlns:gml="http://www.opengis.net/gml/3.2"
          xmlns:br="http://www.adv-online.de/namespaces/adv/br/3.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://www.adv-online.de/namespaces/adv/br/3.0 https://example.invalid/br.xsd"
          numberMatched="1" numberReturned="1">
          <wfs:member><br:BR_BodenrichtwertFlaeche gml:id="A1">
          <gml:identifier codeSpace="urn:example:codespace">area-A1</gml:identifier><br:position>
          <gml:Polygon srsName="urn:ogc:def:crs:EPSG::4326"><gml:exterior><gml:LinearRing>
          <gml:posList>52 13 52 13.1 52 13</gml:posList>
          </gml:LinearRing></gml:exterior></gml:Polygon>
          </br:position></br:BR_BodenrichtwertFlaeche></wfs:member></wfs:FeatureCollection>'''
        facts, _ = _features(fact, fact_layer=True, expected=1)
        areas, _ = _features(area, fact_layer=False, expected=1)
        self.assertEqual(facts[0]["properties"]["gehoertZu"], "urn:adv:oid:A1")
        self.assertEqual(areas[0]["id"], "A1")
        self.assertEqual(areas[0]["properties"]["identifier"], "area-A1")
        self.assertEqual(areas[0]["properties"]["gml_id"], "A1")
        self.assertEqual(areas[0]["properties"]["boris_gml_identifier_metadata"], [
            {"text": "area-A1", "codeSpace": "urn:example:codespace"},
        ])
        self.assertEqual(areas[0]["geometry"]["type"], "Polygon")
        self.assertEqual(areas[0]["geometry"]["coordinates"][0][0][:2], [13.0, 52.0])

    def _run_mocked_adapter(self, conflicting=False, fact_total=2, omit_cross=False,
                            share_area=True, missing_area=False, wrong_area=False):
        fact_rows = [("F1", (499, 500), "A1"), ("F2", (52,), "A1" if share_area else "A2")][:fact_total]
        feature_occurrences = {"F1": 0}

        def local(tag):
            return tag.rsplit("}", 1)[-1]

        def parse_condition(element):
            name = local(element.tag)
            if name in ("And", "Or"):
                return name, [parse_condition(child) for child in element]
            values = [int(node.text) for node in element.iter()
                      if local(node.tag) == "Literal"]
            return name, values

        def matches(condition, codes):
            name = condition[0]
            if name == "And":
                return all(matches(child, codes) for child in condition[1])
            if name == "Or":
                return any(matches(child, codes) for child in condition[1])
            values = condition[1]
            if name == "PropertyIsBetween":
                return any(values[0] <= code <= values[1] for code in codes)
            if name == "PropertyIsLessThan":
                return any(code < values[0] for code in codes)
            if name == "PropertyIsGreaterThanOrEqualTo":
                return any(code >= values[0] for code in codes)
            return False

        def selected(filter_xml):
            root = ET.fromstring(filter_xml)
            condition = parse_condition(next(iter(root)))
            return [row for row in fact_rows if matches(condition, row[1])]

        def hits(params, *, timeout, max_bytes, request_fn=None):
            layer = params.get("typeNames")
            if layer.endswith("BR_BodenrichtwertFlaeche"):
                return 3 if "resourceId" not in params else len(params["resourceId"].split(","))
            filt = params.get("filter", "")
            if not filt:
                return fact_total
            if "PropertyIsNull" in filt:
                return 0
            return len(selected(filt))

        def request(params, *, timeout, max_bytes):
            if "resourceId" in params:
                return ("AREA:" + params["resourceId"]).encode()
            return ("FACT:" + params.get("filter", "")).encode()

        def features(raw, *, fact_layer, expected):
            if fact_layer:
                filter_xml = raw.decode().removeprefix("FACT:")
                rows = []
                for feature_id, codes, area_id in selected(filter_xml):
                    if omit_cross and feature_id == "F1" and 500 in codes:
                        continue
                    if conflicting and feature_id == "F1":
                        feature_occurrences[feature_id] += 1
                        if feature_occurrences[feature_id] > 1:
                            area_id = "A2"
                    rows.append({"type": "Feature", "id": feature_id, "geometry": None,
                                 "properties": {"gehoertZu": "urn:adv:oid:" + area_id}})
                return rows, False
            ids = raw.decode().removeprefix("AREA:").split(",")
            if missing_area:
                ids = ids[:-1]
            if wrong_area and ids:
                ids[0] = "WRONG"
            return ([{"type": "Feature", "id": area_id,
                      "geometry": {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [0, 0]]]},
                      "properties": {}} for area_id in ids], False)

        p1 = patch("mosidi_importservice.sources.boris_partition._profile",
                   return_value=_ServiceProfile(100000, (-1.0, -1.0, 1.0, 1.0)))
        p2 = patch("mosidi_importservice.sources.boris_partition._hits", side_effect=hits)
        p3 = patch("mosidi_importservice.sources.boris_partition._request", side_effect=request)
        p4 = patch("mosidi_importservice.sources.boris_partition._features", side_effect=features)
        return p1, p2, p3, p4

    def test_complete_partition_deduplicates_and_marks_non_atomic(self):
        patches = self._run_mocked_adapter()
        with patches[0], patches[1], patches[2], patches[3]:
            result = fetch_boris_partitioned(max_features_per_response=1,
                                             max_bbox_depth=3, max_requests=5000)
        self.assertEqual(result.number_matched_facts, 2)
        self.assertEqual(result.number_matched_areas, 3)
        self.assertEqual(result.number_referenced_areas, 1)
        self.assertEqual(len(result.join.features), 2)
        self.assertEqual({feature["id"] for feature in result.join.features}, {"F1", "F2"})
        self.assertFalse(result.atomic_snapshot)
        self.assertTrue(any("kein atomarer Snapshot" in warning for warning in result.warnings))

    def test_oversized_whole_range_retries_only_as_smaller_ranges(self):
        patches = self._run_mocked_adapter(fact_total=1)
        calls = []

        def bounded_request(params, *, timeout, max_bytes):
            if params.get("typeNames", "").endswith("BR_Bodenrichtwert") and params.get("request") == "GetFeature":
                calls.append(params["filter"])
                if ("<fes:And>" not in params["filter"]
                        and "<fes:LowerBoundary><fes:Literal>000</fes:Literal>" in params["filter"]
                        and "<fes:Literal>999</fes:Literal>" in params["filter"]):
                    raise BorisResponseTooLarge(max_bytes + 1)
            if "resourceId" in params:
                return ("AREA:" + params["resourceId"]).encode()
            return ("FACT:" + params.get("filter", "")).encode()

        size_patch = patch("mosidi_importservice.sources.boris_partition._request", side_effect=bounded_request)
        with patches[0], patches[1], size_patch, patches[3]:
            result = fetch_boris_partitioned(max_features_per_response=1,
                                             max_bbox_depth=3, max_requests=5000,
                                             max_response_bytes=1024,
                                             max_total_bytes=64 * 1024)
        self.assertEqual(len(result.join.features), 1)
        self.assertGreater(len(calls), 1)
        self.assertIn("<fes:Literal>999</fes:Literal>", calls[0])
        self.assertTrue(all("<fes:And>" in query for query in calls[1:]))

    def test_duplicate_fact_id_with_conflicting_content_fails_closed(self):
        patches = self._run_mocked_adapter(conflicting=True)
        with patches[0], patches[1], patches[2], patches[3]:
            with self.assertRaisesRegex(BorisFetchError, "conflicting content"):
                fetch_boris_partitioned(max_features_per_response=1,
                                        max_bbox_depth=3, max_requests=5000)

    def test_multivalued_child_union_missing_parent_id_fails_closed(self):
        patches = self._run_mocked_adapter(omit_cross=True)
        with patches[0], patches[1], patches[2], patches[3]:
            with self.assertRaisesRegex(BorisFetchError, "child union does not match parent hits"):
                fetch_boris_partitioned(max_features_per_response=1,
                                        max_bbox_depth=3, max_requests=5000)

    def test_oversized_area_batch_splits_by_resource_ids(self):
        patches = self._run_mocked_adapter(share_area=False)
        area_requests = []

        def bounded_request(params, *, timeout, max_bytes):
            if "resourceId" in params:
                area_requests.append(params["resourceId"])
                if "," in params["resourceId"]:
                    raise BorisResponseTooLarge(max_bytes + 1)
                return ("AREA:" + params["resourceId"]).encode()
            return ("FACT:" + params.get("filter", "")).encode()

        size_patch = patch("mosidi_importservice.sources.boris_partition._request",
                           side_effect=bounded_request)
        with patches[0], patches[1], size_patch, patches[3]:
            result = fetch_boris_partitioned(max_features_per_response=2,
                                             max_requests=5000,
                                             max_response_bytes=1024,
                                             max_total_bytes=64 * 1024)
        self.assertEqual(result.number_matched_areas, 3)
        self.assertEqual(result.number_referenced_areas, 2)
        self.assertGreater(len(area_requests), 1)
        self.assertTrue(all("bbox" not in value for value in area_requests))

    def test_missing_and_unexpected_area_ids_fail(self):
        for kwargs in ({"missing_area": True}, {"wrong_area": True}):
            patches = self._run_mocked_adapter(share_area=False, **kwargs)
            with self.subTest(kwargs=kwargs), patches[0], patches[1], patches[2], patches[3]:
                with self.assertRaises(BorisFetchError):
                    fetch_boris_partitioned(max_features_per_response=10)

    def test_single_area_retries_once_with_bounded_64_mib_limit(self):
        patches = self._run_mocked_adapter(fact_total=1)
        limits = []

        def bounded_request(params, *, timeout, max_bytes):
            if params.get("request") == "GetFeature" and params.get("typeNames", "").endswith("BodenrichtwertFlaeche"):
                limits.append(max_bytes)
                if max_bytes < 64 * 1024 * 1024:
                    raise BorisResponseTooLarge(max_bytes + 1)
                return ("AREA:" + params["resourceId"]).encode()
            return ("FACT:" + params.get("filter", "")).encode()

        size_patch = patch("mosidi_importservice.sources.boris_partition._request",
                           side_effect=bounded_request)
        with patches[0], patches[1], size_patch, patches[3]:
            result = fetch_boris_partitioned(max_features_per_response=10,
                                             max_total_bytes=128 * 1024 * 1024)
        self.assertEqual(result.number_referenced_areas, 1)
        self.assertEqual(limits, [16 * 1024 * 1024, 64 * 1024 * 1024])


if __name__ == "__main__":
    unittest.main()
