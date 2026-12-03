import json
import importlib.util
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mosidi_importservice.sources.wfs import WFSFetchError, fetch_wfs, fetch_wfs_with_report, _parse_gml, _parse_gml_response, _normalize_geojson_crs, _request

CAPS2 = b'''<wfs:WFS_Capabilities xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:ows="http://www.opengis.net/ows/1.1" version="2.0.0"><ows:OperationsMetadata><ows:Operation name="GetFeature"><ows:Parameter name="outputFormat"><ows:Value>application/json</ows:Value></ows:Parameter></ows:Operation></ows:OperationsMetadata><wfs:FeatureTypeList><wfs:FeatureType><wfs:Name>ns:roads</wfs:Name></wfs:FeatureType></wfs:FeatureTypeList></wfs:WFS_Capabilities>'''
SCHEMA = b'''<xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema"><xsd:element name="stable_id" type="xsd:string"/></xsd:schema>'''
HITS2 = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" numberMatched="3" numberReturned="0"/>'''
HITS2_GML2 = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" numberMatched="2" numberReturned="0"/>'''
CAPS11 = b'''<wfs:WFS_Capabilities xmlns:wfs="http://www.opengis.net/wfs" xmlns:ows="http://www.opengis.net/ows/1.1" version="1.1.0"><ows:OperationsMetadata><ows:Operation name="GetFeature"><ows:Parameter name="outputFormat"><ows:Value>application/json</ows:Value></ows:Parameter></ows:Operation></ows:OperationsMetadata><wfs:FeatureTypeList><wfs:FeatureType><wfs:Name>ns:roads</wfs:Name></wfs:FeatureType></wfs:FeatureTypeList></wfs:WFS_Capabilities>'''
def hits11(count): return f'<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs" numberOfFeatures="{count}"/>'.encode()
def collection(ids, number_of_features=None, stable_vals=None):
    vals=stable_vals if stable_vals is not None else ids
    obj={"type":"FeatureCollection", "numberMatched":"unknown", "numberReturned":len(ids),
         "features":[{"type":"Feature", "id":i, "geometry":None, "properties":{"stable_id":v}} for i,v in zip(ids,vals)]}
    if number_of_features is not None: obj["numberOfFeatures"]=number_of_features
    return json.dumps(obj).encode()

def counted_collection(ids, *, matched=None, returned=None):
    obj = json.loads(collection(ids))
    if matched is not None: obj["numberMatched"] = matched
    if returned is not None: obj["numberReturned"] = returned
    return json.dumps(obj).encode()

def hits2(count, returned=0):
    return f'<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" numberMatched="{count}" numberReturned="{returned}"/>'.encode()
class Response:
    def __init__(self, data): self.data=data
    def __enter__(self): return self
    def __exit__(self,*args): pass
    def read(self,n=-1): return self.data[:n]
class WFSTests(unittest.TestCase):
    def test_existing_service_query_is_replaced_without_losing_other_parameters(self):
        seen = []
        def urlopen(request, timeout):
            seen.append(parse_qs(urlparse(request.full_url).query))
            return Response(b"ok")
        with patch("urllib.request.urlopen", side_effect=urlopen):
            self.assertEqual(_request("https://example.test/wfs?SERVICE=WFS&REQUEST=GetCapabilities&map=sample&resultType=hits&startIndex=999&typeName=wrong",
                                      {"service": "WFS", "request": "DescribeFeatureType"}, 2, 1024), b"ok")
        self.assertEqual(seen, [{"service": ["WFS"], "request": ["DescribeFeatureType"], "map": ["sample"]}])

    def test_service_explicitly_disabling_paging_is_not_paged(self):
        caps = CAPS2.replace(b"</ows:OperationsMetadata>",
            b'<ows:Constraint name="ImplementsResultPaging"><ows:DefaultValue>FALSE</ows:DefaultValue></ows:Constraint></ows:OperationsMetadata>')
        with patch("urllib.request.urlopen", side_effect=[Response(caps), Response(SCHEMA), Response(HITS2)]):
            with self.assertRaisesRegex(WFSFetchError, "disable result paging"):
                fetch_wfs(self.base())

    def test_undeclared_projected_coordinates_are_not_mislabeled_as_wgs84(self):
        payload = {"type": "FeatureCollection", "features": [
            {"type": "Feature", "id": "a", "properties": {},
             "geometry": {"type": "Point", "coordinates": [400000, 5800000]}}
        ]}
        with self.assertRaisesRegex(WFSFetchError, "EPSG:4326"):
            _normalize_geojson_crs(payload)

    def base(self): return {"url":"https://example.test/wfs", "type_name":"ns:roads", "page_size":2, "sort_by":"stable_id"}
    def run2(self, pages, config=None, capture=None):
        responses=[CAPS2,SCHEMA,HITS2,*pages,HITS2]
        def mocked(req, timeout):
            if capture is not None: capture.append(parse_qs(urlparse(req.full_url).query))
            return Response(responses.pop(0))
        with patch("urllib.request.urlopen", side_effect=mocked): return fetch_wfs(config or self.base())
    def test_fetches_all_sorted_pages(self):
        seen=[]; out=self.run2([collection(["a","b"]),collection(["c"])],capture=seen)
        self.assertEqual([f["id"] for f in out],["a","b","c"])
        self.assertEqual([q["startIndex"][0] for q in seen[3:-1]],["0","2"])
        self.assertTrue(all(q["sortBy"]==["stable_id A"] for q in seen[3:-1]))
        self.assertEqual(seen[-1]["resultType"], ["hits"])

    def test_changed_final_hit_count_fails_closed(self):
        changed=HITS2.replace(b'numberMatched="3"', b'numberMatched="4"')
        responses=[CAPS2,SCHEMA,HITS2,collection(["a","b"]),collection(["c"]),changed]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError, "changed during retrieval"):
                fetch_wfs(self.base())

    def test_hits_zero_returned_is_valid_but_feature_counts_are_strict(self):
        responses=[CAPS2,SCHEMA,hits2(1),counted_collection(["a"],matched=1,returned=1),hits2(1)]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            self.assertEqual(len(fetch_wfs(self.base())),1)
        for feature_page in (counted_collection(["a"],matched=1,returned=0),
                             counted_collection(["a"],matched=2,returned=1)):
            responses=[CAPS2,SCHEMA,hits2(1),feature_page]
            with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
                with self.assertRaises(WFSFetchError):
                    fetch_wfs(self.base())
        responses=[CAPS2,SCHEMA,hits2(1,returned=1)]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError,"hits response reports returned"):
                fetch_wfs(self.base())

    def test_feature_page_unknown_matched_and_missing_returned_remain_compatible(self):
        page=json.loads(counted_collection(["a"],matched="unknown",returned=1))
        page.pop("numberReturned")
        responses=[CAPS2,SCHEMA,hits2(1),json.dumps(page).encode(),hits2(1)]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            self.assertEqual(len(fetch_wfs(self.base())),1)

    def test_feature_page_rejects_non_integer_count_values(self):
        for raw in (1.5, True):
            page=json.loads(counted_collection(["a"],matched=1,returned=1))
            page["numberReturned"] = raw
            responses=[CAPS2,SCHEMA,hits2(1),json.dumps(page).encode()]
            with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
                with self.assertRaises(WFSFetchError):
                    fetch_wfs(self.base())
        responses=[CAPS2,SCHEMA,hits2(1,returned=1)]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError,"hits response reports returned"):
                fetch_wfs(self.base())

    def test_numberreturned_exception_is_rejected_for_other_source_or_format(self):
        conf={**self.base(),"allow_brandenburg_app_gem_number_returned_zero":True}
        with patch("urllib.request.urlopen",side_effect=[Response(CAPS2)]):
            with self.assertRaisesRegex(WFSFetchError,"limited to the Brandenburg app:gem GML source"):
                fetch_wfs(conf)

    def test_brandenburg_exception_rejects_query_or_fragment(self):
        caps=CAPS2.replace(b"application/json",b"text/xml; subtype=gml/3.2").replace(b"ns:roads",b"app:gem")
        conf={"url":"https://isk.geobasis-bb.de/ows/vg_wfs","type_name":"app:gem",
              "allow_brandenburg_app_gem_number_returned_zero":True}
        for suffix in ("?map=other-source", "#alternate"):
            responses=[caps]
            with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
                with self.assertRaisesRegex(WFSFetchError,"limited to the Brandenburg app:gem GML source"):
                    fetch_wfs_with_report({**conf,"url":conf["url"]+suffix})

    def test_explicit_srs_name_is_sent_to_hits_and_every_page(self):
        seen=[]
        out=self.run2([collection(["a","b"]),collection(["c"])],
                      {**self.base(),"srs_name":"urn:ogc:def:crs:EPSG::4326"},seen)
        self.assertEqual(len(out),3)
        self.assertTrue(all(q.get("srsName")==["EPSG:4326"] for q in seen[2:]))
    def test_srs_name_accepts_canonical_epsg_identifier(self):
        seen=[]
        self.run2([collection(["a","b"]),collection(["c"])],
                  {**self.base(),"srs_name":"EPSG:4326"},seen)
        self.assertTrue(all(q.get("srsName")==["EPSG:4326"] for q in seen[2:]))
    def test_invalid_srs_name_fails_before_network_request(self):
        with patch("urllib.request.urlopen") as open_url:
            with self.assertRaisesRegex(WFSFetchError,"srs_name"):
                fetch_wfs({**self.base(),"srs_name":"EPSG:0"})
        open_url.assert_not_called()
    def test_explicit_srs_does_not_bypass_response_crs_validation(self):
        bad=collection(["a","b"])
        payload=json.loads(bad)
        payload["features"][0]["geometry"]={"type":"Point","coordinates":[400000,5800000]}
        with patch("urllib.request.urlopen",side_effect=[Response(CAPS2),Response(SCHEMA),Response(HITS2),Response(json.dumps(payload).encode())]):
            with self.assertRaisesRegex(WFSFetchError,"EPSG:4326"):
                fetch_wfs({**self.base(),"srs_name":"EPSG:4326"})
    def test_duplicate_ids_fail(self):
        with self.assertRaises(WFSFetchError): self.run2([collection(["a","b"]),collection(["b"])])
    def test_short_page_fails(self):
        with self.assertRaises(WFSFetchError): self.run2([collection(["a"])])
    def test_total_feature_page_bytes_are_bounded(self):
        page = json.loads(collection(["a", "b"]))
        page["features"][0]["properties"]["large"] = "x" * 2000
        with self.assertRaisesRegex(WFSFetchError, "total byte limit"):
            self.run2([json.dumps(page).encode(), collection(["c"])],
                      {**self.base(), "max_total_bytes": 1024})
    def test_multi_page_sort_values_must_increase_uniquely(self):
        with self.assertRaisesRegex(WFSFetchError,"duplicated or not strictly ascending"):
            self.run2([collection(["a","b"],stable_vals=[1,2]),collection(["c"],stable_vals=[2])])
        with self.assertRaisesRegex(WFSFetchError,"duplicated or not strictly ascending"):
            self.run2([collection(["a","b"],stable_vals=[1,2]),collection(["c"],stable_vals=[0])])
    def test_multipage_without_sort_key_fails_before_page_request(self):
        conf=self.base(); conf.pop("sort_by"); seen=[]
        with self.assertRaisesRegex(WFSFetchError,"stable sort_by"):
            self.run2([collection(["a","b"]),collection(["c"])],conf,capture=seen)
        self.assertEqual(len(seen),3) # capabilities, schema, hits only
    def test_wfs11_page_count_is_not_global_hit_count(self):
        responses=[CAPS11,SCHEMA,hits11(3),collection(["a","b"],2),collection(["c"],1),hits11(3)]
        conf={**self.base(),"supports_start_index":True,"pagination_evidence":"profile evidence","sort_evidence":"profile evidence"}
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            self.assertEqual(len(fetch_wfs(conf)),3)
    def test_wfs11_requires_explicit_offset_evidence(self):
        responses=[CAPS11,SCHEMA,hits11(3)]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError,"startIndex source evidence"):
                fetch_wfs(self.base())
    def test_geojson_service_rejects_xml_response(self):
        with patch("urllib.request.urlopen",side_effect=[Response(CAPS2),Response(SCHEMA),Response(HITS2),Response(b'<FeatureCollection/>')]):
            with self.assertRaisesRegex(WFSFetchError,"advertised GeoJSON"):
                fetch_wfs(self.base())
    def test_config_contract_contains_service_inputs(self):
        conf=self.base()
        self.assertEqual(set(("url","type_name","sort_by")) & conf.keys(),{"url","type_name","sort_by"})
        with patch("urllib.request.urlopen",side_effect=[Response(CAPS2),Response(SCHEMA),Response(HITS2),Response(collection(["a","b"])),Response(collection(["c"])),Response(HITS2)]):
            self.assertEqual(len(fetch_wfs(conf)),3)
    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_gml_string_fields_preserve_geographic_keys_and_restore_gdal_option(self):
        from osgeo import gdal

        caps = CAPS2.replace(b"application/json", b"text/xml; subtype=gml/3.2")
        hits = HITS2.replace(b'numberMatched="3"', b'numberMatched="1"')
        page = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:ex="urn:ex" numberMatched="unknown" numberReturned="1"><wfs:member><ex:roads gml:id="road.1"><ex:ags>01001000</ex:ags><ex:value>1.25</ex:value><ex:geom><gml:Point srsName="urn:ogc:def:crs:EPSG::4326"><gml:pos>52.1 13.2</gml:pos></gml:Point></ex:geom></ex:roads></wfs:member></wfs:FeatureCollection>'''
        previous = gdal.GetThreadLocalConfigOption("GML_FIELDTYPES")
        try:
            gdal.SetThreadLocalConfigOption("GML_FIELDTYPES", "AUTODETECT")
            responses = [caps, SCHEMA, hits, page, hits]
            with patch("urllib.request.urlopen", side_effect=[Response(x) for x in responses]):
                features = fetch_wfs({**self.base(), "sort_by": None, "gml_fields_as_strings": True})
            self.assertEqual(features[0]["properties"]["ags"], "01001000")
            self.assertEqual(features[0]["properties"]["value"], "1.25")
            self.assertEqual(gdal.GetThreadLocalConfigOption("GML_FIELDTYPES"), "AUTODETECT")
            missing_crs = page.replace(b' srsName="urn:ogc:def:crs:EPSG::4326"', b'')
            with self.assertRaises(WFSFetchError):
                _parse_gml(missing_crs, None, fields_as_strings=True)
            self.assertEqual(gdal.GetThreadLocalConfigOption("GML_FIELDTYPES"), "AUTODETECT")
        finally:
            gdal.SetThreadLocalConfigOption("GML_FIELDTYPES", previous)

    def test_gml_string_fields_requires_boolean_configuration(self):
        with self.assertRaisesRegex(WFSFetchError, "gml_fields_as_strings"):
            fetch_wfs({**self.base(), "gml_fields_as_strings": "true"})

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_gml_supports_dataset_without_python_iteration(self):
        from osgeo import gdal

        raw = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:ex="urn:ex"><wfs:member><ex:roads gml:id="road.1"><ex:ags>01001000</ex:ags><ex:geom><gml:Point srsName="urn:ogc:def:crs:EPSG::4326"><gml:pos>52.1 13.2</gml:pos></gml:Point></ex:geom></ex:roads></wfs:member></wfs:FeatureCollection>'''
        open_ex = gdal.OpenEx

        class DatasetWithoutIterator:
            def __init__(self, dataset):
                self.dataset = dataset

            def GetLayerCount(self):
                return self.dataset.GetLayerCount()

            def GetLayer(self, index):
                return self.dataset.GetLayer(index)

        with patch("osgeo.gdal.OpenEx", side_effect=lambda *a, **kw: DatasetWithoutIterator(open_ex(*a, **kw))):
            features = _parse_gml(raw, None, fields_as_strings=True)
        self.assertEqual(features[0]["properties"]["ags"], "01001000")

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_gml_311_and_32_parse_with_axis_order_and_stable_ids(self):
        gml311=b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs" xmlns:gml="http://www.opengis.net/gml" xmlns:ex="urn:ex" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="urn:ex https://example.invalid/roads.xsd" numberOfFeatures="1"><gml:featureMember><ex:roads gml:id="road.7"><ex:stable_id>7</ex:stable_id><ex:geom><gml:Point srsName="urn:ogc:def:crs:EPSG::4326"><gml:pos>52.1 13.2</gml:pos></gml:Point></ex:geom></ex:roads></gml:featureMember></wfs:FeatureCollection>'''
        gml32=b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:ex="urn:ex" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="urn:ex https://example.invalid/roads.xsd" numberMatched="1"><wfs:member><ex:roads gml:id="road.8"><ex:stable_id>8</ex:stable_id><ex:geom><gml:Point srsName="urn:ogc:def:crs:EPSG::4326"><gml:pos>52.2 13.4</gml:pos></gml:Point></ex:geom></ex:roads></wfs:member></wfs:FeatureCollection>'''
        for raw, expected in ((gml311,"road.7"),(gml32,"road.8")):
            result=_parse_gml(raw,"stable_id")
            self.assertEqual(result[0]["id"],expected)
            xy=result[0]["geometry"]["coordinates"]
            self.assertAlmostEqual(xy[0],13.2 if expected.endswith("7") else 13.4)
            self.assertAlmostEqual(xy[1],52.1 if expected.endswith("7") else 52.2)
    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_gml_requires_stable_gml_id(self):
        no_id=b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs" xmlns:gml="http://www.opengis.net/gml" xmlns:ex="urn:ex"><gml:featureMember><ex:roads><ex:stable_id>7</ex:stable_id></ex:roads></gml:featureMember></wfs:FeatureCollection>'''
        with self.assertRaisesRegex(WFSFetchError,"gml:id"):
            _parse_gml(no_id,"stable_id")
    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_gml_missing_crs_fails_and_25833_transforms(self):
        missing=b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs" xmlns:gml="http://www.opengis.net/gml" xmlns:ex="urn:ex"><gml:featureMember><ex:roads gml:id="road.1"><ex:stable_id>1</ex:stable_id><ex:geom><gml:Point><gml:pos>500000 5800000</gml:pos></gml:Point></ex:geom></ex:roads></gml:featureMember></wfs:FeatureCollection>'''
        with self.assertRaisesRegex(WFSFetchError,"no determinable source CRS"):
            _parse_gml(missing,"stable_id")
        projected=missing.replace(b"<gml:Point>",b'<gml:Point srsName="urn:ogc:def:crs:EPSG::25833">')
        feature=_parse_gml(projected,"stable_id")[0]
        lon,lat=feature["geometry"]["coordinates"]
        self.assertAlmostEqual(lon,15,places=4)
        self.assertGreater(lat,52); self.assertLess(lat,53)
    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_gml_rejects_unresolved_xlink_data(self):
        linked=b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs" xmlns:gml="http://www.opengis.net/gml" xmlns:xlink="http://www.w3.org/1999/xlink"><gml:featureMember><x:feature xmlns:x="urn:x" gml:id="x.1"><x:geom xlink:href="https://example.invalid/geom/1"/></x:feature></gml:featureMember></wfs:FeatureCollection>'''
        with self.assertRaisesRegex(WFSFetchError,"href references are unsupported"):
            _parse_gml(linked,None)
    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_geojson_25833_transforms_and_conflicting_crs_fails(self):
        p={"type":"FeatureCollection","crs":{"type":"name","properties":{"name":"EPSG:25833"}},"features":[{"type":"Feature","id":"1","geometry":{"type":"Point","coordinates":[500000,5800000]},"properties":{}}]}
        feature=_normalize_geojson_crs(p)[0]
        lon,lat=feature["geometry"]["coordinates"]
        self.assertAlmostEqual(lon,15,places=4)
        self.assertGreater(lat,52); self.assertLess(lat,53)
        p["features"][0]["crs"]={"type":"name","properties":{"name":"EPSG:4326"}}
        with self.assertRaisesRegex(WFSFetchError,"Conflicting GeoJSON"):
            _normalize_geojson_crs(p)
    def test_projected_request_rejects_unlabelled_geojson(self):
        payload = {"type": "FeatureCollection", "features": [
            {"type": "Feature", "id": "1", "geometry": {"type": "Point", "coordinates": [13, 52]},
             "properties": {}}]}
        with self.assertRaisesRegex(WFSFetchError, "unlabelled"):
            _normalize_geojson_crs(payload, requested_epsg=25833)
        self.assertEqual(_normalize_geojson_crs(payload, requested_epsg=4326)[0]["geometry"]["coordinates"], [13, 52])

    def test_bad_geometry_is_kept_as_keyed_omission_only_when_explicit(self):
        payload = {"type": "FeatureCollection", "features": [
            {"type": "Feature", "id": "good", "geometry": {"type": "Point", "coordinates": [13, 52]},
             "properties": {"ags": "12051000"}},
            {"type": "Feature", "id": "bad", "geometry": {"type": "Polygon", "coordinates": []},
             "properties": {"ags": "12052000"}},
        ]}
        with self.assertRaises(WFSFetchError):
            _normalize_geojson_crs(payload, requested_epsg=4326)
        features = _normalize_geojson_crs(payload, requested_epsg=4326, omit_invalid_geometry=True)
        self.assertEqual([feature["id"] for feature in features], ["good", "bad"])
        self.assertEqual(features[0]["geometry"]["coordinates"], [13, 52])
        self.assertIsNone(features[1]["geometry"])
        self.assertEqual(features[1]["properties"]["ags"], "12052000")

    def test_fetch_geometry_omission_keeps_complete_enumeration(self):
        caps = CAPS2.replace(b"ns:roads", b"app:gem")
        page = {"type": "FeatureCollection", "numberMatched": 2, "numberReturned": 2,
                "features": [
                    {"type": "Feature", "id": "one", "geometry": {"type": "Point", "coordinates": [13, 52]},
                     "properties": {"ags": "12051000"}},
                    {"type": "Feature", "id": "two", "geometry": {"type": "Polygon", "coordinates": []},
                     "properties": {"ags": "12052000"}}]}
        config = {"url": "https://example.test/wfs", "type_name": "app:gem",
                  "srs_name": "EPSG:4326", "page_size": 2}
        responses = [caps, SCHEMA, hits2(2), json.dumps(page).encode(), hits2(2)]
        with patch("urllib.request.urlopen", side_effect=[Response(x) for x in responses]):
            result = fetch_wfs_with_report(config, omit_invalid_geometry=True)
        self.assertEqual([feature["id"] for feature in result.features], ["one", "two"])
        self.assertIsNone(result.features[1]["geometry"])
        with patch("urllib.request.urlopen") as open_url:
            with self.assertRaisesRegex(WFSFetchError, "requires app:gem"):
                fetch_wfs_with_report({**config, "type_name": "ns:roads"}, omit_invalid_geometry=True)
            open_url.assert_not_called()

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_gml_invalid_coordinates_preserve_the_feature_identity(self):
        raw = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs" xmlns:gml="http://www.opengis.net/gml" xmlns:ex="urn:ex"><gml:featureMember><ex:gem gml:id="gem.1"><ex:ags>12051000</ex:ags><ex:geom><gml:Point srsName="urn:ogc:def:crs:EPSG::4326"><gml:pos>200 200</gml:pos></gml:Point></ex:geom></ex:gem></gml:featureMember></wfs:FeatureCollection>'''
        with self.assertRaises(WFSFetchError):
            _parse_gml_response(raw, None)
        features, _ = _parse_gml_response(raw, None, omit_invalid_geometry=True)
        self.assertEqual(len(features), 1)
        self.assertEqual(features[0]["id"], "gem.1")
        self.assertIsNone(features[0]["geometry"])

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_projected_geometry_transform_errors_are_not_omitted(self):
        payload = {"type": "FeatureCollection", "crs": {"type": "name", "properties": {"name": "EPSG:25833"}},
                   "features": [{"type": "Feature", "id": "bad", "geometry": {"type": "Point", "coordinates": []},
                                 "properties": {"ags": "12052000"}}]}
        with self.assertRaises(WFSFetchError):
            _normalize_geojson_crs(payload, requested_epsg=4326, omit_invalid_geometry=True)

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_gml_pages_keep_hit_count_and_duplicate_id_guards(self):
        caps=CAPS2.replace(b"application/json",b"text/xml; subtype=gml/3.2")
        def feature(gid, sid):
            return f'<wfs:member><ex:roads gml:id="{gid}"><ex:stable_id>{sid}</ex:stable_id><ex:geom><gml:Point srsName="urn:ogc:def:crs:EPSG::4326"><gml:pos>52.1 13.2</gml:pos></gml:Point></ex:geom></ex:roads></wfs:member>'.encode()
        def page(member):
            return b'<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:ex="urn:ex" numberMatched="2" numberReturned="1">'+member+b'</wfs:FeatureCollection>'
        responses=[caps,SCHEMA,HITS2_GML2,page(feature("road.1",1)),page(feature("road.2",2)),HITS2_GML2]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            got=fetch_wfs({**self.base(),"page_size":1})
        self.assertEqual([f["id"] for f in got],["road.1","road.2"])
        responses=[caps,SCHEMA,HITS2_GML2,page(feature("road.1",1)),page(feature("road.1",1))]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError,"Duplicate feature id"):
                fetch_wfs({**self.base(),"page_size":1})

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR bindings unavailable")
    def test_brandenburg_gml_exception_is_explicit_and_reported_without_bypassing_other_gates(self):
        caps=CAPS2.replace(b"application/json",b"text/xml; subtype=gml/3.2").replace(b"ns:roads",b"app:gem")
        def feature(gid, sid):
            return f'<wfs:member><ex:gem gml:id="{gid}"><ex:ags>{sid:08d}</ex:ags><ex:geom><gml:Point srsName="urn:ogc:def:crs:EPSG::4326"><gml:pos>52.1 13.2</gml:pos></gml:Point></ex:geom></ex:gem></wfs:member>'.encode()
        def page(member, *, matched=2, returned=0):
            return (f'<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:ex="urn:ex" numberMatched="{matched}" numberReturned="{returned}">'.encode()+member+b'</wfs:FeatureCollection>')
        conf={"url":"https://isk.geobasis-bb.de/ows/vg_wfs","type_name":"app:gem",
              "page_size":1,"sort_by":"ags","allow_brandenburg_app_gem_number_returned_zero":True}
        schema=SCHEMA.replace(b"stable_id",b"ags")
        responses=[caps,schema,hits2(2),page(feature("gem.1",1)),page(feature("gem.2",2)),hits2(2)]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            result=fetch_wfs_with_report(conf)
        self.assertEqual(len(result.features),2)
        self.assertEqual(len(result.metadata_exceptions),1)
        self.assertEqual(result.metadata_exceptions[0]["reported"],0)
        self.assertEqual(result.metadata_exceptions[0]["parsed"],1)
        self.assertEqual(result.metadata_exceptions[0]["occurrences"],2)

        responses=[caps,schema,hits2(2),page(feature("gem.1",1)),page(feature("gem.2",2)),hits2(2)]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError,"requires fetch_wfs_with_report"):
                fetch_wfs(conf)

        responses=[caps,schema,hits2(2),page(feature("gem.1",1)),page(feature("gem.2",2)),hits2(2)]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError,"requires fetch_wfs_with_report"):
                fetch_wfs(conf)

        strict={key:value for key,value in conf.items() if key != "allow_brandenburg_app_gem_number_returned_zero"}
        responses=[caps,schema,hits2(2),page(feature("gem.1",1))]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError,"numberReturned disagrees"):
                fetch_wfs_with_report(strict)

        bad_page=page(feature("gem.1",1),matched=3)
        responses=[caps,schema,hits2(2),bad_page]
        with patch("urllib.request.urlopen",side_effect=[Response(x) for x in responses]):
            with self.assertRaisesRegex(WFSFetchError,"total changed between hit count"):
                fetch_wfs_with_report(conf)
if __name__=="__main__": unittest.main()
