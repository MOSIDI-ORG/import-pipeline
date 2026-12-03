"""Fail-closed WFS 2.0 / 1.1 GeoJSON feature retrieval."""
from __future__ import annotations
import json
import io
import math
import re
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Any, Mapping

class WFSFetchError(RuntimeError):
    """The WFS response could not be proven to be a complete feature set."""


@dataclass(frozen=True)
class WFSFetchResult:
    features: list[dict]
    metadata_exceptions: tuple[dict[str, Any], ...] = ()


_BRANDENBURG_APP_GEM_ENDPOINT = ("https", "isk.geobasis-bb.de", "/ows/vg_wfs")

def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]

def _request(url: str, params: dict[str, str], timeout: float, max_bytes: int) -> bytes:
    # Supplied service URLs commonly contain an existing GetCapabilities query.
    # Replace operation parameters case-insensitively instead of appending a
    # conflicting second request; preserve unrelated endpoint parameters.
    parts = urllib.parse.urlsplit(url)
    # Remove stale request-control parameters even if the next operation does
    # not set them (e.g. a base URL ending in resultType=hits). Vendor endpoint
    # parameters and explicit server-side filters remain part of the source.
    replaced = {"service", "request", "version", "typename", "typenames", "resulttype",
                "outputformat", "count", "maxfeatures", "startindex", "sortby", "srsname"}
    replaced.update(key.lower() for key in params)
    query = [(key, value) for key, value in urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
             if key.lower() not in replaced]
    query.extend(params.items())
    target = urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, urllib.parse.urlencode(query), ""))
    req = urllib.request.Request(target, headers={"Accept": "application/geo+json, application/json, application/xml"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            data = response.read(max_bytes + 1)
    except urllib.error.HTTPError as exc:
        raise WFSFetchError(f"WFS request failed with HTTP status {exc.code}") from exc
    except (OSError, urllib.error.URLError) as exc:
        raise WFSFetchError(f"WFS request failed ({type(exc).__name__})") from exc
    if len(data) > max_bytes:
        raise WFSFetchError("WFS response exceeds configured max_response_bytes")
    return data

def _xml(data: bytes) -> ET.Element:
    if re.search(br"<!\s*(DOCTYPE|ENTITY)", data, re.I):
        raise WFSFetchError("DTD/entity declarations are not accepted")
    try:
        root = ET.fromstring(data)
    except ET.ParseError as exc:
        raise WFSFetchError("Malformed WFS XML") from exc
    if _local(root.tag) in ("ExceptionReport", "ServiceExceptionReport") or any(_local(e.tag) in ("Exception", "ServiceException") for e in root.iter()):
        raise WFSFetchError("WFS returned an exception")
    return root

def _positive_count(raw: Any) -> int:
    if isinstance(raw, bool) or raw is None or str(raw).lower() == "unknown":
        raise WFSFetchError("WFS did not provide a verifiable total feature count")
    if isinstance(raw, int):
        value = raw
    elif isinstance(raw, str) and re.fullmatch(r"\s*\d+\s*", raw):
        value = int(raw)
    else:
        raise WFSFetchError("Invalid WFS feature count")
    if value < 0:
        raise WFSFetchError("Invalid negative WFS feature count")
    return value


def _hits_total(root: ET.Element, count_attr: str) -> int:
    if count_attr == "numberMatched" and "numberReturned" in root.attrib:
        if _positive_count(root.attrib["numberReturned"]) != 0:
            raise WFSFetchError("WFS hits response reports returned features")
    return _positive_count(root.attrib.get(count_attr))


def _paging_explicitly_disabled(capabilities: ET.Element) -> bool:
    """Respect an explicit WFS operations constraint denying result paging."""
    for element in capabilities.iter():
        if _local(element.tag) == "Constraint" and element.attrib.get("name", "").lower() == "implementsresultpaging":
            for value in element.iter():
                if _local(value.tag) in ("DefaultValue", "Value") and (value.text or "").strip().lower() in ("false", "0"):
                    return True
    return False

def _validate_lonlat_geometry(geometry: dict) -> None:
    """Reject coordinates that cannot be the promised two-dimensional WGS84."""
    allowed = {"Point", "MultiPoint", "LineString", "MultiLineString", "Polygon", "MultiPolygon"}
    if geometry.get("type") not in allowed:
        raise WFSFetchError("Unsupported geometry type")

    def walk(value: Any) -> int:
        if not isinstance(value, (list, tuple)) or not value:
            raise WFSFetchError("Invalid or empty geometry coordinates")
        if isinstance(value[0], (int, float)) and not isinstance(value[0], bool):
            if (len(value) != 2 or isinstance(value[1], bool) or
                    not isinstance(value[1], (int, float)) or
                    not math.isfinite(value[0]) or not math.isfinite(value[1]) or
                    not -180 <= value[0] <= 180 or not -90 <= value[1] <= 90):
                raise WFSFetchError("Geometry coordinates are not valid 2D EPSG:4326 longitude/latitude")
            return 1
        return sum(walk(child) for child in value)

    if not walk(geometry.get("coordinates")):
        raise WFSFetchError("Geometry has no coordinates")

def _transform_geometry_dict(geometry: dict, source_epsg: int) -> dict:
    """Transform XY geometry to RFC 7946 WGS84 longitude/latitude order."""
    if source_epsg == 4326:
        _validate_lonlat_geometry(geometry)
        return geometry
    try:
        from osgeo import ogr, osr
        osr.UseExceptions()
        geom = ogr.CreateGeometryFromJson(json.dumps(geometry))
        if geom is None:
            raise WFSFetchError("Invalid GeoJSON geometry")
        source = osr.SpatialReference(); source.ImportFromEPSG(source_epsg)
        target = osr.SpatialReference(); target.ImportFromEPSG(4326)
        source.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)
        target.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)
        geom.AssignSpatialReference(source)
        transform = osr.CoordinateTransformation(source, target)
        if geom.Transform(transform) != 0:
            raise WFSFetchError("Coordinate transformation to EPSG:4326 failed")
        result = json.loads(geom.ExportToJson())
        _validate_lonlat_geometry(result)
        return result
    except WFSFetchError:
        raise
    except ImportError as exc:
        raise WFSFetchError("CRS transformation requires GDAL/OGR Python bindings") from exc
    except Exception as exc:
        raise WFSFetchError(f"CRS transformation to EPSG:4326 failed: {exc}") from exc

def _geojson_crs_epsg(value: Any) -> int:
    """Accept only an unambiguous named EPSG CRS in legacy GeoJSON crs members."""
    if not isinstance(value, dict) or value.get("type") != "name":
        raise WFSFetchError("GeoJSON CRS must be an explicit named EPSG CRS")
    props = value.get("properties")
    name = props.get("name") if isinstance(props, dict) else None
    match = re.fullmatch(r"(?:EPSG:|urn:ogc:def:crs:EPSG(?::[^:]*)?:)(\d+)", str(name), re.I)
    if not match:
        match = re.fullmatch(r"https?://www\.opengis\.net/def/crs/EPSG/0/(\d+)", str(name), re.I)
    if not match:
        raise WFSFetchError("GeoJSON CRS is missing, conflicting, or not a supported EPSG identifier")
    return int(match.group(1))

def _validated_srs_name(value: Any) -> str | None:
    """Validate an optional explicit EPSG request CRS and canonicalize it."""
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise WFSFetchError("srs_name must be a supported EPSG CRS identifier")
    try:
        epsg = _geojson_crs_epsg({"type": "name", "properties": {"name": value.strip()}})
    except WFSFetchError as exc:
        raise WFSFetchError("srs_name must be a supported EPSG CRS identifier") from exc
    if not 1 <= epsg <= 999999:
        raise WFSFetchError("srs_name EPSG code is outside the supported range")
    return f"EPSG:{epsg}"

def _normalize_geojson_crs(payload: dict, requested_epsg: int | None = None, *,
                           omit_invalid_geometry: bool = False) -> list[dict]:
    # RFC 7946 GeoJSON without a crs member is WGS84 longitude/latitude.
    # When a projected CRS was explicitly requested, however, an unlabelled
    # response cannot prove whether the service honoured or ignored it.
    if requested_epsg not in (None, 4326) and "crs" not in payload:
        if any(isinstance(feature, dict) and feature.get("geometry") is not None and "crs" not in feature
               for feature in payload["features"]):
            raise WFSFetchError("Projected CRS was requested but the GeoJSON response is unlabelled")
    collection_epsg = _geojson_crs_epsg(payload["crs"]) if "crs" in payload else 4326
    normalized = []
    for original in payload["features"]:
        if not isinstance(original, dict):
            raise WFSFetchError("Invalid GeoJSON feature")
        feature = dict(original)
        feature_epsg = _geojson_crs_epsg(feature["crs"]) if "crs" in feature else collection_epsg
        if "crs" in feature and "crs" in payload and feature_epsg != collection_epsg:
            raise WFSFetchError("Conflicting GeoJSON collection and feature CRS")
        feature.pop("crs", None)
        geometry = feature.get("geometry")
        if geometry is not None:
            if not isinstance(geometry, dict):
                if not omit_invalid_geometry:
                    raise WFSFetchError("Invalid GeoJSON geometry")
                feature["geometry"] = None
            elif omit_invalid_geometry and feature_epsg == 4326:
                try:
                    _validate_lonlat_geometry(geometry)
                except WFSFetchError:
                    # Preserve the feature and its identity for the omission
                    # report; do not turn it into a missing source object.
                    feature["geometry"] = None
                else:
                    feature["geometry"] = geometry
            else:
                feature["geometry"] = _transform_geometry_dict(geometry, feature_epsg)
        normalized.append(feature)
    return normalized

def _parse_gml_response(data: bytes, stable_key: str | None, *, fields_as_strings: bool = False,
                        omit_invalid_geometry: bool = False) -> tuple[list[dict], dict[str, str]]:
    """Parse one GML page with GDAL's established GML driver (never GMLAS)."""
    if re.search(br"<!\s*(DOCTYPE|ENTITY)", data, re.I):
        raise WFSFetchError("DTD/entity declarations are not accepted")
    try:
        safe_xml = ET.fromstring(data)
    except ET.ParseError as exc:
        raise WFSFetchError("Malformed GML XML") from exc
    metadata = dict(safe_xml.attrib)
    removed_schema_refs = False
    for element in safe_xml.iter():
        for attr, value in list(element.attrib.items()):
            attr_name = _local(attr).lower()
            if attr_name == "href":
                raise WFSFetchError("GML href references are unsupported; referenced data cannot be proven complete")
            # Prevent the GML driver from resolving remote schemas. Feature data
            # remains self-contained and is interpreted by the GML driver.
            if attr_name in ("schemalocation", "nonamespaceschemalocation"):
                del element.attrib[attr]
                removed_schema_refs = True
    if removed_schema_refs:
        # Keep service prefixes (notably the conventional gml prefix expected
        # by OGR's GML reader) while serializing the sanitized self-contained XML.
        for _, (prefix, namespace) in ET.iterparse(io.BytesIO(data), events=("start-ns",)):
            try:
                ET.register_namespace(prefix, namespace)
            except ValueError:
                pass
        data = ET.tostring(safe_xml, encoding="utf-8")
    try:
        from osgeo import gdal, ogr, osr
        osr.UseExceptions()
    except ImportError as exc:
        raise WFSFetchError("GML requires GDAL/OGR Python bindings in the runtime image") from exc
    path = f"/vsimem/wfs-{uuid.uuid4().hex}.gml"
    gdal.UseExceptions()
    previous_field_types = None
    try:
        if fields_as_strings:
            # Schema hints are removed above to prevent network lookups. Without
            # this option OGR may infer numeric types and lose leading zeroes.
            previous_field_types = gdal.GetThreadLocalConfigOption("GML_FIELDTYPES")
            gdal.SetThreadLocalConfigOption("GML_FIELDTYPES", "ALWAYS_STRING")
        gdal.FileFromMemBuffer(path, data)
        ds = gdal.OpenEx(path, gdal.OF_VECTOR, allowed_drivers=["GML"])
        if ds is None:
            raise WFSFetchError("GDAL/OGR could not parse GML response")
        result: list[dict] = []
        # GDAL's Python Dataset is not iterable in all supported image versions.
        for layer_index in range(ds.GetLayerCount()):
            layer = ds.GetLayer(layer_index)
            layer.ResetReading()
            defn = layer.GetLayerDefn()
            fields = {defn.GetFieldDefn(i).GetName() for i in range(defn.GetFieldCount())}
            if "gml_id" not in fields:
                raise WFSFetchError("GML features lack stable gml:id values")
            if stable_key and stable_key not in fields:
                raise WFSFetchError("Configured stable sort key is absent from GML fields")
            for feature in layer:
                raw_id = feature.GetField("gml_id")
                if raw_id is None or not str(raw_id):
                    raise WFSFetchError("GML feature lacks a stable gml:id")
                try:
                    item = json.loads(feature.ExportToJson())
                except (TypeError, json.JSONDecodeError) as exc:
                    raise WFSFetchError("GDAL/OGR could not encode parsed GML feature") from exc
                item["id"] = str(raw_id)
                ogr_geometry = feature.GetGeometryRef()
                if ogr_geometry is not None:
                    source = ogr_geometry.GetSpatialReference()
                    if source is None:
                        raise WFSFetchError("GML geometry has no determinable source CRS")
                    source = source.Clone()
                    target = osr.SpatialReference()
                    target.ImportFromEPSG(4326)
                    source.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)
                    target.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)
                    transformed = ogr_geometry.Clone()
                    transformed.AssignSpatialReference(source)
                    if transformed.Transform(osr.CoordinateTransformation(source, target)) != 0:
                        raise WFSFetchError("GML geometry transformation to EPSG:4326 failed")
                    item["geometry"] = json.loads(transformed.ExportToJson())
                    try:
                        _validate_lonlat_geometry(item["geometry"])
                    except WFSFetchError:
                        if not omit_invalid_geometry:
                            raise
                        item["geometry"] = None
                result.append(item)
        if not result:
            raise WFSFetchError("GML response contains no parseable feature layers")
        return result, metadata
    except WFSFetchError:
        raise
    except Exception as exc:
        raise WFSFetchError(f"GDAL/OGR GML parse failed: {exc}") from exc
    finally:
        gdal.Unlink(path)
        if fields_as_strings:
            gdal.SetThreadLocalConfigOption("GML_FIELDTYPES", previous_field_types)


def _parse_gml(data: bytes, stable_key: str | None, *, fields_as_strings: bool = False) -> list[dict]:
    """Compatibility wrapper returning only parsed features."""
    return _parse_gml_response(data, stable_key, fields_as_strings=fields_as_strings)[0]

def _is_brandenburg_app_gem(url: str, typename: str) -> bool:
    try:
        parts = urllib.parse.urlsplit(url)
        return (parts.scheme.lower(), (parts.hostname or "").lower(), parts.path.rstrip("/")) == \
            _BRANDENBURG_APP_GEM_ENDPOINT and parts.port in (None, 443) and not parts.username and not parts.password and \
            not parts.query and not parts.fragment and typename == "app:gem"
    except ValueError:
        return False


def fetch_wfs_with_report(config: Mapping[str, Any], *,
                          omit_invalid_geometry: bool = False) -> WFSFetchResult:
    """Return complete GeoJSON Features with coordinates in EPSG:4326 XY.

    Required: ``url`` and ``type_name``. Optional safety limits: ``page_size``
    (500; max 5000), ``timeout`` (30s), ``max_response_bytes`` (16 MiB per
    response), ``max_total_bytes`` (64 MiB across feature pages), and
    ``max_features`` (1,000,000). A multi-page result requires
    ``sort_by`` naming a stable, unique feature key present in DescribeFeatureType.
    WFS 1.1 multi-page use additionally requires source-profile evidence in
    ``supports_start_index=True`` and non-empty ``pagination_evidence`` because
    startIndex is not standardized there. WFS 1.1 count comes from resultType=hits,
    never from a feature page's numberOfFeatures. GML output requires GDAL/OGR
    Python bindings at runtime. Set ``gml_fields_as_strings`` to true to retain
    identifiers with leading zeroes; numerical attributes are then strings too.
    Output follows RFC 7946's implicit WGS84 CRS;
    source coordinates are transformed, never relabeled. The explicit
    ``omit_invalid_geometry`` option is limited to app:gem / EPSG:4326; it
    keeps a feature's ID and properties with a null geometry so a downstream
    importer can report the omission without mistaking it for source deletion.
    CRS identity and transformation errors still stop the entire retrieval.
    """
    gml_fields_as_strings = config.get("gml_fields_as_strings", False)
    if not isinstance(gml_fields_as_strings, bool):
        raise WFSFetchError("gml_fields_as_strings must be a boolean")
    allow_brandenburg_zero = config.get("allow_brandenburg_app_gem_number_returned_zero", False)
    if not isinstance(allow_brandenburg_zero, bool):
        raise WFSFetchError("allow_brandenburg_app_gem_number_returned_zero must be a boolean")
    try:
        url, typename = str(config["url"]), str(config["type_name"])
        srs_name = _validated_srs_name(config.get("srs_name"))
        page_size = int(config.get("page_size", 500)); timeout = float(config.get("timeout", 30))
        max_bytes = int(config.get("max_response_bytes", 16 * 1024 * 1024)); hard_max = int(config.get("max_features", 1_000_000))
        max_total_bytes = int(config.get("max_total_bytes", 64 * 1024 * 1024))
    except (KeyError, TypeError, ValueError) as exc:
        raise WFSFetchError("Invalid WFS configuration") from exc
    if (type(omit_invalid_geometry) is not bool or
            (omit_invalid_geometry and (typename != "app:gem" or srs_name != "EPSG:4326"))):
        raise WFSFetchError("Per-feature geometry omission requires app:gem in EPSG:4326")
    if (not url.lower().startswith(("https://", "http://")) or not typename or not 1 <= page_size <= 5000 or
            not 0 < timeout <= 300 or not 1024 <= max_bytes <= 64 * 1024 * 1024 or
            not 1024 <= max_total_bytes <= 256 * 1024 * 1024 or not 1 <= hard_max <= 1_000_000):
        raise WFSFetchError("WFS URL or safety limits are invalid")
    caps = _xml(_request(url, {"service":"WFS", "request":"GetCapabilities"}, timeout, max_bytes))
    versions = {caps.attrib.get("version")}
    versions.update(e.attrib.get("version") for e in caps.iter() if _local(e.tag) == "Service")
    version = next((v for v in ("2.0.0", "1.1.0") if v in versions), None)
    if version is None:
        raise WFSFetchError("Service does not advertise supported WFS 2.0/1.1")
    names = [next((c.text.strip() for c in e if _local(c.tag) == "Name" and c.text), e.attrib.get("name")) for e in caps.iter() if _local(e.tag) == "FeatureType"]
    if typename not in names:
        raise WFSFetchError("Configured feature type is not advertised")
    operations = {e.attrib.get("name") for e in caps.iter() if _local(e.tag) == "Operation"}
    if operations and "GetFeature" not in operations:
        raise WFSFetchError("GetFeature is not advertised")
    output_formats = [e.text.strip() for e in caps.iter() if _local(e.tag) == "Value" and e.text]
    fmt = next((f for f in output_formats if "json" in f.lower()), None)
    if fmt is None:
        fmt = next((f for f in output_formats if "gml" in f.lower()), None)
    if fmt is None:
        raise WFSFetchError("WFS advertises neither GeoJSON nor GML output")
    use_gml = "json" not in fmt.lower()
    if allow_brandenburg_zero and (not use_gml or version != "2.0.0" or
                                   not _is_brandenburg_app_gem(url, typename)):
        raise WFSFetchError("The configured numberReturned exception is limited to the Brandenburg app:gem GML source")
    common = {"service":"WFS", "version":version, "typeNames" if version == "2.0.0" else "typeName":typename}
    schema = _xml(_request(url, {**common, "request":"DescribeFeatureType"}, timeout, max_bytes))
    schema_fields = {e.attrib.get("name") for e in schema.iter() if _local(e.tag) == "element"}
    sort_by = config.get("sort_by")
    if sort_by is not None and (not isinstance(sort_by, str) or not sort_by or sort_by not in schema_fields):
        raise WFSFetchError("sort_by must identify a field in DescribeFeatureType")
    feature_options = {"srsName": srs_name} if srs_name else {}
    hits = _xml(_request(url, {**common, **feature_options, "request":"GetFeature", "resultType":"hits"}, timeout, max_bytes))
    count_attr = "numberMatched" if version == "2.0.0" else "numberOfFeatures"
    total = _hits_total(hits, count_attr)
    if total > hard_max:
        raise WFSFetchError("WFS feature count exceeds configured max_features")
    if total > page_size and _paging_explicitly_disabled(caps):
        raise WFSFetchError("WFS capabilities explicitly disable result paging")
    if total > page_size and not sort_by:
        raise WFSFetchError("Multi-page retrieval requires configured stable sort_by key")
    if total > page_size and version == "1.1.0":
        if config.get("supports_start_index") is not True or not str(config.get("pagination_evidence", "")).strip():
            raise WFSFetchError("WFS 1.1 pagination requires explicit startIndex source evidence")
        if not str(config.get("sort_evidence", "")).strip():
            raise WFSFetchError("WFS 1.1 sorting requires explicit sortBy source evidence")
    features: list[dict] = []; seen: set[str] = set(); offset = 0; total_bytes = 0
    metadata_exceptions: list[dict[str, Any]] = []
    last_sort_value: str | float | int | None = None
    sort_value_type: type | None = None
    while offset < total:
        limit = min(page_size, total - offset)
        params = {**common, **feature_options, "request":"GetFeature", "outputFormat":fmt,
                  "count" if version == "2.0.0" else "maxFeatures":str(limit)}
        if total > page_size:
            params["startIndex"] = str(offset)
            params["sortBy"] = f"{sort_by} A"
        raw = _request(url, params, timeout, max_bytes)
        total_bytes += len(raw)
        if total_bytes > max_total_bytes:
            raise WFSFetchError("WFS feature pages exceed the configured total byte limit")
        if use_gml:
            page, response_metadata = _parse_gml_response(
                raw, sort_by, fields_as_strings=gml_fields_as_strings,
                omit_invalid_geometry=omit_invalid_geometry)
        else:
            try:
                payload = json.loads(raw.decode("utf-8-sig"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                _xml(raw)
                raise WFSFetchError("WFS advertised GeoJSON but returned XML") from exc
            if not isinstance(payload, dict) or payload.get("type") != "FeatureCollection" or not isinstance(payload.get("features"), list):
                raise WFSFetchError("WFS response is not a GeoJSON FeatureCollection")
            page = _normalize_geojson_crs(
                payload, int(srs_name.split(":", 1)[1]) if srs_name else None,
                omit_invalid_geometry=omit_invalid_geometry)
            response_metadata = payload
        if len(page) != limit:
            raise WFSFetchError("WFS page length disagrees with hit count")
        if version == "2.0.0":
            matched = response_metadata.get("numberMatched")
            if matched is not None and str(matched).strip().lower() != "unknown":
                if _positive_count(matched) != total:
                    raise WFSFetchError("WFS total changed between hit count and feature page")
            if "numberReturned" in response_metadata:
                returned = _positive_count(response_metadata["numberReturned"])
                if returned != len(page):
                    if allow_brandenburg_zero and returned == 0 and len(page) > 0:
                        exception = {
                            "code": "known_wfs_feature_number_returned_mismatch",
                            "format": "GML",
                            "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs",
                            "type_name": "app:gem",
                            "field": "numberReturned",
                            "reported": returned,
                            "parsed": len(page),
                            "policy": "explicit_known_brandenburg_app_gem_zero",
                        }
                        prior = next((item for item in metadata_exceptions
                                      if item["parsed"] == exception["parsed"]), None)
                        if prior is None:
                            if len(metadata_exceptions) >= 5000:
                                raise WFSFetchError("Too many distinct WFS exception page sizes")
                            exception["occurrences"] = 1
                            metadata_exceptions.append(exception)
                        else:
                            prior["occurrences"] += 1
                    else:
                        raise WFSFetchError("WFS feature-page numberReturned disagrees with parsed feature count")
        for feature in page:
            if not isinstance(feature, dict) or feature.get("type") != "Feature":
                raise WFSFetchError("Invalid GeoJSON feature")
            fid = feature.get("id")
            if fid is None or not isinstance(fid, (str, int)) or not str(fid):
                raise WFSFetchError("Feature has no stable id")
            key = str(fid)
            if key in seen:
                raise WFSFetchError(f"Duplicate feature id: {key}")
            if total > page_size:
                props = feature.get("properties")
                value = props.get(sort_by) if isinstance(props, dict) else None
                if isinstance(value, bool) or not isinstance(value, (str, int, float)) or (isinstance(value, float) and not math.isfinite(value)):
                    raise WFSFetchError("Multi-page feature lacks a scalar stable sort_by value")
                current_type = str if isinstance(value, str) else float
                comparable = value if isinstance(value, str) else float(value)
                if sort_value_type is not None and current_type is not sort_value_type:
                    raise WFSFetchError("Multi-page sort_by values have inconsistent types")
                if last_sort_value is not None and comparable <= last_sort_value:
                    raise WFSFetchError("Multi-page sort_by values are duplicated or not strictly ascending")
                last_sort_value = comparable
                sort_value_type = current_type
            seen.add(key); features.append(feature)
        offset += len(page)
    if len(features) != total:
        raise WFSFetchError("Fetched feature count disagrees with WFS hits")
    # A final count catches additions/deletions during a paged read. Equal
    # counts cannot prove an atomic snapshot if values changed in place.
    final_hits = _xml(_request(url, {**common, **feature_options, "request":"GetFeature",
                                     "resultType":"hits"}, timeout, max_bytes))
    if _hits_total(final_hits, count_attr) != total:
        raise WFSFetchError("WFS total changed during retrieval")
    return WFSFetchResult(features, tuple(metadata_exceptions))


def fetch_wfs(config: Mapping[str, Any]) -> list[dict]:
    """Compatibility API; refuses accepted quirks that require reporting."""
    result = fetch_wfs_with_report(config)
    if result.metadata_exceptions:
        raise WFSFetchError("An accepted WFS metadata exception requires fetch_wfs_with_report")
    return result.features
