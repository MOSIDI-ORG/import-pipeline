"""Bounded, fail-closed reader for the Brandenburg BORIS WFS 2.0 service.

The service advertises no result paging. Facts are partitioned by the
embedded three-digit Gemeinde code; only area IDs referenced by those facts
are then fetched in bounded resourceId batches. Global totals and exact IDs
are checked across the non-atomic read.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import math
import io
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from typing import Any, Callable

from mosidi_importservice.sources.boris import BorisJoinError, BorisJoinResult, join_boris_features
from mosidi_importservice.sources.wfs import _local, _parse_gml


BORIS_WFS_URL = "https://isk.geobasis-bb.de/ows/boris_wfs"
FACT_TYPE = "br:BR_Bodenrichtwert"
AREA_TYPE = "br:BR_BodenrichtwertFlaeche"
FACT_MUNICIPALITY_PATH = "br:gemeinde/adv:AX_Gemeindekennzeichen/adv:gemeinde"
GML32 = "application/gml+xml; version=3.2"
GML32_NAMESPACE = "http://www.opengis.net/gml/3.2"
AREA_IDENTIFIER_METADATA_FIELD = "boris_gml_identifier_metadata"
MAX_HARD_FEATURES = 150_000
MAX_HARD_REQUESTS = 5_000
MAX_HARD_DEPTH = 16
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_SINGLE_AREA_RESPONSE_BYTES = 64 * 1024 * 1024
MAX_TOTAL_BYTES = 8 * 1024 * 1024 * 1024
KNOWN_ART_CODELIST = "https://registry.gdi-de.org/codelist/de.adv-online.gid/BR_Art_Nutzung/"
KNOWN_ERGAENZUNG_CODELIST = "https://registry.gdi-de.org/codelist/de.adv-online.gid/BR_Ergaenzung_Nutzung/"
_KNOWN_CODELISTS = {"art": KNOWN_ART_CODELIST, "ergaenzung": KNOWN_ERGAENZUNG_CODELIST}
_OID = re.compile(r"urn:adv:oid:[A-Za-z0-9_.-]+\Z")
_TRANSIENT_HTTP_RETRIES = 2
_TRANSIENT_HTTP_RETRY_DELAYS = (0.25, 0.5)


class BorisFetchError(RuntimeError):
    """A complete and unambiguous BORIS source could not be established."""


class BorisResponseTooLarge(BorisFetchError):
    """The response exceeded its byte cap; only a splittable data query may retry."""

    def __init__(self, observed_bytes: int):
        self.observed_bytes = observed_bytes
        super().__init__("BORIS response exceeds the configured byte limit")


@dataclass(frozen=True)
class BorisPartitionResult:
    join: BorisJoinResult
    number_matched_facts: int
    number_matched_areas: int
    number_referenced_areas: int
    atomic_snapshot: bool
    warnings: tuple[str, ...]


@dataclass(frozen=True)
class _ServiceProfile:
    count_default: int
    bbox: tuple[float, float, float, float]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise BorisFetchError("BORIS service redirected; redirect was not followed")


def _request(params: Mapping[str, str], *, timeout: float, max_bytes: int) -> bytes:
    url = BORIS_WFS_URL + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"Accept": "application/gml+xml, application/xml"})
    opener = urllib.request.build_opener(_NoRedirect())
    operation = params.get("request", "")
    feature_type = params.get("typeNames", "")
    if operation == "GetCapabilities":
        request_kind = "Capabilities"
    elif operation == "GetFeature" and feature_type == FACT_TYPE:
        request_kind = "Fakten-hits" if params.get("resultType") == "hits" else "Fakten-feature"
    elif operation == "GetFeature" and feature_type == AREA_TYPE:
        request_kind = "Flächen-hits" if params.get("resultType") == "hits" else "Flächen-feature"
    else:
        request_kind = "WFS"

    for attempt in range(_TRANSIENT_HTTP_RETRIES + 1):
        try:
            with opener.open(req, timeout=timeout) as response:
                final = urllib.parse.urlsplit(response.geturl())
                if final.scheme != "https" or final.hostname != "isk.geobasis-bb.de":
                    raise BorisFetchError("BORIS response origin changed")
                data = response.read(max_bytes + 1)
            break
        except BorisFetchError:
            raise
        except urllib.error.HTTPError as exc:
            status = exc.code
            exc.close()
            if status in (502, 503, 504) and attempt < _TRANSIENT_HTTP_RETRIES:
                time.sleep(_TRANSIENT_HTTP_RETRY_DELAYS[attempt])
                continue
            # Only the numeric status and coarse request kind are retained.
            raise BorisFetchError(
                f"BORIS WFS {request_kind} request failed (HTTP status {status})"
            ) from None
        except urllib.error.URLError as exc:
            # Do not include exc.reason: it can contain a URL or other internals.
            reason = exc.reason
            reason_kind = type(reason).__name__ if reason is not None else "unknown transport cause"
            raise BorisFetchError(
                f"BORIS WFS request failed ({reason_kind})"
            ) from None
        except OSError as exc:
            # Keep only safe transport metadata, never OS text that may include paths.
            detail = type(exc).__name__
            if isinstance(exc.errno, int):
                detail += f" errno={exc.errno}"
            raise BorisFetchError(f"BORIS WFS request failed ({detail})") from None
    if len(data) > max_bytes:
        raise BorisResponseTooLarge(len(data))
    return data


def _xml(data: bytes) -> ET.Element:
    if re.search(br"<!\s*(DOCTYPE|ENTITY)", data, re.I):
        raise BorisFetchError("DTD/ENTITY declarations are rejected")
    try:
        root = ET.fromstring(data)
    except ET.ParseError as exc:
        raise BorisFetchError("BORIS returned malformed XML") from exc
    if _local(root.tag) in ("ExceptionReport", "ServiceExceptionReport") or any(
        _local(node.tag) in ("Exception", "ServiceException") for node in root.iter()
    ):
        raise BorisFetchError("BORIS returned a WFS exception")
    return root


def _count(raw: Any, label: str, *, allow_zero: bool = False) -> int:
    if raw is None or isinstance(raw, bool):
        raise BorisFetchError(f"BORIS {label} is missing")
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise BorisFetchError(f"BORIS {label} is invalid") from exc
    if value < (0 if allow_zero else 1):
        raise BorisFetchError(f"BORIS {label} is outside its valid range")
    return value


def _profile(timeout: float, max_bytes: int,
             request_fn: Callable[..., bytes] = _request) -> _ServiceProfile:
    root = _xml(request_fn({"service": "WFS", "request": "GetCapabilities", "version": "2.0.0"},
                           timeout=timeout, max_bytes=max_bytes))
    if root.attrib.get("version") != "2.0.0":
        raise BorisFetchError("BORIS does not advertise WFS 2.0.0")
    features = {_text_child(node, "Name"): node for node in root.iter()
                if _local(node.tag) == "FeatureType"}
    if FACT_TYPE not in features or AREA_TYPE not in features:
        raise BorisFetchError("Required BORIS feature types are not advertised")
    constraints = {node.attrib.get("name"): _text_child(node, "DefaultValue")
                   for node in root.iter() if _local(node.tag) == "Constraint"}
    if constraints.get("ImplementsResultPaging", "").upper() != "FALSE":
        raise BorisFetchError("BORIS paging capability changed; adapter requires the verified no-paging profile")
    default = _count(constraints.get("CountDefault"), "CountDefault")
    if default > MAX_HARD_FEATURES:
        raise BorisFetchError("BORIS CountDefault exceeds the adapter hard limit")
    bbox = next((node for node in features[AREA_TYPE].iter()
                 if _local(node.tag) == "WGS84BoundingBox"), None)
    if bbox is None:
        raise BorisFetchError("BORIS area layer lacks its advertised WGS84 extent")
    lower = next((node for node in bbox.iter() if _local(node.tag) == "LowerCorner"), None)
    upper = next((node for node in bbox.iter() if _local(node.tag) == "UpperCorner"), None)
    if lower is None or upper is None:
        raise BorisFetchError("BORIS area extent is incomplete")
    try:
        xmin, ymin = map(float, (lower.text or "").split())
        xmax, ymax = map(float, (upper.text or "").split())
    except (ValueError, TypeError) as exc:
        raise BorisFetchError("BORIS area extent is invalid") from exc
    if not all(map(math.isfinite, (xmin, ymin, xmax, ymax))) or not (
        -180 <= xmin < xmax <= 180 and -90 <= ymin < ymax <= 90
    ):
        raise BorisFetchError("BORIS area extent is outside valid WGS84 bounds")
    return _ServiceProfile(default, (xmin, ymin, xmax, ymax))


def _text_child(element: ET.Element, name: str) -> str | None:
    child = next((node for node in element if _local(node.tag) == name), None)
    return child.text.strip() if child is not None and child.text else None


def _hits(params: Mapping[str, str], *, timeout: float, max_bytes: int,
          request_fn: Callable[..., bytes] = _request) -> int:
    query = {"service": "WFS", "version": "2.0.0", **params,
             "request": "GetFeature", "resultType": "hits", "resolve": "none"}
    root = _xml(request_fn(query, timeout=timeout, max_bytes=max_bytes))
    if _local(root.tag) != "FeatureCollection":
        raise BorisFetchError("BORIS hits response is not a FeatureCollection")
    return _count(root.attrib.get("numberMatched"), "numberMatched", allow_zero=True)


def _attr_name(name: str) -> str | None:
    return name.rsplit("}", 1)[-1] if name.endswith("}href") else None


def _sanitized_page(raw: bytes, *, fact_layer: bool) -> tuple[bytes, dict[str, str], bool]:
    """Validate references, strip non-resolved links, and return fact joins."""
    root = _xml(raw)
    refs: dict[str, str] = {}
    omitted_codelist = False
    for feature in root.iter():
        if _local(feature.tag) != ("BR_Bodenrichtwert" if fact_layer else "BR_BodenrichtwertFlaeche"):
            continue
        raw_id = next((v for k, v in feature.attrib.items() if _local(k) == "id"), None)
        if not raw_id or not raw_id.strip():
            raise BorisFetchError("BORIS feature lacks a stable gml:id")
        found_ref = 0
        for node in feature.iter():
            for attr, target in list(node.attrib.items()):
                if _attr_name(attr) != "href":
                    continue
                local = _local(node.tag)
                if fact_layer and local == "gehoertZu":
                    if not _OID.fullmatch(target):
                        raise BorisFetchError("BORIS gehoertZu reference is not a local ADV object ID")
                    if raw_id in refs:
                        raise BorisFetchError("BORIS fact contains multiple gehoertZu references")
                    refs[raw_id] = target
                    found_ref += 1
                elif local in _KNOWN_CODELISTS and target.startswith(_KNOWN_CODELISTS[local]):
                    code = target[len(_KNOWN_CODELISTS[local]):]
                    if not re.fullmatch(r"[0-9]+", code):
                        raise BorisFetchError("BORIS codelist reference is malformed")
                    omitted_codelist = True  # Preserved below as a value, never dereferenced.
                elif target.startswith("urn:adv:oid:") and _OID.fullmatch(target):
                    pass  # Local references may be read as identifiers, never resolved.
                else:
                    raise BorisFetchError("BORIS contains an unexpected external reference")
                # Preserve the validated URI as property text. This prevents GDAL
                # from treating xlink:href as a resolvable link while retaining data.
                if list(node) or (node.text and node.text.strip()):
                    raise BorisFetchError("BORIS href property has mixed content")
                node.text = target
                del node.attrib[attr]
        if fact_layer and found_ref != 1:
            raise BorisFetchError("BORIS fact must contain exactly one gehoertZu reference")
    if any(_attr_name(attr) == "href" for node in root.iter() for attr in node.attrib):
        raise BorisFetchError("BORIS contains an unvalidated external reference")
    # Retain service prefixes (especially `gml`) for GDAL's GML driver.
    for _, (prefix, namespace) in ET.iterparse(io.BytesIO(raw), events=("start-ns",)):
        try:
            ET.register_namespace(prefix, namespace)
        except ValueError:
            pass
    # _parse_gml handles schema-location stripping and CRS transformation.
    return ET.tostring(root, encoding="utf-8"), refs, omitted_codelist


def _area_identifier_metadata(raw: bytes) -> dict[str, list[dict[str, str | None]]]:
    """Retain every GML identifier text and optional codeSpace by feature ID."""
    root = _xml(raw)
    result: dict[str, list[dict[str, str | None]]] = {}
    for feature in root.iter():
        if _local(feature.tag) != "BR_BodenrichtwertFlaeche":
            continue
        feature_id = next((value for key, value in feature.attrib.items()
                           if _local(key) == "id"), None)
        if not isinstance(feature_id, str) or not feature_id:
            raise BorisFetchError("BORIS area feature lacks its stable GML ID")
        if feature_id in result:
            raise BorisFetchError("BORIS area feature ID is duplicated")
        identifiers: list[dict[str, str | None]] = []
        for element in feature.iter():
            if element.tag != f"{{{GML32_NAMESPACE}}}identifier":
                continue
            code_space = next((value for key, value in element.attrib.items()
                               if _local(key) == "codeSpace"), None)
            identifiers.append({"text": "".join(element.itertext()),
                                "codeSpace": code_space})
        result[feature_id] = identifiers
    return result


def _features(raw: bytes, *, fact_layer: bool, expected: int) -> tuple[list[dict[str, Any]], bool]:
    root = _xml(raw)
    if _local(root.tag) != "FeatureCollection":
        raise BorisFetchError("BORIS feature response is not a FeatureCollection")
    matched = _count(root.attrib.get("numberMatched"), "feature-page numberMatched", allow_zero=True)
    returned = _count(root.attrib.get("numberReturned"), "feature-page numberReturned", allow_zero=True)
    if matched != expected or returned != expected:
        raise BorisFetchError("BORIS feature page does not match its hits count")
    if expected == 0:
        return [], False
    safe, refs, omitted = _sanitized_page(raw, fact_layer=fact_layer)
    area_identifier_metadata = {} if fact_layer else _area_identifier_metadata(safe)
    if fact_layer:
        parsed = _parse_fact_features(safe, refs)
    else:
        try:
            parsed = _parse_gml(safe, None)
        except Exception:
            raise BorisFetchError("BORIS area GML could not be safely parsed or transformed") from None
        for feature in parsed:
            if not isinstance(feature.get("geometry"), Mapping):
                raise BorisFetchError("BORIS area feature lacks polygon geometry")
    if len(parsed) != expected:
        raise BorisFetchError("BORIS parser count disagrees with numberReturned")
    if fact_layer:
        for feature in parsed:
            fid = str(feature.get("id", ""))
            reference = refs.get(fid)
            if not reference:
                raise BorisFetchError("Parsed BORIS fact lacks its validated gehoertZu reference")
            props = feature.get("properties")
            if not isinstance(props, dict):
                raise BorisFetchError("BORIS fact properties are invalid")
            props["gehoertZu"] = reference
            feature["geometry"] = None
    else:
        parsed_ids = [feature.get("id") for feature in parsed]
        if (any(not isinstance(feature_id, str) or not feature_id for feature_id in parsed_ids) or
                len(set(parsed_ids)) != len(parsed_ids) or
                set(parsed_ids) != set(area_identifier_metadata)):
            raise BorisFetchError("BORIS parsed area IDs do not match raw GML metadata IDs")
        for feature in parsed:
            feature_id = str(feature.get("id", ""))
            properties = feature.get("properties")
            if not isinstance(properties, dict):
                raise BorisFetchError("BORIS area properties are invalid")
            if AREA_IDENTIFIER_METADATA_FIELD in properties:
                raise BorisFetchError("BORIS area metadata field collides with a source property")
            properties[AREA_IDENTIFIER_METADATA_FIELD] = area_identifier_metadata[feature_id]
    return parsed, omitted


def _element_value(element: ET.Element, depth: int = 0) -> Any:
    if depth > 16:
        raise BorisFetchError("BORIS property nesting exceeds its limit")
    children = list(element)
    attributes = dict(element.attrib)
    text = (element.text or "").strip()
    if not children:
        value: Any = text if text else None
        if attributes:
            return {"#text": value, "@attributes": attributes}
        return value
    if text or any((child.tail or "").strip() for child in children):
        # Preserve mixed XML content and ordering instead of flattening it.
        content = []
        if text:
            content.append({"text": text})
        for child in children:
            content.append({"element": child.tag, "value": _element_value(child, depth + 1),
                            "tail": (child.tail or "").strip() or None})
        result: dict[str, Any] = {"#content": content}
        if attributes:
            result["@attributes"] = attributes
        return result
    values: dict[str, Any] = {}
    for child in children:
        name = _local(child.tag)
        item = _element_value(child, depth + 1)
        if name in values:
            previous = values[name]
            if not isinstance(previous, list):
                values[name] = [previous]
            values[name].append(item)
        else:
            values[name] = item
    if attributes:
        values["@attributes"] = attributes
    return values


def _parse_fact_features(data: bytes, refs: Mapping[str, str]) -> list[dict[str, Any]]:
    root = _xml(data)
    parsed: list[dict[str, Any]] = []
    for node in root.iter():
        if _local(node.tag) != "BR_Bodenrichtwert":
            continue
        fid = next((value for key, value in node.attrib.items() if _local(key) == "id"), None)
        if not fid or fid not in refs:
            raise BorisFetchError("BORIS fact lacks a stable ID or validated local reference")
        properties: dict[str, Any] = {"gehoertZu": refs[fid]}
        for child in node:
            name = _local(child.tag)
            if name in ("gehoertZu", "boundedBy"):
                continue
            value = _element_value(child)
            if name in properties:
                previous = properties[name]
                if not isinstance(previous, list):
                    properties[name] = [previous]
                properties[name].append(value)
            else:
                properties[name] = value
        parsed.append({"type": "Feature", "id": fid, "geometry": None,
                       "properties": properties})
    if len(parsed) != len(refs):
        raise BorisFetchError("BORIS fact parser count disagrees with validated references")
    return parsed


def _merge_unique(target: dict[str, dict[str, Any]], features: list[dict[str, Any]], role: str) -> None:
    for feature in features:
        fid = feature.get("id")
        if not isinstance(fid, str) or not fid:
            raise BorisFetchError(f"BORIS {role} feature has no stable ID")
        previous = target.get(fid)
        if previous is not None and previous != feature:
            raise BorisFetchError(f"BORIS duplicate {role} ID has conflicting content")
        target[fid] = feature


def _bbox_kvp(box: tuple[float, float, float, float]) -> str:
    """Encode EPSG:4326 in the service's observed latitude/longitude axis order."""
    xmin, ymin, xmax, ymax = box
    return ",".join(format(v, ".12g") for v in (ymin, xmin, ymax, xmax)) + ",urn:ogc:def:crs:EPSG::4326"


def fetch_boris_partitioned(
    *,
    max_features_per_response: int = 10_000,
    max_bbox_depth: int = 14,
    max_bbox_tiles: int = 4096,
    max_requests: int = 5000,
    max_total_bytes: int = 4 * 1024 * 1024 * 1024,
    timeout: float = 30.0,
    max_response_bytes: int = MAX_RESPONSE_BYTES,
) -> BorisPartitionResult:
    """Read a complete, explicitly non-atomic BORIS set without offset paging."""
    if (isinstance(max_features_per_response, bool) or not 1 <= max_features_per_response <= 10_000
            or isinstance(max_bbox_depth, bool) or not 1 <= max_bbox_depth <= MAX_HARD_DEPTH
            or isinstance(max_bbox_tiles, bool) or not 1 <= max_bbox_tiles <= MAX_HARD_REQUESTS
            or isinstance(max_requests, bool) or not 1 <= max_requests <= MAX_HARD_REQUESTS
            or isinstance(max_total_bytes, bool) or not 1024 <= max_total_bytes <= MAX_TOTAL_BYTES
            or timeout <= 0 or not 1024 <= max_response_bytes <= MAX_RESPONSE_BYTES):
        raise BorisFetchError("BORIS adapter safety limits are invalid")
    request_count = 0
    total_bytes = 0

    def request(params: Mapping[str, str], *, timeout: float, max_bytes: int) -> bytes:
        nonlocal request_count, total_bytes
        request_count += 1
        if request_count > max_requests:
            raise BorisFetchError("BORIS request budget exceeded")
        try:
            raw = _request(params, timeout=timeout, max_bytes=max_bytes)
        except BorisResponseTooLarge as exc:
            total_bytes += exc.observed_bytes
            if total_bytes > max_total_bytes:
                raise BorisFetchError("BORIS total response-byte budget exceeded") from None
            raise
        total_bytes += len(raw)
        if total_bytes > max_total_bytes:
            raise BorisFetchError("BORIS total response-byte budget exceeded")
        return raw

    profile = _profile(timeout, max_response_bytes, request_fn=request)
    if max_features_per_response > profile.count_default:
        raise BorisFetchError("Per-response feature limit exceeds BORIS CountDefault")
    def hits(params: Mapping[str, str]) -> int:
        return _hits(params, timeout=timeout, max_bytes=max_response_bytes,
                     request_fn=request)

    def get_page(params: Mapping[str, str], expected: int, is_facts: bool,
                 response_limit: int | None = None) -> tuple[list[dict[str, Any]], bool]:
        if expected < 1 or expected > min(max_features_per_response, profile.count_default):
            raise BorisFetchError("BORIS partition exceeds its single-response limit")
        query = {"service": "WFS", "version": "2.0.0", **params,
                 "request": "GetFeature", "count": str(expected),
                 "resolve": "none", "srsName": "EPSG:4326", "outputFormat": GML32}
        raw = request(query, timeout=timeout,
                      max_bytes=max_response_bytes if response_limit is None else response_limit)
        return _features(raw, fact_layer=is_facts, expected=expected)

    def municipality_between(lower: int, upper: int) -> str:
        return ("<fes:PropertyIsBetween>"
                f"<fes:ValueReference>{FACT_MUNICIPALITY_PATH}</fes:ValueReference>"
                f"<fes:LowerBoundary><fes:Literal>{lower:03d}</fes:Literal></fes:LowerBoundary>"
                f"<fes:UpperBoundary><fes:Literal>{upper:03d}</fes:Literal></fes:UpperBoundary>"
                "</fes:PropertyIsBetween>")

    def municipality_filter(condition: str) -> str:
        return ("<fes:Filter xmlns:fes='http://www.opengis.net/fes/2.0' xmlns:br='http://www.adv-online.de/namespaces/adv/br/3.0' "
                "xmlns:adv='http://www.adv-online.de/namespaces/adv/gid/7.1'>"
                f"{condition}</fes:Filter>")

    def municipality_comparison(parent: str, operator: str, threshold: int) -> str:
        if operator not in ("PropertyIsLessThan", "PropertyIsGreaterThanOrEqualTo"):
            raise BorisFetchError("BORIS municipality comparison operator is invalid")
        return ("<fes:And>" + parent + f"<fes:{operator}>"
                f"<fes:ValueReference>{FACT_MUNICIPALITY_PATH}</fes:ValueReference>"
                f"<fes:Literal>{threshold:03d}</fes:Literal>"
                f"</fes:{operator}></fes:And>")

    global_facts = hits({"typeNames": FACT_TYPE})
    global_areas = hits({"typeNames": AREA_TYPE})
    if not 1 <= global_facts <= MAX_HARD_FEATURES or not 1 <= global_areas <= MAX_HARD_FEATURES:
        raise BorisFetchError("BORIS global feature totals exceed adapter limits")

    # The municipality relation is multi-valued. The broad domain filter is a
    # coverage gate; recursive comparison filters retain their full parent
    # predicate, and their feature sets may overlap. Exact IDs are reconciled
    # before comparing the union to parent and global totals.
    between_condition = municipality_between(0, 999)
    between = municipality_filter(between_condition)
    null = ("<fes:Filter xmlns:fes='http://www.opengis.net/fes/2.0' xmlns:br='http://www.adv-online.de/namespaces/adv/br/3.0' "
            "xmlns:adv='http://www.adv-online.de/namespaces/adv/gid/7.1'><fes:PropertyIsNull>"
            f"<fes:ValueReference>{FACT_MUNICIPALITY_PATH}</fes:ValueReference></fes:PropertyIsNull></fes:Filter>")
    domain_count = hits({"typeNames": FACT_TYPE, "filter": between})
    null_count = hits({"typeNames": FACT_TYPE, "filter": null})
    if domain_count != global_facts or null_count != 0:
        raise BorisFetchError("BORIS municipality filters do not cover the complete facts set")

    facts: dict[str, dict[str, Any]] = {}
    omitted_codelist = False
    fact_partition_counts: list[tuple[str, int]] = []

    def read_municipality_range(lower: int, upper: int, condition: str,
                                depth: int = 0) -> tuple[list[dict[str, Any]], bool]:
        nonlocal omitted_codelist
        filter_xml = municipality_filter(condition)
        params = {"typeNames": FACT_TYPE, "filter": filter_xml}
        count = hits(params)
        fact_partition_counts.append((filter_xml, count))
        if count == 0:
            return [], False
        limit = min(max_features_per_response, profile.count_default)
        split = count > limit
        records: list[dict[str, Any]] = []
        omitted = False
        if not split:
            try:
                records, omitted = get_page(params, count, True)
            except BorisResponseTooLarge:
                split = True
            else:
                return records, omitted
        if depth >= MAX_HARD_DEPTH or lower >= upper:
            raise BorisFetchError("BORIS municipality partition cannot be split within safety limits")
        # gemeente is multivalued. A single feature can match both children;
        # comparison filters express the split while retaining the full parent
        # predicate. Child counts therefore must not be added. Exact IDs are
        # merged case-sensitively and their union must equal the parent count.
        middle = (lower + upper) // 2
        threshold = middle + 1
        left_condition = municipality_comparison(condition, "PropertyIsLessThan", threshold)
        right_condition = municipality_comparison(condition, "PropertyIsGreaterThanOrEqualTo", threshold)
        left, left_omitted = read_municipality_range(lower, middle, left_condition, depth + 1)
        right, right_omitted = read_municipality_range(middle + 1, upper, right_condition, depth + 1)
        union: dict[str, dict[str, Any]] = {}
        _merge_unique(union, left, "fact")
        _merge_unique(union, right, "fact")
        if len(union) != count:
            raise BorisFetchError("BORIS municipality child union does not match parent hits")
        range_omitted = omitted or left_omitted or right_omitted
        omitted_codelist |= range_omitted
        return list(union.values()), range_omitted

    records, omitted = read_municipality_range(0, 999, between_condition)
    omitted_codelist |= omitted
    _merge_unique(facts, records, "fact")
    if len(facts) > global_facts:
        raise BorisFetchError("BORIS fact partition union exceeds the global total")
    if len(facts) != global_facts:
        raise BorisFetchError("BORIS municipality partition union does not cover the global unique-ID total")

    references: dict[str, str] = {}
    for fact in facts.values():
        value = fact.get("properties", {}).get("gehoertZu")
        if isinstance(value, Mapping):
            value = value.get("href")
        match = re.fullmatch(r"urn:adv:oid:([A-Za-z0-9_.-]+)", value) if isinstance(value, str) else None
        if match is None:
            raise BorisFetchError("BORIS fact has an invalid area reference")
        references[match.group(1)] = value
    if not references or len(references) > global_areas:
        raise BorisFetchError("BORIS referenced area IDs exceed the global area total")

    areas: dict[str, dict[str, Any]] = {}
    area_ids = sorted(references)
    # The verified county retrieval used 50 IDs per resourceId request.
    # Split an oversized response recursively by IDs, never by geometry BBOX.
    def read_area_ids(ids: list[str]) -> None:
        if not ids:
            return
        params = {"typeNames": AREA_TYPE, "resourceId": ",".join(ids)}
        if len(ids) > min(50, max_features_per_response, profile.count_default):
            middle = min(50, max_features_per_response, profile.count_default)
            read_area_ids(ids[:middle])
            read_area_ids(ids[middle:])
            return
        try:
            records, omitted = get_page(params, len(ids), False)
        except BorisResponseTooLarge:
            if len(ids) == 1:
                try:
                    records, omitted = get_page(
                        params, 1, False, response_limit=MAX_SINGLE_AREA_RESPONSE_BYTES)
                except BorisResponseTooLarge:
                    raise BorisFetchError(
                        "BORIS single referenced area exceeds the 64 MiB response limit") from None
                got: dict[str, dict[str, Any]] = {}
                _merge_unique(got, records, "area")
                if set(got) != set(ids):
                    raise BorisFetchError("BORIS singleton resourceId response returned the wrong ID")
                omitted_codelist_local[0] |= omitted
                areas.update(got)
                return
            middle = len(ids) // 2
            read_area_ids(ids[:middle])
            read_area_ids(ids[middle:])
            return
        got: dict[str, dict[str, Any]] = {}
        _merge_unique(got, records, "area")
        if set(got) != set(ids):
            missing = len(set(ids) - set(got))
            unexpected = len(set(got) - set(ids))
            raise BorisFetchError(
                f"BORIS resourceId batch returned wrong IDs (missing={missing}, unexpected={unexpected})")
        omitted_codelist_local[0] |= omitted
        areas.update(got)

    # Nonlocal mutable flag keeps the nested recursive batch reader simple.
    omitted_codelist_local = [False]
    batch_size = min(50, max_features_per_response, profile.count_default)
    for offset in range(0, len(area_ids), batch_size):
        read_area_ids(area_ids[offset:offset + batch_size])
    omitted_codelist |= omitted_codelist_local[0]
    if set(areas) != set(area_ids):
        raise BorisFetchError("BORIS referenced area retrieval is incomplete")

    # Recheck exact fact partitions and global totals. This detects changed
    # count distributions, though it cannot create an atomic snapshot.
    if hits({"typeNames": FACT_TYPE, "filter": between}) != domain_count:
        raise BorisFetchError("BORIS municipality domain count changed during retrieval")
    if hits({"typeNames": FACT_TYPE, "filter": null}) != null_count:
        raise BorisFetchError("BORIS municipality NULL count changed during retrieval")
    for filter_xml, expected in fact_partition_counts:
        if hits({"typeNames": FACT_TYPE, "filter": filter_xml}) != expected:
            raise BorisFetchError("BORIS municipality partition counts changed during retrieval")
    # Recheck global hits after retrieval; this does not prove that the
    # referenced-ID set was unchanged during the non-atomic read.
    if hits({"typeNames": FACT_TYPE}) != global_facts or hits({"typeNames": AREA_TYPE}) != global_areas:
        raise BorisFetchError("BORIS global totals changed during retrieval")

    try:
        joined = join_boris_features(tuple(facts.values()), tuple(areas.values()),
                                     expected_facts=global_facts, expected_geometries=len(references))
    except BorisJoinError as exc:
        raise BorisFetchError(f"BORIS join failed: {exc}") from exc
    warnings = ["Mehrteiliger WFS-Abruf; kein atomarer Snapshot, WFS unterstützt keine Feature-Versionierung."]
    if omitted_codelist:
        warnings.append("Bekannte BORIS-Codelist-URIs als Werte erhalten; nicht nachgeladen.")
    return BorisPartitionResult(joined, global_facts, global_areas, len(references), False, tuple(warnings))
