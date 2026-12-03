"""Run a synthetic regional import twice in a guarded disposable database."""
from __future__ import annotations

from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import tempfile
from threading import Thread
from urllib.parse import parse_qs, urlsplit
from zipfile import ZIP_DEFLATED, ZipFile

import psycopg
from psycopg.conninfo import conninfo_to_dict

from mosidi_importservice.regional_cli import main as regional_main
from mosidi_importservice.wfs_cli import main as wfs_main

SOURCE = "demo:regional"
WFS_SOURCE = "demo:wfs"
EXPECTED_MARKER = "mosidi-synthetic-demo-v1"
CSV = (
    "stat;metric;geo;time;value;level\n"
    "DEMO;BEVOELKERUNG;99000001;2025;1000;GEMEIN\n"
    "DEMO;BEVOELKERUNG;99000002;2025;2000;GEMEIN\n"
)
CAPABILITIES = b'''<wfs:WFS_Capabilities xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:ows="http://www.opengis.net/ows/1.1" version="2.0.0"><ows:OperationsMetadata><ows:Operation name="GetFeature"><ows:Parameter name="outputFormat"><ows:Value>application/json</ows:Value></ows:Parameter></ows:Operation></ows:OperationsMetadata><wfs:FeatureTypeList><wfs:FeatureType><wfs:Name>demo:areas</wfs:Name></wfs:FeatureType></wfs:FeatureTypeList></wfs:WFS_Capabilities>'''
SCHEMA = b'''<xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema"><xsd:element name="uuid" type="xsd:string"/></xsd:schema>'''
HITS = b'''<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" numberMatched="2"/>'''
FEATURES = [
    {"type": "Feature", "id": "a", "properties": {"uuid": "a", "ags": "99000001", "year": 2025, "value": 5},
     "geometry": {"type": "Polygon", "coordinates": [[[13, 52], [13.1, 52], [13.1, 52.1], [13, 52]]]}},
    {"type": "Feature", "id": "b", "properties": {"uuid": "b", "ags": "99000002", "year": 2025, "value": 10},
     "geometry": {"type": "Polygon", "coordinates": [[[14, 52], [14.1, 52], [14.1, 52.1], [14, 52]]]}},
]


class DemoError(RuntimeError):
    """A non-sensitive demo precondition or result failed."""


class SyntheticWFS(BaseHTTPRequestHandler):
    """A loopback-only, deterministic WFS fixture, never a public service."""

    def do_GET(self) -> None:
        query = {k.lower(): v for k, v in parse_qs(urlsplit(self.path).query).items()}
        operation = query.get("request", [""])[0].lower()
        if operation == "getcapabilities":
            body, content_type = CAPABILITIES, "application/xml"
        elif operation == "describefeaturetype":
            body, content_type = SCHEMA, "application/xml"
        elif operation == "getfeature" and query.get("resulttype", [""])[0].lower() == "hits":
            body, content_type = HITS, "application/xml"
        elif operation == "getfeature":
            try:
                offset = int(query.get("startindex", ["0"])[0])
                count = int(query.get("count", ["2"])[0])
                if not 0 <= offset <= 2 or not 1 <= count <= 2:
                    raise ValueError
            except ValueError:
                self.send_error(400)
                return
            body = json.dumps({"type": "FeatureCollection", "numberMatched": 2,
                               "features": FEATURES[offset:offset + count]}).encode("utf-8")
            content_type = "application/json"
        else:
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        return


def checked_dsn() -> str:
    dsn = os.environ.get("MOSIDI_DATABASE_DSN", "")
    try:
        fields = conninfo_to_dict(dsn)
    except Exception:
        raise DemoError("Demo-Datenbankverbindung ist ungültig") from None
    native = os.environ.get("MOSIDI_DEMO_NATIVE_TEST") == "1"
    docker_target = (fields.get("host"), fields.get("port", "5432"), fields.get("user")) == (
        "demo-db", "5432", "mosidi_demo"
    )
    native_target = native and (fields.get("host"), fields.get("port"), fields.get("user")) == (
        "127.0.0.1", "25436", "postgres"
    )
    if fields.get("dbname") != "mosidi_demo" or not (docker_target or native_target):
        raise DemoError("Demo läuft ausschließlich gegen die ausdrücklich isolierte Testdatenbank")
    return dsn


def check_database(dsn: str, *, finished: bool) -> None:
    with psycopg.connect(dsn, connect_timeout=15) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database(), current_user")
            database, user = cursor.fetchone()
            if database != "mosidi_demo" or user != conninfo_to_dict(dsn).get("user"):
                raise DemoError("Unerwartete Datenbank oder Datenbankrolle")
            cursor.execute("SELECT marker FROM public.mosidi_demo_guard")
            if cursor.fetchall() != [(EXPECTED_MARKER,)]:
                raise DemoError("Die Markierung der synthetischen Testdatenbank fehlt")
            cursor.execute('SELECT ags FROM public."Gemeindeebene" WHERE gf=4 ORDER BY ags')
            if cursor.fetchall() != [("99000001",), ("99000002",)]:
                raise DemoError("Die synthetischen Gemeindegeometrien fehlen")
            cursor.execute("SELECT source, kennziffer, wert FROM public.dashboard_data_de ORDER BY source, kennziffer")
            rows = cursor.fetchall()
            if finished:
                cursor.execute("SELECT count(*), bool_and(ST_IsValid(geom)) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s", (WFS_SOURCE,))
                if cursor.fetchone() != (2, True):
                    raise DemoError("Die synthetischen WFS-Geometrien fehlen")
    expected = [("demo:other", "99000001", Decimal("99"))]
    if finished:
        expected += [(SOURCE, "99000001", Decimal("1000")), (SOURCE, "99000002", Decimal("2000"))]
        expected += [(WFS_SOURCE, "99000001", Decimal("5")), (WFS_SOURCE, "99000002", Decimal("10"))]
    if rows != expected:
        raise DemoError("Die Testdatenbank entspricht nicht dem erwarteten Demo-Zustand")


def make_configuration(work: Path) -> Path:
    archive = work / "synthetic.zip"
    with ZipFile(archive, "x", compression=ZIP_DEFLATED) as output:
        output.writestr("synthetic.csv", CSV)
    config = {
        "sources": [{
            "id": SOURCE,
            "source": {"path": str(archive), "zip_member": "synthetic.csv", "delimiter": ";"},
            "stage_path": str(work / "stage-{run_id}.jsonl.gz"),
            "mapping": {
                "source_id": SOURCE,
                "granularity": "Gemeindeebene",
                "geo_field": "geo",
                "time_field": "time",
                "value_field": "value",
                "indicator_fields": ["stat", "metric"],
                "key_fields": ["stat", "metric", "geo", "time", "level"],
                "filters": {"level": ["GEMEIN"]},
                "decimal_separator": ",",
            },
        }],
    }
    path = work / "config.json"
    path.write_text(json.dumps(config, ensure_ascii=False), encoding="utf-8")
    return path


def make_wfs_configuration(work: Path, port: int) -> Path:
    config = {"sources": [{
        "id": WFS_SOURCE,
        "source": {"url": f"http://127.0.0.1:{port}/wfs", "type_name": "demo:areas",
                   "sort_by": "uuid", "srs_name": "EPSG:4326", "page_size": 1, "max_features": 10},
        "stage_path": str(work / "wfs-{run_id}.jsonl.gz"),
        "mapping": {"source_id": WFS_SOURCE, "granularity": "Gemeindeebene", "geo_field": "ags",
                    "year_field": "year", "key_fields": ["uuid"], "value_fields": {"value": "demo:solar"}},
    }]}
    path = work / "wfs-config.json"
    path.write_text(json.dumps(config, ensure_ascii=False), encoding="utf-8")
    return path


def run() -> None:
    dsn = checked_dsn()
    check_database(dsn, finished=False)
    summaries: list[tuple[str, str, int, int, int]] = []
    with tempfile.TemporaryDirectory(prefix="mosidi_demo_", dir=Path.cwd()) as directory:
        work = Path(directory).resolve()
        config = make_configuration(work)
        if regional_main(["provision"]) != 0:
            raise DemoError("Die Vorbereitung der Importtabellen ist fehlgeschlagen")
        for run_id, expected_added in (("first", 2), ("repeat", 0)):
            report_path = work / ("report-" + run_id + ".json")
            if regional_main(["run", "--config", str(config), "--report", str(report_path), "--run-id", run_id]) != 0:
                raise DemoError("Der synthetische Importlauf ist fehlgeschlagen")
            report = json.loads(report_path.read_text(encoding="utf-8"))
            rows = report.get("sources", [])
            if len(rows) != 1 or rows[0].get("status") != "success":
                raise DemoError("Der Importbericht meldet keinen erfolgreichen Quelllauf")
            if tuple(rows[0].get(key) for key in ("added", "changed", "deleted")) != (expected_added, 0, 0):
                raise DemoError("Der Importbericht enthält unerwartete Änderungen")
            summaries.append(("CSV-Werte", run_id, rows[0]["added"], rows[0]["changed"], rows[0]["deleted"]))
        if wfs_main(["provision"]) != 0:
            raise DemoError("Die Vorbereitung der WFS-Tabellen ist fehlgeschlagen")
        server = ThreadingHTTPServer(("127.0.0.1", 0), SyntheticWFS)
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        thread.start()
        previous_no_proxy = os.environ.get("no_proxy")
        os.environ["no_proxy"] = (previous_no_proxy + "," if previous_no_proxy else "") + "127.0.0.1,localhost"
        try:
            wfs_config = make_wfs_configuration(work, server.server_port)
            for run_id, expected_added in (("first", 2), ("repeat", 0)):
                report_path = work / ("wfs-report-" + run_id + ".json")
                if wfs_main(["run", "--config", str(wfs_config), "--report", str(report_path), "--run-id", run_id]) != 0:
                    raise DemoError("Der synthetische WFS-Importlauf ist fehlgeschlagen")
                rows = json.loads(report_path.read_text(encoding="utf-8")).get("sources", [])
                if len(rows) != 1 or rows[0].get("status") != "success":
                    raise DemoError("Der WFS-Bericht meldet keinen erfolgreichen Quelllauf")
                keys = ("features_added", "features_changed", "features_deleted",
                        "attributes_added", "attributes_changed", "attributes_deleted")
                if tuple(rows[0].get(key) for key in keys) != (expected_added, 0, 0, expected_added, 0, 0):
                    raise DemoError("Der WFS-Bericht enthält unerwartete Änderungen")
                summaries.append(("WFS-Flächen", run_id, rows[0]["features_added"],
                                  rows[0]["features_changed"], rows[0]["features_deleted"]))
                summaries.append(("WFS-Werte", run_id, rows[0]["attributes_added"],
                                  rows[0]["attributes_changed"], rows[0]["attributes_deleted"]))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
            if previous_no_proxy is None:
                os.environ.pop("no_proxy", None)
            else:
                os.environ["no_proxy"] = previous_no_proxy
        if thread.is_alive():
            raise DemoError("Der lokale WFS-Testdienst konnte nicht beendet werden")
        check_database(dsn, finished=True)
    for label, run_id, added, changed, deleted in summaries:
        phase = "Erstlauf" if run_id == "first" else "Wiederholung"
        print(f"{label}, {phase}: {added} hinzugefügt, {changed} geändert, {deleted} gelöscht.")
    print("DEMO ERFOLGREICH: je 2 synthetische CSV- und WFS-Werte importiert; Wiederholung ohne Änderungen; Fremdwert erhalten.")


if __name__ == "__main__":
    try:
        run()
    except DemoError as exc:
        print("DEMO FEHLGESCHLAGEN: " + str(exc), file=sys.stderr)
        raise SystemExit(1) from None
    except Exception as exc:
        print("DEMO FEHLGESCHLAGEN: " + type(exc).__name__, file=sys.stderr)
        raise SystemExit(1) from None
