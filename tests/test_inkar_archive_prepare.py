from __future__ import annotations

import hashlib
import importlib.util
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import unittest
from unittest.mock import patch

from mosidi_importservice import inkar_archive_prepare as prepare
from mosidi_importservice import inkar_bulk_cli
from mosidi_importservice.staging import _marker_path


def _config(root: Path) -> tuple[Path, dict[str, object]]:
    config_path = root / "prepare.json"
    templates = {
        "archive_path": "archive-{run_id}.zip",
        "raw_stage_path": "raw-{run_id}.jsonl",
        "raw_index_path": "raw-{run_id}.sqlite",
        "raw_report_path": "raw-report-{run_id}.json",
        "target_stage_path": "target-{run_id}.jsonl",
        "mapping_report_path": "mapping-report-{run_id}.json",
        "combined_config_path": "combined-{run_id}.json",
    }
    config: dict[str, object] = {
        "archive_url": "https://example.test/inkar.zip",
        "zip_member": "data/INKAR.csv",
        "raumbezug": "Gemeinden",
        "source_id": "INKAR",
        "indicator_fields": ["Indikator"],
        "max_archive_bytes": 1024,
        "metadata_rows": [{
            "table_name": "indikator_test",
            "dcatde_politicalgeocodingleveluri": "municipality",
            "dct_catalog_publisher": "INKAR",
            "dcat_ap_id": "indikator_test_municipality_INKAR",
        }],
        "refresh_source_granularities": True,
        "missing_geography": "retain_with_warning",
        "allowed_missing_geography_codes": ["01001000"],
        **{key: str(root / value) for key, value in templates.items()},
    }
    config_path.write_text(json.dumps(config), encoding="utf-8")
    return config_path, config


def test_prepare_run_downloads_stages_and_publishes_actual_target_hash(tmp_path: Path) -> None:
    config_path, config = _config(tmp_path)
    bkg_path = tmp_path / "official-vg250-2023.gpkg"
    bkg_path.write_bytes(b"synthetic existing BKG input")
    config["bkg_geopackage_path"] = str(bkg_path)
    config["replace_source_scope"] = True
    config_path.write_text(json.dumps(config), encoding="utf-8")
    expected_run = "scheduled-20261202"
    target_bytes = b"synthetic target stage\n"
    target_hash = hashlib.sha256(target_bytes).hexdigest()

    def download(url, destination, **kwargs):
        Path(destination).write_bytes(b"mock zip archive")
        assert kwargs["max_bytes"] == 1024
        return len(b"mock zip archive")

    def stage_archive(archive, member, raw_stage, raw_index, report, **kwargs):
        Path(raw_stage).write_bytes(b"raw stage")
        _marker_path(Path(raw_stage)).write_text(json.dumps({"complete": True}), encoding="utf-8")
        Path(raw_index).write_bytes(b"index")
        Path(report).write_text("{}", encoding="utf-8")
        assert member == "data/INKAR.csv"
        assert kwargs["raumbezug"] == "Gemeinden"
        return {"status": "staged", "stage_records": 3}, 0

    def map_stage(source, target, source_id, fields, report):
        Path(target).write_bytes(target_bytes)
        _marker_path(Path(target)).write_text(
            json.dumps({"complete": True, "sha256": target_hash}), encoding="utf-8"
        )
        Path(report).write_text("{}", encoding="utf-8")
        assert source_id == "INKAR" and fields == ["Indikator"]
        return {"status": "mapped", "target_records": 3, "target_sha256": target_hash}, 0

    with patch.object(prepare, "download_https_archive", side_effect=download), \
         patch.object(inkar_bulk_cli, "resource_guard_paths"), \
         patch.object(inkar_bulk_cli, "run_stage_archive", side_effect=stage_archive), \
         patch.object(inkar_bulk_cli, "run_map", side_effect=map_stage):
        result, code = prepare.run_prepare_run(config_path, expected_run)

    assert code == 0
    assert result["status"] == "prepared" and result["database_accessed"] is False
    out = Path(str(config["combined_config_path"]).replace("{run_id}", expected_run))
    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["expected_stage_sha256"] == target_hash
    assert payload["stage_path"] == str(Path(str(config["target_stage_path"]).replace("{run_id}", expected_run)))
    assert payload["indicator_fields"] == ["Indikator"]
    assert payload["metadata_rows"] == config["metadata_rows"]
    assert payload["refresh_source_granularities"] is True
    assert payload["missing_geography"] == "retain_with_warning"
    assert payload["allowed_missing_geography_codes"] == ["01001000"]
    assert payload["bkg_geopackage_path"] == str(bkg_path.resolve())
    assert payload["replace_source_scope"] is True
    assert payload["sync_inkar_catalog"] is False


def test_invalid_config_fails_before_download_or_any_stage_work(tmp_path: Path) -> None:
    config_path, config = _config(tmp_path)
    config["metadata_rows"] = [{"table_name": "incomplete"}]
    config_path.write_text(json.dumps(config), encoding="utf-8")
    with patch.object(prepare, "download_https_archive") as download, \
         patch.object(inkar_bulk_cli, "run_stage_archive") as stage, \
         patch.object(inkar_bulk_cli, "run_map") as mapping:
        result, code = prepare.run_prepare_run(config_path, "bad-config")
    assert code != 0 and result["status"] == "failed"
    assert result["database_accessed"] is False
    download.assert_not_called()
    stage.assert_not_called()
    mapping.assert_not_called()
    assert not list(tmp_path.glob("combined-*.json"))


def test_non_municipality_level_is_rejected_before_download(tmp_path: Path) -> None:
    config_path, config = _config(tmp_path)
    config["raumbezug"] = "Kreise"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    with patch.object(prepare, "download_https_archive") as download:
        result, code = prepare.run_prepare_run(config_path, "wrong-level")
    assert code != 0 and result["database_accessed"] is False
    download.assert_not_called()


def test_invalid_bkg_input_is_rejected_before_download(tmp_path: Path) -> None:
    config_path, config = _config(tmp_path)
    config["bkg_geopackage_path"] = str(tmp_path / "missing.gpkg")
    config_path.write_text(json.dumps(config), encoding="utf-8")
    with patch.object(prepare, "download_https_archive") as download:
        result, code = prepare.run_prepare_run(config_path, "missing-bkg")
    assert code != 0 and result["database_accessed"] is False
    download.assert_not_called()


def test_bkg_input_cannot_collide_with_configuration_or_outputs(tmp_path: Path) -> None:
    config_path, config = _config(tmp_path)
    config["bkg_geopackage_path"] = str(config_path)
    config_path.write_text(json.dumps(config), encoding="utf-8")
    with patch.object(prepare, "download_https_archive") as download:
        result, code = prepare.run_prepare_run(config_path, "bkg-config-collision")
    assert code != 0 and result["database_accessed"] is False
    download.assert_not_called()


def test_source_replacement_requires_boolean_and_inkar_source(tmp_path: Path) -> None:
    for source_id, replacement in (("OTHER", True), ("INKAR", "true")):
        config_path, config = _config(tmp_path)
        config["source_id"] = source_id
        config["replace_source_scope"] = replacement
        config_path.write_text(json.dumps(config), encoding="utf-8")
        with patch.object(prepare, "download_https_archive") as download:
            result, code = prepare.run_prepare_run(config_path, "bad-replacement")
        assert code != 0 and result["database_accessed"] is False
        download.assert_not_called()


def test_catalog_sync_is_limited_to_literal_inkar_source(tmp_path: Path) -> None:
    config_path, config = _config(tmp_path)
    config["source_id"] = "other"
    config["sync_inkar_catalog"] = True
    config_path.write_text(json.dumps(config), encoding="utf-8")
    with patch.object(prepare, "download_https_archive") as download:
        result, code = prepare.run_prepare_run(config_path, "bad-catalog-sync")
    assert code != 0 and result["database_accessed"] is False
    download.assert_not_called()


def test_archive_keeps_explicit_metadata_in_legacy_mode(tmp_path: Path) -> None:
    config_path, config = _config(tmp_path)
    config["metadata_rows"] = [{
        "table_name": "Indicator",
        "dcatde_politicalgeocodingleveluri": "Gemeindeebene",
        "dct_catalog_publisher": "INKAR",
        "dcat_ap_id": "Indicator_Gemeindeebene_INKAR",
    }]
    config_path.write_text(json.dumps(config), encoding="utf-8")
    prepared = prepare._validate_config(config, config_path, "legacy-metadata")
    assert prepared["sync_inkar_catalog"] is False


def test_archive_keeps_explicit_metadata_in_legacy_mode(tmp_path: Path) -> None:
    config_path, config = _config(tmp_path)
    config["metadata_rows"] = [{
        "table_name": "Indicator",
        "dcatde_politicalgeocodingleveluri": "Gemeindeebene",
        "dct_catalog_publisher": "INKAR",
        "dcat_ap_id": "Indicator_Gemeindeebene_INKAR",
    }]
    config_path.write_text(json.dumps(config), encoding="utf-8")
    prepared = prepare._validate_config(config, config_path, "legacy-metadata")
    assert prepared["sync_inkar_catalog"] is False


def test_bulk_cli_exposes_prepare_run_for_scheduler(tmp_path: Path) -> None:
    config_path, _ = _config(tmp_path)
    with patch.object(prepare, "run_prepare_run", return_value=({"status": "prepared"}, 0)) as run:
        output = io.StringIO()
        with redirect_stdout(output):
            code = inkar_bulk_cli.main(["prepare-run", "--config", str(config_path), "--run-id", "scheduled-1"])
    assert code == 0
    assert json.loads(output.getvalue()) == {"status": "prepared"}
    run.assert_called_once_with(str(config_path), "scheduled-1")


def test_prepare_run_stages_real_zip_csv_and_carries_combined_options(tmp_path: Path) -> None:
    if importlib.util.find_spec("inflate64") is None:
        raise unittest.SkipTest("The runtime dependency inflate64 is not installed")
    from test_csv_stream import _write_zip64

    config_path, config = _config(tmp_path)
    config.update({
        "zip_member": "inkar_2025.csv",
        "source_id": "INKAR",
        "metadata_rows": [{
            "table_name": "indikator_test",
            "dcatde_politicalgeocodingleveluri": "municipality",
            "dct_catalog_publisher": "INKAR",
            "dcat_ap_id": "indikator_test_municipality_INKAR",
        }],
        "refresh_source_granularities": True,
        "missing_geography": "retain_with_warning",
        "allowed_missing_geography_codes": ["01001000"],
    })
    config_path.write_text(json.dumps(config), encoding="utf-8")
    archive_fixture = tmp_path / "fixture.zip"
    csv_text = (
        "Bereich;ID;Kuerzel;Indikator;Raumbezug;Kennziffer;Name;Zeitbezug;Wert\n"
        "Bereich 1;I-1;K-1;Einwohner;Gemeinden;01001000;Beispielstadt;2024;1,25\n"
        "Bereich 1;I-1;K-1;Einwohner;Landkreise;12000000;Beispiellandkreis;2024;99,0\n"
    )
    _write_zip64(archive_fixture, csv_text.encode("utf-8"))

    def fixture_download(url, destination, **kwargs):
        data = archive_fixture.read_bytes()
        assert len(data) <= kwargs["max_bytes"]
        Path(destination).write_bytes(data)
        return len(data)

    with patch.object(prepare, "download_https_archive", side_effect=fixture_download):
        result, code = prepare.run_prepare_run(config_path, "real-local-fixture")

    assert code == 0 and result["status"] == "prepared", result
    assert result["raw_records"] == 1 and result["target_records"] == 1
    stage_path = Path(str(config["target_stage_path"]).replace("{run_id}", "real-local-fixture"))
    marker = json.loads(_marker_path(stage_path).read_text(encoding="utf-8"))
    payload = json.loads(Path(str(config["combined_config_path"]).replace("{run_id}", "real-local-fixture")).read_text(encoding="utf-8"))
    assert marker["sha256"] == result["target_stage_sha256"]
    assert payload["expected_stage_sha256"] == hashlib.sha256(stage_path.read_bytes()).hexdigest()
    assert payload["metadata_rows"] == config["metadata_rows"]
    assert payload["refresh_source_granularities"] is True
    assert payload["missing_geography"] == "retain_with_warning"
    assert payload["allowed_missing_geography_codes"] == ["01001000"]
