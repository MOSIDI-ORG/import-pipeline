from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
import json
import unittest
from unittest.mock import patch

from mosidi_importservice.engine import Record
from mosidi_importservice.geometry_validation import GeometryReport
from mosidi_importservice.wfs_municipality_target import (
    MunicipalityTargetConfig, MunicipalityTargetError, _features, _fresh_features,
    _require_idle, apply_municipality_stage, prepare_municipality_stage,
)
from mosidi_importservice.wfs_preparation import PreparedWFSGeometryOnly


def prepared(ags='12072053', *, name='Dahme/Mark', source='geometry-only:test', exceptions=()):
    props = {'ags': ags, 'ars': '120725204053', 'gem_name': name}
    feature = Record(json.dumps([ags], separators=(',', ':')),
                     {'properties': props, 'geometry': {'type': 'Polygon', 'coordinates': []}})
    return PreparedWFSGeometryOnly((feature,), GeometryReport(records_read=1, valid=1, complete=True),
                                   ('ags',), source, 'D:/stage.jsonl.gz', 'a' * 64, 1, 100, False,
                                   tuple(exceptions))


class MunicipalityTargetTests(unittest.TestCase):
    def setUp(self):
        self.config = MunicipalityTargetConfig('geometry-only:test', '12')

    def test_source_features_must_be_unique_and_within_explicit_scope(self):
        self.assertEqual(list(_features(prepared(), self.config)), ['12072053'])
        for stage in (prepared('13072053'), prepared(source='geometry-only:other')):
            with self.subTest(stage=stage), self.assertRaises(MunicipalityTargetError):
                _features(stage, self.config)
        one = prepared()
        duplicate = PreparedWFSGeometryOnly(one.features * 2,
            GeometryReport(records_read=2, valid=2, complete=True), ('ags',), one.source_id,
            one.stage_path, one.stage_sha256, 2, one.stage_compressed_bytes, False)
        with self.assertRaises(MunicipalityTargetError):
            _features(duplicate, self.config)

    def test_changed_preparation_is_rejected_against_the_reread_stage(self):
        original = prepared()
        with patch('mosidi_importservice.wfs_municipality_target.prepare_municipality_stage',
                   return_value=prepared(name='Changed')):
            with self.assertRaises(MunicipalityTargetError):
                _fresh_features(original, self.config, lambda: None)

    def test_explicit_stage_exception_is_reauthorized_on_target_reread(self):
        exception = {"code": "known_wfs_feature_number_returned_mismatch",
                     "format": "GML", "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs",
                     "type_name": "app:gem", "field": "numberReturned", "reported": 0,
                     "parsed": 1, "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
        original = prepared(exceptions=(exception,))
        with patch('mosidi_importservice.wfs_municipality_target.prepare_municipality_stage',
                   return_value=original) as reread:
            self.assertEqual(list(_fresh_features(original, self.config, lambda: None)), ['12072053'])
        self.assertTrue(reread.call_args.kwargs['allow_wfs_metadata_exceptions'])
        with patch('mosidi_importservice.wfs_municipality_target.prepare_municipality_stage',
                   return_value=prepared(exceptions=())):
            with self.assertRaises(MunicipalityTargetError):
                _fresh_features(original, self.config, lambda: None)

    def test_active_outer_transaction_or_autocommit_is_refused(self):
        idle = SimpleNamespace(autocommit=False, info=SimpleNamespace(transaction_status=0))
        _require_idle(idle)
        for conn in (SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=0)),
                     SimpleNamespace(autocommit=False, info=SimpleNamespace(transaction_status=2)),
                     SimpleNamespace(autocommit=False)):
            with self.subTest(connection=conn), self.assertRaises(MunicipalityTargetError):
                _require_idle(conn)

    def test_guard_and_valid_config_are_checked_before_database_access(self):
        class NoDatabase:
            autocommit = False
            info = SimpleNamespace(transaction_status=0)
            def transaction(self):
                raise AssertionError('database should not be touched')
        with self.assertRaises(MunicipalityTargetError):
            apply_municipality_stage(NoDatabase(), self.config, prepared(), None)
        with self.assertRaises(MunicipalityTargetError):
            apply_municipality_stage(NoDatabase(), MunicipalityTargetConfig('geometry-only:test', '', True),
                                     prepared(), lambda: None)
        with self.assertRaises(MunicipalityTargetError):
            prepare_municipality_stage(Path('relative'), self.config, lambda: None)


if __name__ == '__main__':
    unittest.main()
