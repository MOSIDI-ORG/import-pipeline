"""Opt-in integration test using only a newly created disposable PostGIS DB."""
from __future__ import annotations

import json
import os
from pathlib import Path
import unittest
import uuid

DSN = os.environ.get('MOSIDI_WFS_TARGET_TEST_DSN')
ROOT = os.environ.get('MOSIDI_WFS_TARGET_TEST_TMP')
ENABLED = bool(DSN and ROOT and os.environ.get('MOSIDI_WFS_TARGET_TEST_DISPOSABLE') == 'yes')


@unittest.skipUnless(ENABLED, 'requires an explicitly disposable local PostGIS test database')
class MunicipalityTargetPostGISTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Load the QGIS GDAL DLLs before psycopg/libpq on the Windows test host.
        from osgeo import ogr  # noqa: F401
        import psycopg
        from psycopg.conninfo import conninfo_to_dict
        from mosidi_importservice.wfs_municipality_target import (
            MunicipalityTargetConfig, apply_municipality_stage, prepare_municipality_stage,
            provision_municipality_registry,
        )
        parsed = conninfo_to_dict(DSN)
        if (parsed.get('host') != '127.0.0.1' or parsed.get('port') != '25436'
                or parsed.get('user') != 'postgres'
                or not parsed.get('dbname', '').startswith('mosidi_wfs_target_it_20261130_')):
            raise RuntimeError('test DSN does not identify the expected disposable local target')
        cls.psycopg = psycopg
        cls.Config = MunicipalityTargetConfig
        cls.apply = staticmethod(apply_municipality_stage)
        cls.prepare = staticmethod(prepare_municipality_stage)
        cls.provision = staticmethod(provision_municipality_registry)
        cls.conn = psycopg.connect(DSN, connect_timeout=10)
        with cls.conn.cursor() as cur:
            cur.execute("SELECT current_database(),host(inet_server_addr()),inet_server_port(),"
                        "current_user,current_setting('cluster_name')")
            if cur.fetchone() != (parsed['dbname'], '127.0.0.1', 25436, 'postgres',
                                  'mosidi-test-home-wfs-target'):
                raise RuntimeError('connected database is not the expected test cluster')
            cur.execute("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                        "WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f')")
            if cur.fetchone() != (0,):
                raise RuntimeError('disposable test database is not empty')
            cur.execute('CREATE EXTENSION postgis')
            cur.execute('CREATE TABLE public."Gemeindeebene" ('
                        'id integer PRIMARY KEY,ags varchar(8),ars varchar(12),gen varchar(60),'
                        'gf integer,geom public.geometry(MultiPolygon,4326),protected text)')
            cur.execute('INSERT INTO public."Gemeindeebene"(id,ags,ars,gen,gf,geom,protected) VALUES '
                        "(1,'12072053','120725204053','Dahme/Mark',4,"
                        "public.ST_Multi(public.ST_GeomFromText('POLYGON((13 52,13.01 52,13.01 52.01,13 52.01,13 52))',4326)),'keep-a'),"
                        "(2,'12072055','120725204055','Dahmetal',4,"
                        "public.ST_Multi(public.ST_GeomFromText('POLYGON((13.3 52,13.31 52,13.31 52.01,13.3 52.01,13.3 52))',4326)),'keep-b'),"
                        "(3,'12072053','120725204053','Dahme/Mark',2,"
                        "public.ST_Multi(public.ST_GeomFromText('POLYGON((13.5 52,13.51 52,13.51 52.01,13.5 52.01,13.5 52))',4326)),'other-gf'),"
                        "(4,'13000001','130000000001','Other',4,"
                        "public.ST_Multi(public.ST_GeomFromText('POLYGON((13.6 52,13.61 52,13.61 52.01,13.6 52.01,13.6 52))',4326)),'foreign')")
        cls.conn.commit()
        root = Path(ROOT).resolve(strict=True)
        cls.temp = root / ('wfs-municipality-' + uuid.uuid4().hex)
        cls.temp.mkdir()
        if cls.temp.resolve().parent != root:
            raise RuntimeError('temporary test path escaped its owner root')
        cls.stage_files = []

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, 'conn'):
            cls.conn.close()
        if hasattr(cls, 'temp'):
            for path in cls.stage_files:
                if path.parent != cls.temp or path.is_symlink():
                    raise RuntimeError('unexpected test artifact path')
                path.unlink(missing_ok=True)
            cls.temp.rmdir()

    @staticmethod
    def guard():
        pass  # The surrounding controller guards the disposable local cluster.

    @staticmethod
    def polygon(x):
        return {'type': 'Polygon', 'coordinates': [[[x, 52], [x + .01, 52],
                                                    [x + .01, 52.01], [x, 52.01], [x, 52]]]}

    def stage(self, name, pairs, config):
        from mosidi_importservice.engine import Record
        from mosidi_importservice.staging import stage_records
        records = []
        for ags, ars, name_value, x in pairs:
            records.append(Record(json.dumps([ags], separators=(',', ':')),
                                  {'properties': {'ags': ags, 'ars': ars, 'gem_name': name_value},
                                   'geometry': self.polygon(x)}))
        path = self.temp / (name + '.jsonl.gz')
        self.stage_files.extend([path, path.with_name(path.name + '.complete.json')])
        stage_records(records, path, self.guard, finalize=lambda: None)
        return self.prepare(path, config, self.guard)

    def fingerprint(self):
        with self.conn.cursor() as cur:
            cur.execute('SELECT id,ags,ars,gen,gf,protected,encode(public.ST_AsEWKB(geom),\'hex\') '
                        'FROM public."Gemeindeebene" ORDER BY id')
            target = cur.fetchall()
            cur.execute("SELECT ags,source_id,encode(public.ST_AsEWKB(last_geom),'hex') "
                        'FROM mosidi_wfs_municipality.geometry_owner ORDER BY ags')
            owners = cur.fetchall()
            cur.execute('SELECT ags,source_id,operation,before_sha256,after_sha256,stage_sha256 '
                        'FROM mosidi_wfs_municipality.geometry_history ORDER BY history_id')
            history = cur.fetchall()
        self.conn.rollback()
        return target, owners, history

    def test_apply_protects_shared_rows_and_rolls_back(self):
        from unittest.mock import patch
        from mosidi_importservice.wfs_municipality_identity import MunicipalityIdentityError
        from mosidi_importservice.wfs_municipality_target import MunicipalityTargetError, _features
        strict = self.Config('geometry-only:test', '12')
        adopt = self.Config('geometry-only:test', '12', allow_initial_replace=True)
        other = self.Config('geometry-only:other', '12', allow_initial_replace=True)
        a = ('12072053', '120725204053', 'Dahme/Mark', 13.0)
        b = ('12072055', '120725204055', 'Dahmetal', 13.2)
        stage = self.stage('initial', [a, b], strict)
        self.provision(self.conn, self.guard)
        with self.assertRaises(MunicipalityTargetError):
            self.provision(self.conn, self.guard)
        before = self.fingerprint()
        with self.assertRaises(MunicipalityTargetError):
            self.apply(self.conn, strict, stage, self.guard)
        self.assertEqual(self.fingerprint(), before)

        result = self.apply(self.conn, adopt, stage, self.guard)
        self.assertEqual((result['targets_matched'], result['geometries_changed'],
                          result['geometries_unchanged'], result['ownership_claimed'],
                          result['history_rows'], result['geometries_deleted']), (2, 1, 1, 2, 2, 0))
        after = self.fingerprint()
        self.assertEqual([row[:-1] for row in after[0]], [row[:-1] for row in before[0]])
        self.assertEqual(after[0][2:], before[0][2:])
        self.assertEqual(len(after[1]), 2)
        self.assertEqual(len(after[2]), 2)
        repeat = self.apply(self.conn, strict, stage, self.guard)
        self.assertEqual((repeat['geometries_changed'], repeat['geometries_unchanged'],
                          repeat['history_rows'], repeat['geometries_deleted']), (0, 2, 0, 0))
        self.assertEqual(self.fingerprint(), after)

        partial = self.stage('partial', [a], strict)
        self.assertEqual(self.apply(self.conn, strict, partial, self.guard)['owned_geometries_retained_absent'], 1)
        self.assertEqual(self.fingerprint(), after)
        other_stage = self.stage('other', [b], other)
        with self.assertRaises(MunicipalityTargetError):
            self.apply(self.conn, other, other_stage, self.guard)
        self.assertEqual(self.fingerprint(), after)

        changed = self.stage('changed', [(*a[:3], 13.04), (*b[:3], 13.24)], strict)
        validated = _features(changed, strict)
        calls = 0
        def fail_after_first_write():
            nonlocal calls
            calls += 1
            if calls == 5:
                raise RuntimeError('synthetic resource stop')
        with patch('mosidi_importservice.wfs_municipality_target._fresh_features', return_value=validated):
            with self.assertRaisesRegex(RuntimeError, 'synthetic resource stop'):
                self.apply(self.conn, strict, changed, fail_after_first_write)
        self.assertEqual(self.fingerprint(), after)

        wrong_name = self.stage('wrong-name', [(a[0], a[1], 'Andere Gemeinde', a[3])], strict)
        with self.assertRaises(MunicipalityIdentityError):
            self.apply(self.conn, strict, wrong_name, self.guard)
        self.assertEqual(self.fingerprint(), after)

        missing = self.stage('missing', [('12072057', '120725204057', 'Fehlend', 13.8)], strict)
        with self.assertRaises(MunicipalityTargetError):
            self.apply(self.conn, strict, missing, self.guard)
        self.assertEqual(self.fingerprint(), after)

        with self.conn.cursor() as cur:
            cur.execute('INSERT INTO public."Gemeindeebene"(id,ags,ars,gen,gf,geom,protected) '
                        'SELECT 5,ags,ars,gen,gf,geom,protected FROM public."Gemeindeebene" WHERE id=1')
        self.conn.commit()
        duplicate = self.fingerprint()
        with self.assertRaises(MunicipalityTargetError):
            self.apply(self.conn, strict, stage, self.guard)
        self.assertEqual(self.fingerprint(), duplicate)
        with self.conn.cursor() as cur:
            cur.execute('DELETE FROM public."Gemeindeebene" WHERE id=5')
        self.conn.commit()
        self.assertEqual(self.fingerprint(), after)

        invalid = dict(validated)
        invalid[a[0]] = {**invalid[a[0]], 'geometry': json.dumps({
            'type': 'Polygon', 'coordinates': [[[13, 52], [13.1, 52.1],
                [13, 52.1], [13.1, 52], [13, 52]]]})}
        with patch('mosidi_importservice.wfs_municipality_target._fresh_features', return_value=invalid):
            with self.assertRaises(MunicipalityTargetError):
                self.apply(self.conn, strict, changed, self.guard)
        self.assertEqual(self.fingerprint(), after)

        with self.conn.cursor() as cur:
            cur.execute('ALTER TABLE mosidi_wfs_municipality.geometry_owner ADD COLUMN unrelated integer')
        self.conn.commit()
        with self.assertRaises(MunicipalityTargetError):
            self.apply(self.conn, strict, stage, self.guard)
        with self.conn.cursor() as cur:
            cur.execute('ALTER TABLE mosidi_wfs_municipality.geometry_owner DROP COLUMN unrelated')
        self.conn.commit()
        self.assertEqual(self.fingerprint(), after)

        # A topologically identical external rewrite must still be detected.
        with self.conn.cursor() as cur:
            cur.execute('UPDATE public."Gemeindeebene" SET geom=public.ST_Reverse(geom) '
                        "WHERE ags='12072055' AND gf=4")
            cur.execute('SELECT public.ST_Equals(t.geom,o.last_geom), '
                        'public.ST_AsEWKB(t.geom) <> public.ST_AsEWKB(o.last_geom) '
                        'FROM public."Gemeindeebene" t JOIN mosidi_wfs_municipality.geometry_owner o '
                        "ON t.ags=o.ags WHERE t.ags='12072055' AND t.gf=4")
            self.assertEqual(cur.fetchone(), (True, True))
        self.conn.commit()
        reordered = self.fingerprint()
        with self.assertRaises(MunicipalityTargetError):
            self.apply(self.conn, strict, stage, self.guard)
        self.assertEqual(self.fingerprint(), reordered)
        with self.conn.cursor() as cur:
            cur.execute('UPDATE public."Gemeindeebene" t SET geom=o.last_geom '
                        'FROM mosidi_wfs_municipality.geometry_owner o '
                        "WHERE t.ags=o.ags AND t.ags='12072055' AND t.gf=4")
        self.conn.commit()
        self.assertEqual(self.fingerprint(), after)

        with self.conn.cursor() as cur:
            cur.execute('UPDATE public."Gemeindeebene" SET geom=public.ST_Multi('
                        "public.ST_GeomFromText('POLYGON((13.7 52,13.71 52,13.71 52.01,13.7 52.01,13.7 52))',4326)) "
                        "WHERE ags='12072055' AND gf=4")
        self.conn.commit()
        external_change = self.fingerprint()
        with self.assertRaises(MunicipalityTargetError):
            self.apply(self.conn, strict, stage, self.guard)
        self.assertEqual(self.fingerprint(), external_change)
