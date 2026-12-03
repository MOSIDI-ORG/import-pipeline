"""Controlled WFS municipality geometry updates for the supplied MOSIDI model.

This library is not wired into the production CLI. The caller must supply a
resource guard covering the database server, and must explicitly select an
initial-ownership policy before changing an unowned existing geometry.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from typing import Any

from .engine import ImportFailure
from .wfs_municipality_identity import validate_municipality_identity
from .wfs_preparation import PreparedWFSGeometryOnly, prepare_wfs_geometry_only

_SCHEMA = 'mosidi_wfs_municipality'
_MARKER = f'{_SCHEMA}.registry_marker'
_OWNER = f'{_SCHEMA}.geometry_owner'
_HISTORY = f'{_SCHEMA}.geometry_history'
_TARGET = 'public."Gemeindeebene"'
_PROTOCOL = 'mosidi-wfs-municipality-v1'
_SOURCE = re.compile(r'geometry-only:[A-Za-z0-9][A-Za-z0-9._-]{0,179}\Z')
_PREFIX = re.compile(r'[0-9]{2,8}\Z')
_SHA = re.compile(r'[0-9a-f]{64}\Z')


class MunicipalityTargetError(ImportFailure):
    """The target geometry operation was not safe to complete."""


@dataclass(frozen=True)
class MunicipalityTargetConfig:
    source_id: str
    allowed_ags_prefix: str
    allow_initial_replace: bool = False
    max_features: int = 5_000

    def validate(self) -> None:
        if (not isinstance(self.source_id, str) or not _SOURCE.fullmatch(self.source_id)
                or not isinstance(self.allowed_ags_prefix, str)
                or not _PREFIX.fullmatch(self.allowed_ags_prefix)
                or type(self.allow_initial_replace) is not bool
                or isinstance(self.max_features, bool) or not isinstance(self.max_features, int)
                or not 1 <= self.max_features <= 5_000):
            raise MunicipalityTargetError('Invalid municipality target configuration')


def _require_guard(guard: Callable[[], None]) -> None:
    if not callable(guard):
        raise MunicipalityTargetError('An active database-server resource guard is required')


def _require_idle(connection: Any) -> None:
    if getattr(connection, 'autocommit', False):
        raise MunicipalityTargetError('Autocommit is not supported')
    info = getattr(connection, 'info', None)
    status = getattr(info, 'transaction_status', None) if info is not None else None
    if status is not None:
        name = getattr(status, 'name', None)
        if name == 'IDLE' or (name is None and status == 0):
            return
    else:
        getter = getattr(connection, 'get_transaction_status', None)
        if callable(getter) and getter() == 0:
            return
    raise MunicipalityTargetError('An idle connection without an outer transaction is required')


def prepare_municipality_stage(
    stage: Path, config: MunicipalityTargetConfig, guard: Callable[[], None], *,
    allow_wfs_metadata_exceptions: bool = False,
) -> PreparedWFSGeometryOnly:
    config.validate()
    _require_guard(guard)
    if not isinstance(stage, Path) or not stage.is_absolute():
        raise MunicipalityTargetError('An absolute completed WFS stage is required')
    marker = stage.with_name(stage.name + '.complete.json')
    if (not stage.is_file() or stage.is_symlink() or not marker.is_file() or marker.is_symlink()):
        raise MunicipalityTargetError('The completed WFS stage must consist of regular files')
    guard()
    return prepare_wfs_geometry_only(stage, source_id=config.source_id, key_fields=('ags',),
                                     guard=guard, max_features=config.max_features,
                                     max_feature_bytes=64 * 1024 * 1024,
                                     allow_wfs_metadata_exceptions=allow_wfs_metadata_exceptions)


def _features(prepared: PreparedWFSGeometryOnly, config: MunicipalityTargetConfig) -> dict[str, dict[str, Any]]:
    if (not isinstance(prepared, PreparedWFSGeometryOnly) or prepared.source_id != config.source_id
            or prepared.scope_complete is not False or prepared.key_fields != ('ags',)
            or not prepared.geometry.complete or prepared.geometry.records_read != prepared.stage_records
            or prepared.geometry.valid + prepared.geometry.repaired != prepared.stage_records
            or len(prepared.features) != prepared.stage_records or not 0 < prepared.stage_records <= config.max_features
            or not isinstance(prepared.stage_sha256, str) or not _SHA.fullmatch(prepared.stage_sha256)):
        raise MunicipalityTargetError('The prepared WFS observation set is inconsistent')
    features = {}
    for record in prepared.features:
        value = record.value
        properties = value.get('properties') if isinstance(value, Mapping) else None
        geometry = value.get('geometry') if isinstance(value, Mapping) else None
        ags = properties.get('ags') if isinstance(properties, Mapping) else None
        if (not isinstance(ags, str) or re.fullmatch(r'[0-9]{8}', ags) is None
                or not ags.startswith(config.allowed_ags_prefix) or ags in features
                or record.key != json.dumps([ags], ensure_ascii=False, separators=(',', ':'))
                or not isinstance(geometry, Mapping) or geometry.get('type') not in ('Polygon', 'MultiPolygon')):
            raise MunicipalityTargetError('A WFS observation has an invalid or duplicate key or polygon')
        features[ags] = {'properties': dict(properties),
                         'geometry': json.dumps(geometry, ensure_ascii=False,
                                                separators=(',', ':'), allow_nan=False)}
    return features


def _fresh_features(prepared: PreparedWFSGeometryOnly, config: MunicipalityTargetConfig,
                    guard: Callable[[], None]) -> dict[str, dict[str, Any]]:
    if not isinstance(prepared, PreparedWFSGeometryOnly) or not isinstance(prepared.stage_path, str):
        raise MunicipalityTargetError('The verified WFS stage path is unavailable')
    before = _features(prepared, config)
    fresh = prepare_municipality_stage(
        Path(prepared.stage_path), config, guard,
        allow_wfs_metadata_exceptions=bool(prepared.wfs_metadata_exceptions))
    after = _features(fresh, config)
    if (fresh.stage_sha256 != prepared.stage_sha256 or fresh.stage_records != prepared.stage_records
            or fresh.source_id != prepared.source_id or before != after
            or fresh.wfs_metadata_exceptions != prepared.wfs_metadata_exceptions):
        raise MunicipalityTargetError('The prepared data no longer matches the completed WFS stage')
    return after


def _plain_table(cur: Any, schema: str, table: str) -> None:
    cur.execute(
        'SELECT c.relkind,c.relrowsecurity,c.relforcerowsecurity, '
        'EXISTS(SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal), '
        "EXISTS(SELECT 1 FROM pg_rewrite r WHERE r.ev_class=c.oid AND r.rulename<>'_RETURN'), "
        'EXISTS(SELECT 1 FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid) '
        'FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace '
        'WHERE n.nspname=%s AND c.relname=%s', (schema, table),
    )
    row = cur.fetchone()
    if row is None or row[0] != 'r' or any(row[1:]):
        raise MunicipalityTargetError('A target or registry table has unsupported behavior')


def _check_target(cur: Any) -> None:
    _plain_table(cur, 'public', 'Gemeindeebene')
    cur.execute(
        'SELECT column_name,data_type,character_maximum_length FROM information_schema.columns '
        "WHERE table_schema='public' AND table_name='Gemeindeebene' "
        "AND column_name IN ('ags','ars','gen','gf','geom')"
    )
    columns = set(cur.fetchall())
    expected = {('ags', 'character varying', 8), ('ars', 'character varying', 12),
                ('gen', 'character varying', 60), ('gf', 'integer', None), ('geom', 'USER-DEFINED', None)}
    if columns != expected:
        raise MunicipalityTargetError('The municipality target columns differ from the supplied model')
    cur.execute(
        'SELECT type,srid FROM public.geometry_columns '
        "WHERE f_table_schema='public' AND f_table_name='Gemeindeebene' AND f_geometry_column='geom'"
    )
    if cur.fetchone() != ('MULTIPOLYGON', 4326):
        raise MunicipalityTargetError('The municipality target geometry type or CRS differs')


def _columns(cur: Any, table: str) -> list[tuple[Any, ...]]:
    cur.execute(
        'SELECT column_name,data_type,is_nullable,is_identity,character_maximum_length '
        'FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position',
        (_SCHEMA, table),
    )
    return list(cur.fetchall())


def _check_registry(cur: Any) -> None:
    # Serialize registry changes and prevent DDL between validation and use.
    cur.execute(f'LOCK TABLE {_MARKER},{_OWNER},{_HISTORY} IN SHARE ROW EXCLUSIVE MODE')
    for table in ('registry_marker', 'geometry_owner', 'geometry_history'):
        _plain_table(cur, _SCHEMA, table)
    expected = {
        'registry_marker': [('singleton', 'boolean', 'NO', 'NO', None),
                            ('protocol', 'text', 'NO', 'NO', None),
                            ('target_name', 'text', 'NO', 'NO', None)],
        'geometry_owner': [('ags', 'character varying', 'NO', 'NO', 8),
                           ('source_id', 'text', 'NO', 'NO', None),
                           ('last_geom', 'USER-DEFINED', 'NO', 'NO', None)],
        'geometry_history': [('history_id', 'bigint', 'NO', 'YES', None),
                             ('ags', 'character varying', 'NO', 'NO', 8),
                             ('source_id', 'text', 'NO', 'NO', None),
                             ('operation', 'text', 'NO', 'NO', None),
                             ('before_sha256', 'text', 'NO', 'NO', None),
                             ('after_sha256', 'text', 'NO', 'NO', None),
                             ('stage_sha256', 'text', 'NO', 'NO', None),
                             ('occurred_at', 'timestamp with time zone', 'NO', 'NO', None)],
    }
    if any(_columns(cur, table) != expected[table] for table in expected):
        raise MunicipalityTargetError('The municipality registry table layout is incompatible')
    cur.execute(
        'SELECT c.relname,con.contype,lower(pg_get_constraintdef(con.oid)) '
        'FROM pg_constraint con JOIN pg_class c ON c.oid=con.conrelid '
        'JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=%s '
        "AND c.relname = ANY(%s) AND con.contype IN ('p','c')",
        (_SCHEMA, list(expected)),
    )
    constraints: dict[str, list[tuple[str, str]]] = {name: [] for name in expected}
    for table, kind, definition in cur.fetchall():
        constraints[table].append((kind, definition))
    for table, primary in (('registry_marker', 'primary key (singleton)'),
                           ('geometry_owner', 'primary key (ags)'),
                           ('geometry_history', 'primary key (history_id)')):
        if [(kind, definition) for kind, definition in constraints[table] if kind == 'p'] != [('p', primary)]:
            raise MunicipalityTargetError('The municipality registry primary key is incompatible')
    owner_checks = ' '.join(text for kind, text in constraints['geometry_owner'] if kind == 'c')
    history_checks = ' '.join(text for kind, text in constraints['geometry_history'] if kind == 'c')
    marker_checks = ' '.join(text for kind, text in constraints['registry_marker'] if kind == 'c')
    if ('st_isvalid' not in owner_checks or 'ags' not in owner_checks
            or not all(value in history_checks for value in ('operation', 'claim', 'change'))
            or 'singleton' not in marker_checks):
        raise MunicipalityTargetError('The municipality registry constraints are incomplete')
    cur.execute(
        'SELECT type,srid FROM public.geometry_columns '
        'WHERE f_table_schema=%s AND f_table_name=%s AND f_geometry_column=%s',
        (_SCHEMA, 'geometry_owner', 'last_geom'),
    )
    if cur.fetchone() != ('MULTIPOLYGON', 4326):
        raise MunicipalityTargetError('The registry geometry type or CRS differs')
    cur.execute(f'SELECT protocol,target_name FROM {_MARKER} WHERE singleton=true FOR UPDATE')
    if cur.fetchone() != (_PROTOCOL, _TARGET):
        raise MunicipalityTargetError('The municipality registry marker differs')


def provision_municipality_registry(connection: Any, guard: Callable[[], None]) -> None:
    """Create a new, dedicated registry; never adopt an existing schema."""
    _require_guard(guard)
    _require_idle(connection)
    guard()
    with connection.transaction():
        with connection.cursor() as cur:
            cur.execute(f'LOCK TABLE {_TARGET} IN SHARE ROW EXCLUSIVE MODE')
            _check_target(cur)
            cur.execute('SELECT 1 FROM pg_namespace WHERE nspname=%s', (_SCHEMA,))
            if cur.fetchone() is not None:
                raise MunicipalityTargetError('The municipality registry schema already exists')
            cur.execute(f'CREATE SCHEMA {_SCHEMA}')
            cur.execute(f'CREATE TABLE {_MARKER} (singleton boolean PRIMARY KEY CHECK(singleton), '
                        'protocol text NOT NULL,target_name text NOT NULL)')
            cur.execute(f'INSERT INTO {_MARKER} VALUES (true,%s,%s)', (_PROTOCOL, _TARGET))
            cur.execute(f'CREATE TABLE {_OWNER} (ags varchar(8) PRIMARY KEY CHECK(ags ~ \'^[0-9]{{8}}$\'), '
                        'source_id text NOT NULL,last_geom public.geometry(MultiPolygon,4326) NOT NULL '
                        'CHECK(public.ST_IsValid(last_geom)))')
            cur.execute(f'CREATE TABLE {_HISTORY} (history_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, '
                        "ags varchar(8) NOT NULL,source_id text NOT NULL,operation text NOT NULL CHECK(operation IN ('claim','change')), "
                        'before_sha256 text NOT NULL,after_sha256 text NOT NULL,stage_sha256 text NOT NULL, '
                        'occurred_at timestamptz NOT NULL DEFAULT now())')
            _check_registry(cur)
            guard()


def _sha_wkb(value: Any) -> str:
    try:
        return hashlib.sha256(bytes(value)).hexdigest()
    except (TypeError, ValueError):
        raise MunicipalityTargetError('The target geometry cannot be fingerprinted') from None


def apply_municipality_stage(
    connection: Any, config: MunicipalityTargetConfig, prepared: PreparedWFSGeometryOnly,
    guard: Callable[[], None],
) -> dict[str, Any]:
    """Update existing matching geometry rows transactionally; never delete rows.

    The guard must continuously cover the database server's data/WAL storage as
    well as local stage storage. A guard for only the client is insufficient.
    An exception while committing can leave the outcome unknown; the caller must
    inspect the database and registry before retrying.
    """
    config.validate()
    _require_guard(guard)
    _require_idle(connection)
    features = _fresh_features(prepared, config, guard)
    _require_idle(connection)
    counts = {'stage_features': len(features), 'targets_matched': 0, 'geometries_changed': 0,
              'geometries_unchanged': 0, 'ownership_claimed': 0, 'history_rows': 0,
              'unowned_unchanged_not_claimed': 0, 'geometries_deleted': 0,
              'owned_geometries_retained_absent': 0,
              'source_scope_complete': False}
    guard()
    with connection.transaction():
        with connection.cursor() as cur:
            cur.execute(f'LOCK TABLE {_TARGET} IN SHARE ROW EXCLUSIVE MODE')
            _check_target(cur)
            _check_registry(cur)
            codes = sorted(features)
            cur.execute(
                f'SELECT ctid::text,ags,gf,public.ST_AsEWKB(geom),public.ST_IsValid(geom), '
                f'public.ST_SRID(geom),public.ST_NDims(geom),public.ST_IsEmpty(geom),ars,gen '
                f'FROM {_TARGET} WHERE gf=4 AND ags=ANY(%s::varchar[]) ORDER BY ags,ctid FOR UPDATE',
                (codes,),
            )
            by_ags = {}
            for row in cur.fetchall():
                if row[1] not in features or row[1] in by_ags or row[2] != 4:
                    raise MunicipalityTargetError('A target municipality has duplicate or unexpected land rows')
                if row[3] is None or row[4] is not True or row[5] != 4326 or row[6] != 2 or row[7] is not False:
                    raise MunicipalityTargetError('An existing target geometry is invalid, empty or incompatible')
                validate_municipality_identity(features[row[1]]['properties'],
                    {'ags': row[1], 'gf': row[2], 'ars': row[8], 'gen': row[9]},
                    allowed_ags_prefix=config.allowed_ags_prefix)
                by_ags[row[1]] = row
            if set(by_ags) != set(codes):
                raise MunicipalityTargetError('A WFS municipality has no unique existing target land row')
            counts['targets_matched'] = len(by_ags)
            cur.execute(f'SELECT count(*) FROM {_OWNER} WHERE source_id=%s AND NOT (ags=ANY(%s::varchar[]))',
                        (config.source_id, codes))
            retained = cur.fetchone()
            if not retained or isinstance(retained[0], bool) or not isinstance(retained[0], int) or retained[0] < 0:
                raise MunicipalityTargetError('The retained geometry count is invalid')
            counts['owned_geometries_retained_absent'] = retained[0]
            planned = []
            for ags in codes:
                guard()
                row = by_ags[ags]
                geom = features[ags]['geometry']
                cur.execute(f'SELECT source_id,public.ST_AsEWKB(last_geom) FROM {_OWNER} WHERE ags=%s FOR UPDATE', (ags,))
                owner = cur.fetchone()
                if owner is not None:
                    if owner[0] != config.source_id:
                        raise MunicipalityTargetError('A target municipality is assigned to another source')
                    # Check the stored representation, not just topological equality:
                    # a different writer may reorder vertices without changing the area.
                    if bytes(row[3]) != bytes(owner[1]):
                        raise MunicipalityTargetError('A managed target geometry changed outside the importer')
                cur.execute(
                    'SELECT public.ST_IsValid(g),public.ST_IsEmpty(g),public.ST_SRID(g),'
                    'public.ST_NDims(g),public.ST_GeometryType(g) FROM '
                    '(SELECT public.ST_Multi(public.ST_SetSRID(public.ST_GeomFromGeoJSON(%s),4326)) g) candidate',
                    (geom,),
                )
                if cur.fetchone() != (True, False, 4326, 2, 'ST_MultiPolygon'):
                    raise MunicipalityTargetError('A candidate geometry is invalid, empty or incompatible in PostGIS')
                cur.execute('SELECT public.ST_Equals(public.ST_GeomFromEWKB(%s),'
                            'public.ST_Multi(public.ST_SetSRID(public.ST_GeomFromGeoJSON(%s),4326)))',
                            (row[3], geom))
                comparison = cur.fetchone()
                if comparison not in ((True,), (False,)):
                    raise MunicipalityTargetError('The geometry comparison was indeterminate')
                equal = comparison[0]
                if owner is None and not equal and not config.allow_initial_replace:
                    raise MunicipalityTargetError('Initial replacement of an unowned geometry is not enabled')
                planned.append((ags, row, geom, owner, equal))
            for ags, row, geom, owner, equal in planned:
                guard()
                if owner is None and equal and not config.allow_initial_replace:
                    counts['geometries_unchanged'] += 1
                    counts['unowned_unchanged_not_claimed'] += 1
                    continue
                if not equal:
                    cur.execute(f'UPDATE {_TARGET} SET geom=public.ST_Multi(public.ST_SetSRID('
                                'public.ST_GeomFromGeoJSON(%s),4326)) '
                                'WHERE ctid=%s::tid AND ags=%s AND gf=4 '
                                'AND geom IS NOT DISTINCT FROM public.ST_GeomFromEWKB(%s) '
                                'RETURNING public.ST_AsEWKB(geom)', (geom, row[0], ags, row[3]))
                    updated = cur.fetchall()
                    if len(updated) != 1 or len(updated[0]) != 1:
                        raise MunicipalityTargetError('The target geometry update was not singular')
                    after = updated[0][0]
                    counts['geometries_changed'] += 1
                else:
                    after = row[3]
                    counts['geometries_unchanged'] += 1
                if owner is None:
                    cur.execute(f'INSERT INTO {_OWNER}(ags,source_id,last_geom) '
                                'VALUES(%s,%s,public.ST_GeomFromEWKB(%s))', (ags, config.source_id, after))
                    counts['ownership_claimed'] += 1
                elif not equal:
                    cur.execute(f'UPDATE {_OWNER} SET last_geom=public.ST_GeomFromEWKB(%s) '
                                'WHERE ags=%s AND source_id=%s', (after, ags, config.source_id))
                    if cur.rowcount != 1:
                        raise MunicipalityTargetError('The geometry ownership row changed during update')
                if owner is None or not equal:
                    operation = 'claim' if owner is None else 'change'
                    cur.execute(f'INSERT INTO {_HISTORY}(ags,source_id,operation,before_sha256,after_sha256,stage_sha256) '
                                'VALUES(%s,%s,%s,%s,%s,%s)',
                                (ags, config.source_id, operation, _sha_wkb(row[3]), _sha_wkb(after), prepared.stage_sha256))
                    counts['history_rows'] += 1
            guard()
    return counts
