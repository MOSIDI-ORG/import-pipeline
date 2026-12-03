import unittest
from contextlib import redirect_stdout
from contextlib import nullcontext
from io import StringIO
import json
from pathlib import Path
from types import SimpleNamespace
import uuid
from unittest.mock import Mock, patch
from mosidi_importservice.wfs_target_compare import compare_prepared
from mosidi_importservice.engine import Record
from mosidi_importservice.geometry_validation import GeometryReport
from mosidi_importservice.wfs_preparation import PreparedWFSGeometryOnly
from mosidi_importservice.wfs_cli import main

class Cursor:
    def __init__(self, dbrows, columns=('ags','gf','geom'), area_rows=None):
        self.dbrows=dbrows; self.columns=columns; self.area_rows=area_rows or []; self.calls=[]; self.current=[]
    def __enter__(self): return self
    def __exit__(self,*a): pass
    def execute(self,sql,params=None):
        self.calls.append((sql,params))
        if sql.startswith('SELECT current_database'): self.current=[('db','127.0.0.1',55432,'mosidi-test-1')]
        elif 'information_schema.columns' in sql: self.current=[(c,) for c in self.columns]
        elif 'ST_SymDifference' in sql: self.current=self.area_rows
        elif 'FROM public."Gemeindeebene"' in sql: self.current=self.dbrows
        else: self.current=[]
    def fetchone(self): return self.current[0] if self.current else None
    def fetchall(self): return self.current
class Conn:
    info=SimpleNamespace(dbname='db',host='localhost',port=55432,user='reader')
    def __init__(self, rows, columns=('ags','gf','geom'), area_rows=None):
        self.cur=Cursor(rows,columns,area_rows); self.transaction=nullcontext
    def cursor(self): return self.cur

class CompareTests(unittest.TestCase):
    def prepared(self):
        fs=(Record('["12345678"]',{'properties':{'ags':'12345678'},'geometry':{'type':'Polygon','coordinates':[[[13,52],[13.1,52],[13.1,52.1],[13,52.1],[13,52]]]}}),)
        return PreparedWFSGeometryOnly(fs,GeometryReport(records_read=1,valid=1,complete=True),('ags',),'geometry-only:test','s.gz','a'*64,1,100)
    def run_compare(self, rows):
        c=Conn(rows); out=compare_prepared(c,self.prepared(),guard=lambda:None,database='db',client_host='localhost',port=55432,role='reader',server_address='127.0.0.1',cluster_name='mosidi-test-1')
        self.assertEqual(c.cur.calls[0][0],'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        for sql,_ in c.cur.calls:
            self.assertFalse(any(x in sql.upper() for x in ('UPDATE ','DELETE ','INSERT ','CREATE ','LOCK TABLE','FOR UPDATE')))
        return out
    def row(self,gf=4,null=False,srid=4326,dim=2,empty=False,valid=True,equal=True): return ('12345678',gf,null,srid,dim,empty,valid,equal)
    def test_gf_null_and_non4_are_not_land_match(self):
        for gf in (None,2): self.assertEqual(self.run_compare([self.row(gf=gf)])['items'][0]['presence'],'missing_land_match')
    def test_duplicate_gf4_is_ambiguous(self): self.assertEqual(self.run_compare([self.row(),self.row(equal=False)])['items'][0]['presence'],'ambiguous_land_match')
    def test_empty_null_bad_srid_dimension_validity_gate(self):
        cases=[(self.row(empty=True,equal=None),'empty_geometry'),(self.row(null=True,equal=None),'null_geometry'),(self.row(srid=3857),'wrong_srid'),(self.row(dim=3),'wrong_dimension'),(self.row(valid=False,equal=None),'invalid_geometry')]
        for row,status in cases: self.assertEqual(self.run_compare([row])['items'][0]['geometry'],status)
    def test_same_and_different(self):
        self.assertEqual(self.run_compare([self.row(equal=True)])['items'][0]['geometry'],'same')
        self.assertEqual(self.run_compare([self.row(equal=False)])['items'][0]['geometry'],'different')
    def test_non_test_cluster_rejected_and_schema_gap_is_machine_readable(self):
        c=Conn([])
        with self.assertRaises(Exception):
            compare_prepared(c,self.prepared(),guard=lambda:None,database='db',client_host='localhost',port=55432,role='reader',server_address='127.0.0.1',cluster_name='customer')
        out=compare_prepared(Conn([],columns=('ags','geom')),self.prepared(),guard=lambda:None,database='db',client_host='localhost',port=55432,role='reader',server_address='127.0.0.1',cluster_name='mosidi-test-1')
        self.assertEqual(out['status'],'schema_missing_or_incomplete'); self.assertFalse(out['writes_performed'])

    def test_area_measurement_uses_union_and_an_explicit_crs(self):
        c=Conn([self.row(equal=False)],area_rows=[(100.0,100.0,50.0)])
        out=compare_prepared(c,self.prepared(),guard=lambda:None,database='db',client_host='localhost',
            port=55432,role='reader',server_address='127.0.0.1',cluster_name='mosidi-test-1',area_srid=25833)
        area=out['items'][0]['area_comparison']
        self.assertEqual(area['union_area_m2'],125.0)
        self.assertEqual(area['symmetric_difference_percent'],40.0)
        self.assertEqual(out['area_comparison'],{'srid':25833,'measured':1,'not_comparable':0})
        self.assertEqual(c.cur.calls[0][0],'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        self.assertEqual([params[-2:] for sql,params in c.cur.calls if 'ST_SymDifference' in sql],[(25833,25833)])

    def test_area_measurement_skips_ambiguous_targets_and_rejects_invalid_values(self):
        kwargs=dict(guard=lambda:None,database='db',client_host='localhost',port=55432,role='reader',
                    server_address='127.0.0.1',cluster_name='mosidi-test-1',area_srid=25833)
        c=Conn([self.row(),self.row()]); out=compare_prepared(c,self.prepared(),**kwargs)
        self.assertIsNone(out['items'][0]['area_comparison'])
        self.assertEqual(out['area_comparison']['not_comparable'],1)
        self.assertFalse(any('ST_SymDifference' in sql for sql,_ in c.cur.calls))
        for row in ((0,100,0),(100,100,float('nan')),(100,100,300),(True,100,0)):
            with self.subTest(row=row), self.assertRaises(Exception):
                compare_prepared(Conn([self.row(equal=False)],area_rows=[row]),self.prepared(),**kwargs)

    def test_invalid_area_crs_fails_before_any_query(self):
        for srid in (3857,True,25833.0):
            c=Conn([self.row()])
            with self.subTest(srid=srid), self.assertRaises(Exception):
                compare_prepared(c,self.prepared(),guard=lambda:None,database='db',client_host='localhost',
                    port=55432,role='reader',server_address='127.0.0.1',cluster_name='mosidi-test-1',area_srid=srid)
            self.assertEqual(c.cur.calls,[])

class CompareCLITests(unittest.TestCase):
    def files(self):
        root=Path(__file__).parent; tag=uuid.uuid4().hex
        stage=root/f"_{tag}.stage.gz"; report=root/f"_{tag}.report.json"
        stage.write_bytes(b"stage"); stage.with_name(stage.name+".complete.json").write_text("{}",encoding="utf-8")
        args=["compare-municipality-test","--stage",str(stage),"--source-id","geometry-only:cli-test","--report",str(report),
              "--expected-database","db","--expected-client-host","localhost","--expected-port","55432","--expected-role","reader",
              "--expected-server-address","127.0.0.1","--expected-cluster-name","mosidi-test-local"]
        return stage,report,args
    def cleanup(self,stage,report):
        for p in (report,stage.with_name(stage.name+".complete.json"),stage): p.unlink(missing_ok=True)
    def test_registered_guarded_success_and_safe_report(self):
        stage,report,args=self.files()
        try:
            conn=Mock(); result={"status":"success","table":"public.Gemeindeebene","items":[],"counts":{"unique_land_match":0,"missing_land_match":0,"ambiguous_land_match":0},"source_id":"geometry-only:cli-test","stage_sha256":"a"*64,"stage_records":1,"source_scope_complete":False,"writes_performed":False}
            out=StringIO()
            with patch("mosidi_importservice.wfs_cli._connection",return_value=conn), patch("mosidi_importservice.wfs_cli.CallableGuard") as gf, patch("mosidi_importservice.wfs_cli.prepare_comparison_stage",return_value=Mock()) as prep, patch("mosidi_importservice.wfs_cli.compare_prepared",return_value=result) as compare, redirect_stdout(out): self.assertEqual(main(args),0)
            saved=json.loads(report.read_text(encoding="utf-8")); self.assertEqual(saved["transaction_status"],"read_only_complete"); self.assertFalse(saved["writes_performed"])
            self.assertTrue(gf.called); prep.assert_called_once(); compare.assert_called_once(); conn.close.assert_called_once()
            self.assertEqual(json.loads(out.getvalue())["operation"],"compare-municipality-test")
        finally: self.cleanup(stage,report)

    def test_area_crs_is_forwarded_to_read_only_comparison(self):
        stage,report,args=self.files()
        try:
            conn=Mock(); out=StringIO()
            result={"status":"success","writes_performed":False,"area_comparison":{"srid":25833,"measured":0,"not_comparable":0}}
            with patch("mosidi_importservice.wfs_cli._connection",return_value=conn), patch("mosidi_importservice.wfs_cli.CallableGuard"), patch("mosidi_importservice.wfs_cli.prepare_comparison_stage",return_value=Mock()), patch("mosidi_importservice.wfs_cli.compare_prepared",return_value=result) as compare, redirect_stdout(out):
                self.assertEqual(main(args+['--area-srid','25833']),0)
            self.assertEqual(compare.call_args.kwargs['area_srid'],25833)
            self.assertEqual(json.loads(report.read_text(encoding='utf8'))['area_comparison']['srid'],25833)
        finally: self.cleanup(stage,report)
    def test_guard_failure_prevents_database_connection(self):
        stage,report,args=self.files()
        try:
            with patch("mosidi_importservice.wfs_cli.CallableGuard",side_effect=OSError("guard")), patch("mosidi_importservice.wfs_cli._connection") as conn, redirect_stdout(StringIO()): self.assertEqual(main(args),1)
            conn.assert_not_called(); self.assertEqual(json.loads(report.read_text(encoding="utf-8"))["status"],"error")
        finally: self.cleanup(stage,report)
    def test_close_error_never_claims_success(self):
        stage,report,args=self.files()
        try:
            conn=Mock(); conn.close.side_effect=OSError(); out=StringIO()
            with patch("mosidi_importservice.wfs_cli._connection",return_value=conn), patch("mosidi_importservice.wfs_cli.prepare_comparison_stage",return_value=Mock()), patch("mosidi_importservice.wfs_cli.compare_prepared",return_value={"status":"success","writes_performed":False}), redirect_stdout(out): self.assertEqual(main(args),1)
            self.assertEqual(json.loads(report.read_text(encoding="utf-8"))["status"],"error"); self.assertNotEqual(json.loads(out.getvalue())["status"],"success")
        finally: self.cleanup(stage,report)
    def test_existing_report_is_not_overwritten_and_blocks_connection(self):
        stage,report,args=self.files()
        try:
            report.write_text("protected",encoding="utf-8")
            with patch("mosidi_importservice.wfs_cli._connection") as conn, redirect_stdout(StringIO()): self.assertEqual(main(args),1)
            conn.assert_not_called(); self.assertEqual(report.read_text(encoding="utf-8"),"protected")
        finally: self.cleanup(stage,report)

if __name__=='__main__': unittest.main()
