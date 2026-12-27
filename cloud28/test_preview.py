from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal
import json,unittest,hashlib,base64
import pandas as pd
import publish as p

class Existing(Exception):
    response={"ResponseMetadata":{"HTTPStatusCode":412}}

class Bucket:
    def __init__(self):
        self.files={}
        self.private=True
    def get_bucket_location(self,**kw):
        return {"LocationConstraint":"ap-south-1"}
    def get_public_access_block(self,**kw):
        return {"PublicAccessBlockConfiguration":dict.fromkeys(p.BLOCK,self.private)}
    def put_object(self,Key,Body,IfNoneMatch,**kw):
        assert IfNoneMatch=="*"
        if Key in self.files:raise Existing()
        self.files[Key]=Body.read()
    def head_object(self,Key,**kw):
        b=self.files[Key]
        return {"ContentLength":len(b),"ChecksumSHA256":base64.b64encode(hashlib.sha256(b).digest()).decode()}

class TestSnapshot(unittest.TestCase):
    def setUp(self):
        t=TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.d=Path(t.name)
        run="20261225_112233_abcdef12"
        def write(path,**data):
            f=self.d/path
            f.parent.mkdir(parents=True,exist_ok=True)
            f.write_text(json.dumps(data))
        write(f"orchestration/verified_{run}.json",features=run,quality=run,quality_status="PASSED")
        write(f"quality/reports/{run}/quality_summary.json",run_id=run,published=True,pipeline_status="PASSED",valid_records_including_warnings=3,target_sales="21.01")
        write(f"machine_learning/runs/{run}/feature_report.json",quality_run_id=run,validation_status="PASSED")
        folder=self.d/"quality/validated"/run
        folder.mkdir(parents=True)
        df=pd.DataFrame(dict(order_id=["a","a","b"],order_item_id=[1,2,1],order_purchase_timestamp=pd.to_datetime(["2018-01-01","2018-01-01","2018-02-02"]),price=[Decimal("10.00"),Decimal("10.01"),Decimal("1.00")],freight_value=[Decimal("2.00")]*3))
        df.to_parquet(folder/"part-0.parquet",index=False,use_deprecated_int96_timestamps=True)
        for name in p.FILES:write("raw/olist/"+name,x=1)
    def test_summary(self):
        work,prefix,objects,m=p.snapshot(self.d,False)
        self.assertEqual(m['totals'],dict(items=3,orders=2,merchandise_cents=2101,freight_cents=600))
        self.assertEqual(len(objects),1)
        self.assertNotIn('order_id',pd.read_parquet(work/'monthly.parquet'))
        self.assertIn(prefix+"/curated/monthly/",p.sql("test-bucket",prefix))
    def test_retry(self):
        args=p.snapshot(self.d,True)
        b=Bucket()
        for i in range(2):p.upload(b,"test","test","ap-south-1",*args)
        self.assertEqual(len(b.files),12)
        b.files[next(iter(b.files))]=b'changed'
        with self.assertRaises(ValueError):p.upload(b,"test","test","ap-south-1",*args)
    def test_block(self):
        b=Bucket()
        b.private=False
        with self.assertRaises(ValueError):p.upload(b,"test","test","ap-south-1",*p.snapshot(self.d,False))
        self.assertFalse(b.files)
if __name__=="__main__":
    unittest.main()
