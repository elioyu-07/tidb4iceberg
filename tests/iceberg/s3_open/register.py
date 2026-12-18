"""Register exact PyArrow Parquet bytes with Spark Iceberg add_files."""
import argparse,csv,json,sqlite3
from pathlib import Path
from urllib.parse import urlsplit,unquote
from pyspark.sql import SparkSession
p=argparse.ArgumentParser();p.add_argument('--physical',required=True,type=lambda v:Path(v).resolve());p.add_argument('--out',required=True,type=lambda v:Path(v).resolve());p.add_argument('--jars',required=True,type=Path);a=p.parse_args();a.out.mkdir(parents=True)
s=(SparkSession.builder.master('local[4]').appName('s3-small-files14840').config('spark.jars',','.join(str(v) for v in a.jars.glob('*.jar'))).config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions').config('spark.sql.catalog.prepare','org.apache.iceberg.spark.SparkCatalog').config('spark.sql.catalog.prepare.catalog-impl','org.apache.iceberg.jdbc.JdbcCatalog').config('spark.sql.catalog.prepare.uri',f'jdbc:sqlite:{a.out/"catalog.db"}').config('spark.sql.catalog.prepare.jdbc.schema-version','V1').config('spark.sql.catalog.prepare.warehouse',(a.out/'warehouse').as_uri().replace('file:///','file:/',1)).config('spark.ui.enabled','false').config('spark.ui.showConsoleProgress','false').config('spark.local.dir',str(a.out/'spark-local')).getOrCreate())
s.sparkContext.setLogLevel('ERROR')
try:
 s.sql('CREATE NAMESPACE prepare.bench')
 expected={'small':json.loads((a.physical/'_oracle.json').read_text())}
 for case,e in expected.items():
  s.sql(f"CREATE TABLE prepare.bench.{case} (id BIGINT NOT NULL,payload STRING) USING iceberg TBLPROPERTIES ('format-version'='2')")
  s.sql(f"CALL prepare.system.add_files(table=>'bench.{case}',source_table=>'`parquet`.`{a.physical}`')").show()
  row=list(s.sql(f'SELECT COUNT(*),SUM(id),SUM(OCTET_LENGTH(payload)),SUM(CRC32(payload)) FROM prepare.bench.{case} WHERE id<20000').first())
  assert row==[e['selected'],e['sum_id'],e['sum_len'],e['crc']],(case,row,e)
  with sqlite3.connect(a.out/'catalog.db') as db:loc,=db.execute('SELECT metadata_location FROM iceberg_tables WHERE table_name=?',(case,)).fetchone()
  meta=json.loads(Path(unquote(urlsplit(loc).path)).read_text());target='s3://tilake-bench/warehouse/orders'
  stage=a.out/('stage-'+case)
  r=s.sql(f"CALL prepare.system.rewrite_table_path(table=>'bench.{case}',source_prefix=>'{a.out.parent.as_uri().replace('file:///','file:/',1)}',target_prefix=>'{target}',staging_location=>'{stage.as_uri()}')").first()
  plan=Path(unquote(urlsplit(r.file_list_location).path));mapping=[]
  for f in ([plan] if plan.is_file() else sorted(plan.glob('*.csv'))):
   with f.open() as stream:mapping.extend(csv.reader(stream))
  dest=a.out/case;dest.mkdir()
  fixture={'snapshot':meta['current-snapshot-id'],'rows':e['rows'],'files':e['files'],'metadata':next(d for _,d in mapping if d.endswith('/'+r.latest_version)),'mapping':mapping,'oracle':e,'spark_result':row,'spark_version':s.version}
  (dest/'fixture.json').write_text(json.dumps(fixture,indent=2)+'\n');print('REGISTERED',case,fixture['snapshot'],row,flush=True)
finally:s.stop()
