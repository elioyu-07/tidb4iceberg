"""64 small Parquet files; independent generator oracle, registered by Spark."""
import argparse,hashlib,json,zlib
from pathlib import Path
import pyarrow as pa,pyarrow.parquet as pq
p=argparse.ArgumentParser();p.add_argument('--out',type=Path,required=True);a=p.parse_args();a.out.mkdir(parents=True)
schema=pa.schema([pa.field('id',pa.int64(),nullable=False,metadata={b'PARQUET:field_id':b'1'}),pa.field('payload',pa.string(),metadata={b'PARQUET:field_id':b'2'})])
crc=length=shortcrc=shortlen=0
for k in range(64):
 ids=list(range(k*1024,(k+1)*1024));texts=[hashlib.sha256(str(i).encode()).hexdigest() for i in ids]
 for i,v in zip(ids,texts):
  c=zlib.crc32(v.encode());crc+=c;length+=len(v)
  if i<20000:shortcrc+=c;shortlen+=len(v)
 pq.write_table(pa.Table.from_arrays([pa.array(ids,pa.int64()),pa.array(texts,pa.string())],schema=schema),a.out/f'part-{k:03d}.parquet',compression='zstd',use_dictionary=False,write_page_index=True)
(a.out/'_oracle.json').write_text(json.dumps(dict(rows=65536,files=64,all_sum=65536*65535//2,all_len=length,all_crc=crc,selected=20000,sum_id=20000*19999//2,sum_len=shortlen,crc=shortcrc),indent=2))
