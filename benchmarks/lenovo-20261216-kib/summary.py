from pathlib import Path
from math import ceil
import statistics as s
def stats(v):
 v=sorted(v)
 return [round(x/1000,3) for x in [min(v),s.median(v),v[ceil(.99*len(v))-1],v[ceil(.999*len(v))-1],max(v),s.mean(v)]]
for m in [k+'-'+m for k in ('1','10','100') for m in ('zero','clone')]:
 files=sorted(Path('series').glob('*-'+m+'.csv'))
 assert len(files)==6
 samples=[]
 for p in files:
  rows=[tuple(map(int,v.split(','))) for v in p.read_text().splitlines()]
  assert len(rows)==20000 and all(a>=b>0 for a,b in rows)
  samples.extend(rows)
 print(m,'us min p50 p99 p99.9 max avg')
 for col in zip(*samples):print(stats(col))
 if m!='small':print('before commit',stats([a-b for a,b in samples]))
