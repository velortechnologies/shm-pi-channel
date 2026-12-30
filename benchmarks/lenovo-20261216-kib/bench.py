import os,subprocess as sp,sys,itertools,struct,tempfile,time,pathlib,statistics,math,json
P=pathlib.Path
cpu=P('/sys/devices/system/cpu')
def write(f,v):
 with f.open('w') as stream:stream.write(v+'\n')
def snap():
 lines=P('/proc/interrupts').read_text().splitlines(); cols=[lines[0].split().index('CPU'+str(k)) for k in [8,10]]
 return {a.split(':')[0].strip():[int(a.split(':')[1].split()[i]) for i in cols] for a in lines[1:] if ':' in a and len(a.split(':')[1].split())>max(cols) and a.split(':')[1].split()[max(cols)].isdigit()}
def run(i,m,w,n,folder):
 fn=folder/f'{i}-{m}.csv'
 with tempfile.TemporaryDirectory(dir='/dev/shm') as tmp,fn.open('x') as out:
  procs=[]
  def start(role,cpuid):
   cmd=['taskset','-c',str(cpuid),'chrt','-f','40',str(P('latency_k'+m.split('-')[0]).absolute()),role,m.split('-')[1],str(w),str(n)]
   p=sp.Popen(cmd,cwd=tmp,stdout=out if role=='rx' else sp.DEVNULL,stderr=sp.PIPE,text=True)
   procs.append(p)
   return p
  try:
   tx=start('tx',8)
   for _ in range(1000):
    if (P(tmp)/'go').exists() or tx.poll()!=None:break
    time.sleep(.001)
   if tx.poll()!=None:raise RuntimeError(tx.stderr.read())
   rx=start('rx',10)
   for p in (rx,tx):
    p.wait(timeout=20)
    msg=p.stderr.read().strip();print(msg,flush=True)
    assert p.returncode==0
  finally:
   for p in procs:
    if p.poll()==None:p.kill();p.wait()
 rows=[list(map(int,x.split(','))) for x in fn.read_text().splitlines()]
 assert len(rows)==n and all(a>=b>0 for a,b in rows)
 print(i,m,'p50 ns',*[statistics.median(c) for c in zip(*rows)],flush=True)
folder=P('/dev/shm')/('pi-kib.qTaQyy-'+sys.argv[1]);folder.mkdir(mode=0o700)
smoke=sys.argv[1].startswith('smoke')
restore=[]
try:
 assert (cpu/'nohz_full').read_text().strip()=='4-11'
 assert (cpu/'isolated').read_text().strip()=='4-11'
 for c in [9,11]:
  f=cpu/f'cpu{c}/online';restore.append((f,f.read_text().strip()));write(f,'0')
 for c in [8,10]:
  f=cpu/f'cpu{c}/cpufreq/scaling_governor';restore.append((f,f.read_text().strip()));write(f,'performance')
  assert (cpu/f'cpu{c}/topology/thread_siblings_list').read_text().strip()==str(c)
  assert f.read_text().strip()=='performance'
 print('online',(cpu/'online').read_text().strip(),flush=True)
 with open('/dev/cpu_dma_latency','wb',buffering=0) as qos:
  qos.write(struct.pack('i',0))
  time.sleep(1)
  before=snap()
  modes=['1-zero','10-clone','100-zero','1-clone','10-zero','100-clone']
  for i in range(6):
   order=[modes[(j+i)%6] for j in (0,1,5,2,4,3)]
   for m in order:
    run(i,m,100 if smoke else 2000,500 if smoke else 20000,folder)
   if smoke:break
  after=snap()
  diff={key:[a-b for a,b in zip(val,before[key])] for key,val in after.items() if key in before and val!=before[key]}
  print('IRQ delta',diff)
  (folder/'irq.json').write_text(json.dumps(dict(before=before,after=after,delta=diff)))
finally:
 for f,v in reversed(restore):write(f,v)
 print('restored',(cpu/'online').read_text().strip(),flush=True)
