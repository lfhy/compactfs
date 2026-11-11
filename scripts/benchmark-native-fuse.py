#!/usr/bin/env python3
"""Benchmark fresh Local or existing native-SPDK storage through kernel FUSE.

No service startup, device formatting, driver changes or global cache eviction.
Only this process's fresh mount and foreground child are stopped on exit.
"""
import argparse,pathlib,subprocess,json,time,os,hashlib,socket
p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--output',type=pathlib.Path,required=True,help='new nonexistent directory, normally below /data1')
p.add_argument('--binary',type=pathlib.Path,default=pathlib.Path(__file__).resolve().parents[1]/'bin/compactfs')
p.add_argument('--spdk-socket',dest='socket',help='existing native service; omitted selects Local in output/backend')
p.add_argument('--jobs',type=int,default=32)
p.add_argument('--gib',type=int,default=64)
p.add_argument('--read-cache-mib',type=int,default=0)
p.add_argument('--read-workers',type=int,default=32)
p.add_argument('--spdk-rpc',type=pathlib.Path,help='optional owned SPDK RPC Unix socket for read-only bdev counters')
p.add_argument('--array-member',action='append',default=[],metavar='PATH',help='repeatable independent Local directory for a fresh Array backend; omit for a single Local root')
p.add_argument('--array-level',default='raid0',help='Array level used with --array-member (default raid0)')
p.add_argument('--array-id',default='',help='stable Array identity across rounds; default is the output directory name')
p.add_argument('--array-parallel',type=int,default=8,help='Array member fan-out limit used with --array-member')
p.add_argument('--array-temp',type=pathlib.Path,help='Array spool directory; default is output/array-temp, normally on /data1')
p.add_argument('--seed',type=int,default=None,help='fio seed; omitted uses a fresh dataset to avoid backend dedup between cases')
args=p.parse_args()
if args.array_member and args.socket: p.error('--array-member and --spdk-socket are mutually exclusive')
if len(args.array_member)==1: p.error('--array-member needs at least two independent members')
if args.seed is None:args.seed=int.from_bytes(os.urandom(4),'little')
assert args.jobs>0 and args.gib>0 and args.gib*1024%args.jobs==0 and args.read_cache_mib>=0 and args.read_workers>0
base=args.output.resolve();base.mkdir(mode=0o700)
args.name=base.name
mount=base/'mnt';mount.mkdir();binary=args.binary.resolve(strict=True)
config=base/'config.toml'
array_members=[pathlib.Path(item).resolve() for item in args.array_member]
config_text=''
if array_members:
 temp=(args.array_temp or base/'array-temp').resolve()
 temp.mkdir(mode=0o700,exist_ok=True)
 config_text=f"[storage]\nbackend_type='array'\n[storage.array]\nid={(args.array_id or base.name)!r}\nlevel={args.array_level!r}\nparallel={args.array_parallel}\ntemp_dir={str(temp)!r}\n"
 for index,path in enumerate(array_members):
  config_text+=f"[[storage.array.members]]\nid='member{index}'\ntype='local'\npath={str(path)!r}\n"
config.write_text(config_text)
(base/'owner.json').write_text(json.dumps({'kind':'compactfs-native-fuse-benchmark-v1','pid':os.getpid()})+'\n')
command=[str(binary),'mount','--foreground','--config',str(config),'--metadata',str(base/'metadata.db'),'--cache','','--writeback=false','--sync-mode','backend','--codec','raw','--chunk-size','4MiB','--workers','32','--write-queue','128','--read-cache-bytes',str(args.read_cache_mib)+'MiB','--read-ahead','0','--read-workers',str(args.read_workers),'--metadata-backup=false','--new-volume']
if args.socket: command+=['--backend-type','spdk','--spdk-socket',args.socket,'--spdk-max-conns','64']
elif array_members: command+=['--backend-type','array']
else: command+=['--backend',str(base/'backend')]
command+=[str(mount)];(base/'mount-command.json').write_text(json.dumps(command,indent=2)+'\n')
report={'command':command,'argv':os.sys.argv,'binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'logical_bytes':args.gib*2**30,'jobs':args.jobs,'read_workers':args.read_workers,'fio_seed':args.seed,'profile':False,'codec':'raw','chunk_bytes':4*2**20,'raw_cache':False,'encoded_cache':False,'decoded_cache_mib':args.read_cache_mib,'sync_boundary':'each file fsync waits for backend and metadata; fio end_fsync=1','cases':{}}
report['daemon_cpu_ticks_per_second']=os.sysconf('SC_CLK_TCK')
if array_members: report['array']={'level':args.array_level,'parallel':args.array_parallel,'members':[str(path) for path in array_members],'spool_dir':str(temp)}
report['metric_scope']={
 'daemon_cpu':'FUSE mount process user + system CPU ticks around fio; excludes fio and SPDK service',
 'daemon_peak_rss':'/proc VmHWM sampled after fio; peak since this phase mount started, including startup',
 'fio_completion_p99':'fio clat for 1MiB data I/O; excludes separate fsync, submission and whole-run wall time',
}
proc=None;log=None

def save(): (base/'report.json').write_text(json.dumps(report,indent=2)+'\n')
def start():
 global proc,log
 log=(base/'mount.log').open('a');proc=subprocess.Popen(command,stdout=log,stderr=log)
 until=time.monotonic()+30
 while not os.path.ismount(mount):
  if proc.poll() is not None: raise RuntimeError('mount exited '+str(proc.returncode))
  if time.monotonic()>until: raise TimeoutError('mount timeout')
  time.sleep(.05)
 report['mount_pid']=proc.pid
 if args.socket:
  report['backend']='spdk'
 elif array_members:
  report['backend']='array'
 else: report['backend']='local'

def stop():
 global proc,log
 if proc is None:return
 if os.path.ismount(mount): subprocess.run(['fusermount3','-u',str(mount)],check=True,timeout=60)
 try: proc.wait(timeout=60)
 except subprocess.TimeoutExpired: proc.terminate();proc.wait(timeout=15)
 if log:log.close()
 if proc.returncode!=0:raise RuntimeError('owned mount exit '+str(proc.returncode))
 proc=None

def stats():return json.loads(subprocess.check_output([str(binary),'stat','--json',str(mount)],text=True,timeout=15))

def daemon_usage(pid):
 root=pathlib.Path('/proc')/str(pid)
 fields=(root/'stat').read_text().rsplit(') ',1)[1].split() # starts at stat field 3
 status=dict(line.split(':',1) for line in (root/'status').read_text().splitlines() if ':' in line)
 return {'pid':pid,'user_ticks':int(fields[11]),'system_ticks':int(fields[12]),'peak_rss_kib':int(status['VmHWM'].split()[0])}

def native_stats():
 if not args.spdk_rpc:return None
 with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
  client.settimeout(10);client.connect(str(args.spdk_rpc))
  client.sendall(json.dumps({'jsonrpc':'2.0','id':1,'method':'bdev_get_iostat'}).encode()+b'\n')
  data=b''
  while len(data)<2**20:
   part=client.recv(65536)
   if not part:raise RuntimeError('truncated SPDK iostat response')
   data+=part
   try:response=json.loads(data)
   except json.JSONDecodeError:continue
   if 'error' in response:raise RuntimeError(response['error'])
   return response['result']
  raise RuntimeError('SPDK iostat response too large')

def phase(mode):
 nativebefore=native_stats();before=stats();diskbefore=pathlib.Path('/proc/diskstats').read_text()
 fio=['fio','--name=dataset','--directory='+str(mount),'--filename_format=data.$jobnum','--size='+str(args.gib*1024//args.jobs)+'M','--numjobs='+str(args.jobs),'--ioengine=libaio','--iodepth=4','--direct=1','--thread=1','--bs=1M','--group_reporting=1','--randseed='+str(args.seed),'--refill_buffers=1','--scramble_buffers=1','--buffer_compress_percentage=0','--verify=crc32c','--verify_interval=1M','--verify_fatal=1','--verify_state_save=0','--verify_state_load=0','--output-format=json','--output='+str(base/(mode+'.fio.json')),'--aux-path='+str(base)]
 if mode=='write':fio+=['--rw=write','--do_verify=0','--end_fsync=1']
 else:fio+=['--rw=read','--verify_only=1','--do_verify=1','--allow_file_create=0']
 (base/(mode+'.command.json')).write_text(json.dumps(fio,indent=2)+'\n')
 usagebefore=daemon_usage(proc.pid)
 started=time.monotonic()
 with (base/(mode+'.log')).open('w') as f: result=subprocess.run(fio,stdout=f,stderr=subprocess.STDOUT,timeout=900)
 elapsed=time.monotonic()-started
 if result.returncode:raise RuntimeError('fio '+mode+' failed '+str(result.returncode))
 usageafter=daemon_usage(proc.pid)
 d=json.loads((base/(mode+'.fio.json')).read_text());assert all(j['error']==0 for j in d['jobs']);j=d['jobs'][0];io=j['write' if mode=='write' else 'read'];assert io['io_bytes']==args.gib*2**30
 after=stats();item={'native_bdev_before':nativebefore,'native_bdev_after':native_stats(),'wall_seconds':elapsed,'wall_mib_s':args.gib*1024/elapsed,'fio_mib_s':io['bw_bytes']/2**20,'before':before,'after':after,'diskstats_before':diskbefore,'diskstats_after':pathlib.Path('/proc/diskstats').read_text()}
 ticks=sum(usageafter[k]-usagebefore[k] for k in ('user_ticks','system_ticks'))
 cpu=ticks/report['daemon_cpu_ticks_per_second']
 p99=io.get('clat_ns',{}).get('percentile',{}).get('99.000000')
 item.update(daemon_process_before=usagebefore,daemon_process_after=usageafter,
             daemon_cpu_seconds=cpu,daemon_cpu_seconds_per_gib=cpu/(io['io_bytes']/2**30),
             daemon_peak_rss_kib=usageafter['peak_rss_kib'],fio_completion_p99_ms=None if p99 is None else p99/1e6)
 assert after['queue_pending_jobs']==0 and after['queue_errors']==0,after
 assert after['cache_put_operations']==0 and after['cache_get_operations']==0,'unexpected encoded cache active'
 for k in ['backend_put_errors','backend_get_errors','decode_errors','encode_errors']:assert after[k]==0,(k,after[k])
 if mode=='write':
  assert after['backend_put_operations']-before['backend_put_operations']==args.gib*256,'unexpected deduplication: use a fresh dataset seed'
  assert after['backend_put_bytes']-before['backend_put_bytes']==args.gib*2**30,'unexpected stored bytes for raw dataset'
 report['cases'][mode]=item;save();print(args.name,mode,item['wall_mib_s'],'MiB/s',flush=True)
try:
 start();phase('write');stop()
 if not args.socket:
  for root in (array_members or [base/'backend']):
   for file in root.rglob('*'):
    if file.is_file():
     fd=os.open(file,os.O_RDONLY)
     try:os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED)
     finally:os.close(fd)
 start();phase('read');stop();report['verified']=True;save()
finally:
 stop();save()
