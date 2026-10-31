#!/usr/bin/env python3
"""SIGKILL a read-only mount during bounded clean raw refill, then verify all data."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',type=Path,required=True)
    parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--parent',type=Path,default=Path('/data1'))
    parser.add_argument('--file',default='data-50.bin')
    parser.add_argument('--size-mib',type=int,default=10240)
    args=parser.parse_args()
    if args.size_mib < 1 or Path(args.file).name != args.file:
        parser.error('positive size and a file basename are required')
    spec=importlib.util.spec_from_file_location('bench',Path(__file__).with_name('benchmark-sdk.py'))
    bench=importlib.util.module_from_spec(spec);spec.loader.exec_module(bench)
    root=Path(tempfile.mkdtemp(prefix='compactfs-refill-recovery-',dir=args.parent.resolve()))
    source,binary=args.source.resolve(),args.binary.resolve()
    (root/'backend').symlink_to(source/'backend',target_is_directory=True)
    shutil.copy2(source/'metadata.log',root/'metadata.log')
    report=dict(directory=str(root),source=str(source),binary=str(binary))
    mount=bench.Mount(binary,root,'gzip','deflate','local')
    command=['fio','--name=interrupted-read','--filename='+str(mount.mountpoint/args.file),'--size='+str(args.size_mib)+'M',
             '--ioengine=libaio','--direct=1','--iodepth=32','--rw=read','--bs=1m','--verify=crc32c','--verify_interval=1m',
             '--verify_only=1','--do_verify=1','--verify_state_save=0','--verify_state_load=0','--allow_file_create=0',
             '--output-format=json','--output='+str(root/'interrupted-read.json'),'--aux-path='+str(root)]
    bench.save(root/'interrupted-command.json',command)
    with (root/'interrupted-read.stderr').open('w') as out:
        process=subprocess.Popen(command,stdout=out,stderr=out)
        try:
            deadline=time.monotonic()+20
            while True:
                stats=mount.stats();fill=stats.get('raw_refill',{})
                if fill.get('completed',0)>=8 and fill.get('pending',0)>0:break
                if process.poll() is not None or time.monotonic()>deadline:raise RuntimeError('failed to observe active clean refill')
                time.sleep(.01)
            report['before_kill']=stats
            assert stats['writeback']['dirty_bytes']==0
            bench.save(root/'before-kill.json',report)
            mount.process.kill();os.kill(mount.worker_pid,signal.SIGKILL);mount.process.wait(timeout=10)
            subprocess.run(['fusermount3','-uz',str(mount.mountpoint)],check=True,timeout=10)
            report['interrupted_fio_returncode']=process.wait(timeout=15)
        finally:
            if process.poll() is None:process.kill();process.wait(timeout=10)
            if mount.process.poll() is None:mount.close()
            else:mount.log.close()
    mount=bench.Mount(binary,root,'gzip','deflate','local')
    try:
        report['after_restart']=mount.stats()
        assert report['after_restart']['writeback']['dirty_bytes']==0
        report['read']=bench.fio_phase(mount,mount.mountpoint/args.file,root/'verified-read'/'fio.json','read',args.size_mib,50,0)
        deadline=time.monotonic()+30
        while mount.stats().get('raw_refill',{}).get('pending',0):
            if time.monotonic()>deadline:raise TimeoutError('refill drain')
            time.sleep(.05)
        report['final_stats']=mount.stats();assert report['final_stats']['raw_refill']['errors']==0
    finally:mount.close()
    report['pass']=True;bench.save(root/'summary.json',report)
    print('PASS',root/'summary.json',flush=True)


if __name__=='__main__':main()
