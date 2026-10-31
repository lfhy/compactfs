#!/usr/bin/env python3
"""Overwrite a private hard-linked copy of a committed fio fixture on /data1."""
import argparse
import hashlib
import importlib.util
import os
from pathlib import Path
import shutil
import tempfile


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',type=Path,required=True)
    parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--parent',type=Path,default=Path('/data1'))
    parser.add_argument('--file',default='data-50.bin')
    parser.add_argument('--size-mib',type=int,default=10240)
    args=parser.parse_args()
    if args.size_mib<1 or Path(args.file).name!=args.file:parser.error('positive size and basename required')
    spec=importlib.util.spec_from_file_location('benchmark_sdk',Path(__file__).with_name('benchmark-sdk.py'))
    bench=importlib.util.module_from_spec(spec);spec.loader.exec_module(bench)
    source,binary=args.source.resolve(),args.binary.resolve()
    root=Path(tempfile.mkdtemp(prefix='compactfs-overwrite-',dir=args.parent.resolve()))
    # Each immutable source inode may be shared, but the writable object namespace
    # is private. Never direct overwrite benchmarks at a source backend symlink.
    shutil.copytree(source/'backend',root/'backend',copy_function=os.link)
    shutil.copy2(source/'metadata.log',root/'metadata.log')
    report=dict(directory=str(root),source=str(source),binary=str(binary),binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),cache_state='fresh compactfs SSD/RAM; OS cache retained')
    mount=bench.Mount(binary,root,'gzip','deflate','local',['--read-raw-refill=false'])
    try:
        for mode in ('write','read'):
            report[mode]=bench.fio_phase(mount,mount.mountpoint/args.file,root/mode/'fio.json',mode,args.size_mib,50,0)
            bench.save(root/'summary.json',report)
    finally:mount.close()
    mount=bench.Mount(binary,root,'gzip','deflate','disabled')
    try:report['backend_crc']=bench.fio_phase(mount,mount.mountpoint/args.file,root/'backend-crc'/'fio.json','read',args.size_mib,50,0)
    finally:mount.close()
    report['pass']=True;bench.save(root/'summary.json',report)
    print('PASS',root/'summary.json',flush=True)


if __name__=='__main__':main()
