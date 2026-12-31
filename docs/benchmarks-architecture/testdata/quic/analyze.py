#!/usr/bin/env python3
"""Run from the directory containing cpu-*/active.cpu.pb.gz. Uses Go 1.27 pprof."""
import csv, re, subprocess, collections
from pathlib import Path
def pprof(*args):
    return subprocess.check_output(['go','tool','pprof',*map(str,args)],text=True)
def export(dest,rows):
    with open(dest,'w') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
def classify(stack):
    if re.search(r'runtime\.(?:gcAssistAlloc|gcDrain|gcBgMarkWorker|bgsweep|bgscavenge|gcStart|gcMarkDone|gcMarkTermination|deductAssistCredit|gcParkAssist|gcFlushBgCredit|gcControllerState|sweepone)',stack):
        return 'gc'
    if re.search(r'github.com/(?:pion/|quic-go/quic-go|gorilla/websocket)|seagull-rpc/lib/cryptRpc/transport[./]',stack):
        return 'transport'
    if re.search(r'runtime\.(?:schedule|park_m|mcall|findRunnable|sysmon|startm|stopm|wakep|netpoll|stealWork|gopreempt_m|goexit0|exitsyscall0)',stack):
        return 'scheduler'
    return 'rest'
def group(stack):
    for key,pat in [
      ('quic packets',r'github\.com/quic-go/quic-go\.\(\*Conn\)\.run(\s|$)'),
      ('quic send queue',r'github\.com/quic-go/quic-go\.\(\*sendQueue\)\.Run'),
      ('quic listen',r'github\.com/quic-go/quic-go\.\(\*Transport\)\.listen'),
      ('sctp write loop',r'github\.com/pion/sctp\.\(\*Association\)\.writeLoop'),
      ('sctp read loop',r'github\.com/pion/sctp\.\(\*Association\)\.readLoop'),
      ('dtls read',r'github\.com/pion/dtls/v3\.\(\*Conn\)\.readAndBuffer'),
      ('ICE recv loop',r'github\.com/pion/ice/v4\.\(\*candidateBase\)\.recvLoop'),
      ('rpc frame read',r'\)\.ReadMessage'),
      ('rpc frame write',r'\)\.WriteMessage')]:
        if re.search(pat,stack):return key
    return 'other transport'
detail=[]
totals=[]
for path in sorted(Path('.').glob('cpu-*/active.cpu.pb.gz')):
    d=path.parent
    if not (d/'result.txt').read_text().strip().endswith('PASS'):
        continue
    raw=pprof('-traces','-unit=ns',path)
    expected=int(re.search(r'Total samples = (\d+)ns',raw).group(1))
    chunks=re.split(r'(?m)^-+\+-+[ \t]*$',raw)[1:]
    acc=collections.Counter()
    transport=collections.Counter()
    for b in chunks:
        if not b.strip():continue
        part=re.fullmatch(r'(\d+)ns\s+(.+)',b.strip(),re.S)
        if not part:raise ValueError(b[:100])
        category=classify(part[2])
        acc[category]+=int(part[1])
        if category=='transport':transport[group(part[2])]+=int(part[1])
    for key,amount in transport.most_common():
        detail.append(dict(run=d.name,group=key,seconds=amount/1e9))
    missing=expected-sum(acc.values())
    assert 0<=missing<expected/100
    acc['no_trace']=missing
    totals.append(dict(run=d.name,total_s=expected/1e9,**{k+'_s':acc[k]/1e9 for k in ['gc','transport','scheduler','rest','no_trace']}))
    (d/'cpu-cum.txt').write_text(pprof('-top','-cum','-unit=ms','-nodecount=500','-nodefraction=0',path))
    (d/'cpu-flat.txt').write_text(pprof('-top','-unit=ms','-nodecount=100',path))
    a=['-alloc_space','-base',d/'before.allocs.pb.gz']
    aft=d/'after.allocs.pb.gz'
    (d/'alloc-flat.txt').write_text(pprof(*a,'-top','-nodecount=100',aft))
    if d.name=='cpu-webrtc':
        (d/'alloc-chunk.txt').write_text(pprof(*a,r'-list=chunkStream\).Read',aft))
export('cpu-groups.csv',totals)
export('transport-groups.csv',detail)
