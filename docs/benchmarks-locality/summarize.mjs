// Node 24. Regenerate medians.csv and benchstat.txt from raw/*.txt.
// BENCHSTAT may point to a specific build of golang.org/x/perf/cmd/benchstat.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const options = process.argv.slice(2)
const verify = options.includes('--check')
const target = options.find(arg => !arg.startsWith('--'))
const dir = target ? resolve(target) : fileURLToPath(new URL('./', import.meta.url))
const matrices = ['chat-parallel', 'chat-processes', 'chat-burst']
const series = new Map()
const columns = new Set(['N', 'ns/op', 'B/op', 'allocs/op', 'RPC/s', 'p50-ns', 'p95-ns', 'p99-ns',
  'hops/op', 'cpu-ns/op', 'heap-B', 'goroutines', 'db-conns'])
const med = values => {
  const sorted = [...values].sort((a,b) => a-b)
  const i = sorted.length >> 1
  return sorted.length % 2 ? sorted[i] : (sorted[i-1] + sorted[i]) / 2
}
for (const file of readdirSync(join(dir,'raw')).filter(x => x.endsWith('.txt')).sort()) {
  const key = file.slice(0,-4)
  const cases = new Map()
  let pkg
  for (const line of readFileSync(join(dir, 'raw', file), 'utf8').split('\n')) {
    if (line.startsWith('pkg: ')) pkg = line.slice(5)
    if (!line.startsWith('Benchmark')) continue
    const [name, count, ...fields] = line.trim().split(/\s+/)
    assert.ok(pkg && Number(count) > 0 && fields.length % 2 === 0, line)
    const row = { N: Number(count) }
    for (let i = 0; i < fields.length; i += 2) {
      const unit = fields[i+1]
      assert.ok(Number.isFinite(Number(fields[i])), line)
      row[unit] = Number(fields[i])
      columns.add(unit)
    }
    assert.ok(row['ns/op'] > 0 && !row.errors, line)
    if (/^(matched|disk)-g[123]$/.test(key)) {
      const [,storage,mode] = /^BenchmarkMatched\/(ram|sqlite)\/([a-z-]+)-8$/.exec(name)
      const topology = { mono: [2,0,1], 'chat-callback': [6,1,1], 'auth-chat': [10,2,1], 'local-tree': [4,0,2] }
      const [hops,callbacks,connections] = topology[mode]
      assert.equal(row['hops/op'], hops, line)
      assert.equal(row['callbacks/op'], callbacks, line)
      assert.equal(row['db-conns'], storage === 'ram' ? 0 : connections, line)
    }
    if ((key === 'chat' || key === 'actual-mono') && name.startsWith('BenchmarkChatPlacement/')) {
      const [,mode,method] = /^BenchmarkChatPlacement\/([a-z]+)\/(\w+)-8$/.exec(name)
      const remote = method !== 'Guest' && ['chat','separate','both','replicas'].includes(mode)
      assert.equal(row['hops/op'], remote ? 4 : 2, line)
      assert.equal(row['remote/op'], Number(remote), line)
    }
    if (key === 'tree') {
      const [,depth,mode,privateCount] = /depth=(\d+)\/(\w+)\/private=(\d+)/.exec(name)
      const callbacks = mode === 'node' ? Number(privateCount) : 0
      assert.equal(row['steps/op'], Number(depth))
      assert.equal(row['callbacks/op'], callbacks)
      assert.equal(row['hops/op'], mode === 'node' ? 4 + 2*callbacks : 2)
    }
    if (matrices.includes(key) || key === 'chat-disk') {
      const [,clients,nodes] = /clients=(\d+)\/nodes=(\d+)/.exec(name)
      assert.equal(row['deliveries/op'], Number(clients))
      if (verify || row['recipients/op'] !== undefined) {
        assert.equal(row['recipients/op'], Number(clients) - 1)
        if (Number(clients) > 1) {
          assert.ok(row['recipient-p50-ns'] > 0 && row['recipient-p50-ns'] <= row['recipient-p95-ns'] &&
            row['recipient-p95-ns'] <= row['recipient-p99-ns'] && row['recipient-p99-ns'] <= row['recipient-max-ns'])
          assert.ok(row['recipient-max-ns'] <= row['delivery-max-ns'])
        }
        assert.equal(row['inflight-max'], Math.min(row.N, Number(clients), key === 'chat-burst' ? 500 : 8))
      }
      assert.equal(row['rpc-hops/op'], Number(nodes) ? 4 : 2)
      assert.ok(row['nodes-used'] <= Number(nodes) && (Number(nodes) === 0 || row['nodes-used'] > 0))
    }
    if (!cases.has(name)) cases.set(name, { pkg, trials: [] })
    cases.get(name).trials.push(row)
  }
  assert.ok(cases.size > 0, key)
  series.set(key, cases)
}
if (verify) {
  const expected = {
    'actual-mono': [4,6], 'baseline-g1': [6,8], 'baseline-g2': [6,8], 'baseline-g3': [6,8],
    chat: [36,6], 'chat-g2': [39,6], 'chat-parallel': [50,6], 'chat-processes': [50,6],
    'chat-burst': [50,6], queue: [3,8],
    core: [38,6], life: [8,6], 'matched-g1': [2,8], 'matched-g2': [6,8], 'matched-g3': [4,8],
    micro: [6,8], posting: [1,8], process: [40,7], stages: [5,6], tree: [54,6],
    auth: [4,8], 'local-access': [1,8], parallel: [25,7],
    'profile-chat': [1,1], 'profile-mono': [1,1], 'profile-parallel': [1,1], 'profile-delivery': [1,1]
  }
  if (series.has('disk-g1') || series.has('chat-disk')) {
    Object.assign(expected,{'disk-g1': [2,8], 'disk-g2': [6,8], 'disk-g3': [4,8], 'chat-disk': [12,6]})
  }
  for (const [key,[groups,repeats]] of Object.entries(expected)) {
    assert.equal(series.get(key)?.size, groups, key)
    for (const [name,{trials}] of series.get(key)) {
      assert.equal(trials.length,repeats,key+' '+name)
      if (matrices.includes(key) || key === 'chat-disk') {
        assert.ok(trials.every(t => t.N === 500),name)
      }
    }
  }
  for (const key of matrices) {
    const rows = [...series.get(key).values()].flatMap(c => c.trials)
    const sends = rows.reduce((n,row) => n+row.N,0)
    const deliveries = rows.reduce((n,row) => n+row.N*row['deliveries/op'],0)
    assert.equal(sends,150000)
    assert.equal(deliveries,19830000)
    console.log(key,sends,'operations and',deliveries,'deliveries')
  }
  if (series.has('chat-disk')) {
    const rows = [...series.get('chat-disk').values()].flatMap(c => c.trials)
    assert.equal(rows.reduce((n,row) => n+row.N,0), 36000)
    assert.equal(rows.reduce((n,row) => n+row.N*row['deliveries/op'],0), 1980000)
  }
  for (const key of ['deployment.csv']) {
    const rows = readFileSync(join(dir,key),'utf8').trim().split('\n').slice(1).map(r => r.split(','))
    assert.equal(rows.length,35,key)
    assert.equal(new Set(rows.map(r => r.slice(0,3).join('/'))).size,35,key)
    assert.ok(rows.every(r => r.length === 9 && r[8] === '1' && r.slice(3,8).every(value => Number(value) > 0)),key)
  }
}
const records = []
for (const [key,cases] of series) {
  for (const [name,{pkg,trials}] of cases) {
    const metrics = [...columns].map(column => {
      if (!(column in trials[0])) return ''
      const value = med(trials.map(r => r[column]))
      assert.ok(Number.isFinite(value))
      return Number(value.toPrecision(12))
    })
    records.push([key,pkg,name,trials.length,trials.reduce((n,r) => n+r.N,0),...metrics].join(','))
  }
}
writeFileSync(join(dir,'medians.csv'), [['series','package','benchmark','trials','sum_N',...columns].join(','),...records].join('\n')+'\n')
console.log(records.length,'benchmark groups')

// A comparison holds everything except the named dimension fixed. Map each
// side to the same Go benchmark name without changing the observed values.
const tmp = mkdtempSync(join(tmpdir(),'seagull-stat-'))
const stats = []
function comparison(title, files, units = ['ns/op','B/op','allocs/op']) {
  if (files.some(([,key]) => !series.has(key))) return
  const labels = []
  let expected
  for (const [label,key,match,replace] of files) {
    const names = []
    const raw = []
    for (const [name,{trials}] of series.get(key)) {
      if (!match.test(name)) continue
      const target = name.replace(match,replace)
      names.push(target)
      for (const row of trials) {
        const values = units.map(u => {
          assert.ok(Number.isFinite(row[u]))
          return row[u]+' '+u
        })
        raw.push([target,row.N,...values].join(' '))
      }
    }
    assert.ok(names.length > 0, title+' '+label)
    if (!expected) expected = names.sort()
    else assert.deepEqual(names.sort(),expected,title+' '+label)
    writeFileSync(join(tmp,label),raw.join('\n')+'\n')
    labels.push(label)
  }
  stats.push(title,execFileSync(process.env.BENCHSTAT || 'benchstat', labels, {cwd:tmp, encoding:'utf8'}))
}
try {
  const matched = (label,gen,mode) => [label,'matched-g'+gen,new RegExp('/'+mode+'-8$'),'-8']
  const mono = ['G1','G2','G3'].map((g,i) => matched(g,i+1,'mono'))
  const local = matched('G3-local',3,'local-tree')
  comparison('Monolith with matching operations and storage',mono)
  comparison('Six hops and four hops',[matched('G2-chat',2,'chat-callback'),local])
  comparison('Ten hops and four hops',[matched('G2-split',2,'auth-chat'),local])
  comparison('Local execution and delegation of one root',[mono[2],local])
  const disk = (label,gen,mode) => [label,'disk-g'+gen,new RegExp('/sqlite/'+mode+'-8$'),'/sqlite-8']
  comparison('SQLite on the second filesystem, monolith', [1,2,3].map(n => disk('G'+n,n,'mono')))
  comparison('SQLite on the second filesystem, one Chat node', [disk('G2-chat',2,'chat-callback'),disk('G3-local',3,'local-tree')])
  comparison('SQLite on the second filesystem, separate G2 Auth node', [disk('G2-split',2,'auth-chat'),disk('G3-local',3,'local-tree')])
  const subset = /^BenchmarkChatSendProcesses\/clients=(10|100)\/nodes=(0|1|8)\//
  comparison('Two filesystems, separate Chat binaries',
    [['primary','chat-processes',subset,'BenchmarkChatSendProcesses/clients=$1/nodes=$2/'],
     ['second','chat-disk',subset,'BenchmarkChatSendProcesses/clients=$1/nodes=$2/']],
    ['ns/op','rpc-p99-ns','delivery-p99-ns'])
  comparison('Full application by version, with different storage implementations',
    ['g1','g2','g3'].map(key=>[key,'baseline-'+key,/^BenchmarkPlacementBaseline/,'BenchmarkPlacementBaseline']))
  comparison('Full application, previous and updated versions',
    ['g2','g3'].map(key=>[key,'baseline-'+key,/^BenchmarkPlacementBaseline/,'BenchmarkPlacementBaseline']))
  const mode = (name,key='chat',label=name) => [label,key,new RegExp('^BenchmarkChatPlacement/'+name+'/'),'BenchmarkChat/']
  comparison('Monolith, local registration, no nodes, and busy nodes',
    [mode('mono','actual-mono','pure'), mode('mono'), mode('idle'), mode('video'), mode('busy')])
  comparison('Chat delegation alongside other nodes', ['chat','both','separate','replicas'].map(k => mode(k)))
  comparison('One Chat node before and after moving data to SQLite', [mode('chat','chat-g2','G2'), mode('chat','chat','G3')])
  comparison('Cost of 1 and 50 local steps',
    [1,50].map(d=>['steps-'+d,'tree',new RegExp('depth='+d+'/'), '']))
  comparison('Concurrent publications with shared and author keys',
    ['room','user'].map(k=>[k,'chat-parallel',new RegExp('/key='+k+'-8$'),'-8']),
    ['ns/op','rpc-p99-ns','delivery-p99-ns'])
  comparison('Concurrent Chat.Send in one process and with separate binaries',
    [['shared','chat-parallel',/^BenchmarkChatSendParallel/,'BenchmarkChatSend'],
     ['processes','chat-processes',/^BenchmarkChatSendProcesses/,'BenchmarkChatSend']],
    ['ns/op','rpc-p99-ns','delivery-p99-ns'])
  comparison('Chat.Send with separate processes, eight requests, and one slot per participant',
    [['eight','chat-processes',/^BenchmarkChatSendProcesses\/clients=(10|50|100|500)\//,'BenchmarkChat/clients=$1/'],
     ['burst','chat-burst',/^BenchmarkChatSendProcesses\/clients=(10|50|100|500)\//,'BenchmarkChat/clients=$1/']],
    ['ns/op','rpc-p99-ns','delivery-p99-ns','recipient-p99-ns'])
  for (const key of [...matrices, 'chat-disk']) {
    if (!series.has(key)) continue
    const nodes = key === 'chat-disk' ? [0,1,8] : [0,1,2,4,8]
    comparison('Node count, ' + key, nodes.map(n => [
      'nodes-' + n,key,new RegExp('/nodes=' + n + '/'),'/'
    ]), ['ns/op','RPC/s','rpc-p99-ns','delivery-p99-ns'])
  }
  comparison('Queue memory for one subscriber',
    ['values-64','pointers-64','pointers-512'].map(label => [label,'queue',new RegExp('^BenchmarkBroadcastQueue/'+label+'-8$'),'BenchmarkQueue-8']))
  comparison('Computation in separate processes', [0,1,2,4].map(n=>['nodes-'+n,'process',new RegExp('nodes='+n+'/'),'']),['RPC/s','p99-ns'])
  comparison('Synthetic requests sharing a CPU budget', [0,1,2,4,8].map(n=>['nodes-'+n,'parallel',new RegExp('nodes='+n+'/'),'']),['RPC/s','p99-ns'])
  writeFileSync(join(dir,'benchstat.txt'),stats.join('\n'))
} finally { rmSync(tmp,{recursive:true,force:true}) }
