// node summarize.mjs [raw-directory] > medians.csv
import assert from 'node:assert/strict'
import { existsSync, readFileSync } from 'node:fs'
import { join } from 'node:path'

const dir = process.argv[2] ?? join(import.meta.dirname, 'raw')
const rows = new Map()
const fields = new Set()
function read(label, file, count, samples, kind = label) {
  const text = readFileSync(join(dir, file + '.txt'), 'utf8')
  assert.equal(text.trimEnd().endsWith('\nPASS'), true, file)
  const seen = new Map()
  for (const line of text.split('\n').filter(s => s.startsWith('Benchmark'))) {
    const [name, n, ...pairs] = line.trim().split(/\s+/)
    assert.ok(name.endsWith('-8') && Number(n) === 500, line)
    assert.equal(pairs.length % 2, 0)
    const values = {}
    for (let i = 0; i < pairs.length; i += 2) {
      const key = pairs[i + 1]
      values[key] = Number(pairs[i])
      assert.ok(Number.isFinite(values[key]))
      fields.add(key)
    }
    assert.equal(values.errors, 0)
    assert.ok(values['RPC/s'] > 0)
    if (kind === 'placement') {
      assert.match(name, /^BenchmarkChatPlacement\/(mono|idle|video|chat|separate|both|replicas|busy)\/(History16|Guest|Export16|Send128)-8$/)
    } else {
      const [, type, clients, nodes] = name.match(/^BenchmarkChatSend(Processes|Parallel)\/clients=(1|10|50|100|500)\/nodes=(0|1|2|4|8)\/key=(room|user)-8$/) ?? []
      assert.equal(type, kind === 'parallel' ? 'Parallel' : 'Processes')
      assert.equal(values['deliveries/op'], Number(clients))
      assert.equal(values['inflight-max'], Math.min(kind === 'burst' ? 500 : 8, Number(clients)))
      assert.equal(values['remote/op'], Number(nodes) > 0 ? 1 : 0)
      if (count === 1) assert.ok(name.endsWith('/clients=500/nodes=8/key=user-8'))
    }
    const id = label + ',' + name.slice(9, -2)
    if (!rows.has(id)) rows.set(id, [])
    rows.get(id).push(values)
    seen.set(name, (seen.get(name) ?? 0) + 1)
  }
  assert.equal(seen.size, count, file)
  for (const n of seen.values()) assert.equal(n, samples, file)
}

for (const profile of ['ws', 'webrtc', 'quic']) {
  const group = 'processes-' + profile
  read(group, group, 50, 1, 'processes')
  read(group, 'repeat-' + profile, 1, 5, 'processes')
  for (const kind of ['burst', 'parallel', 'placement']) {
    const label = kind + '-' + profile
    read(label, label, kind === 'placement' ? 32 : 1, kind === 'placement' ? 6 : 1, kind)
  }
}
read('mixed-webrtc-quic', 'mixed-webrtc-quic', 1, 1)
if (existsSync(join(dir, 'host-ws.txt'))) {
  for (const profile of ['ws', 'webrtc', 'quic']) {
    read('host-' + profile, 'host-' + profile, 1, 1)
  }
}

const median = values => {
  if (values[0] === undefined) return ''
  values.sort((a, b) => a - b)
  const m = Math.floor(values.length / 2)
  return values.length % 2 ? values[m] : (values[m - 1] + values[m]) / 2
}
console.log(['scenario', 'benchmark', 'samples', ...fields].join(','))
for (const [id, samples] of rows) {
  console.log([id, samples.length, ...Array.from(fields, field => median(samples.map(s => s[field])))].join(','))
}
