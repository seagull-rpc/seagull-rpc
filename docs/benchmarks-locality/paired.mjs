// Node 24. Keep the original run order. bench-matched.sh rotates the first
// generation each round, once per three rounds. Do not sort rows across runs.
import assert from 'node:assert/strict'
import { readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

const [dir, mode] = process.argv.slice(2)
if (!dir || !['timed', 'fixed'].includes(mode)) {
  throw Error('usage: node paired.mjs OUTPUT_DIR timed|fixed')
}
const fixed = mode === 'fixed'
const rounds = fixed ? 24 : 8
const cases = {
  'g1-local': [1, 'mono'], 'g2-local': [2, 'mono'],
  'g2-chat': [2, 'chat-callback'], 'g2-split': [2, 'auth-chat'],
  'g3-local': [3, 'mono'], 'g3-chat': [3, 'local-tree']
}
const series = {}
for (const [key, [generation, placement]] of Object.entries(cases)) {
  const source = readFileSync(join(dir, 'raw', 'disk-g' + generation + '.txt'), 'utf8')
  for (const storage of ['ram', 'sqlite']) {
    const pattern = 'BenchmarkMatched/' + storage + '/' + placement + '-8'
    const rows = source.split('\n').filter(line => line.split(/\s+/, 1)[0] === pattern)
    assert.equal(rows.length, rounds, pattern)
    const ns = rows.map(line => {
      const [, n, value, unit] = line.split(/\s+/)
      assert.equal(unit, 'ns/op')
      assert.ok(Number(value) > 0 && Number.isFinite(Number(value)))
      if (fixed) assert.equal(Number(n), 500, line)
      return Number(value)
    })
    if (storage === 'sqlite') series[key] = ns
  }
}

// Compute per-round differences and percentages before taking the median.
// A negative value means less time. The operations run sequentially in a
// round, so this analysis cannot eliminate changes during that round.
const diffs = {
  'g2-chat-vs-local': ['g2-chat', 'g2-local'],
  'g2-split-vs-local': ['g2-split', 'g2-local'],
  'g3-chat-vs-local': ['g3-chat', 'g3-local'],
  'g3-chat-vs-g2-chat': ['g3-chat', 'g2-chat'],
  'g3-chat-vs-g2-split': ['g3-chat', 'g2-split'],
  'g3-local-vs-g1-local': ['g3-local', 'g1-local']
}
const columns = Object.fromEntries(Object.entries(series).map(([key,v]) => [key+'-ns', v]))
for (const [label,[current,ref]] of Object.entries(diffs)) {
  columns[label+'-ns'] = series[current].map((v,i) => v - series[ref][i])
  columns[label+'-pct'] = series[current].map((v,i) => (v / series[ref][i] - 1) * 100)
}
function quantile(a, p) {
  const point = (a.length - 1) * p
  const i = Math.floor(point)
  return a[i] + (a[Math.ceil(point)] - a[i]) * (point - i)
}
const output = value => Number(value.toPrecision(12))
const headers = Object.keys(columns)
const pairs = [['round', 'order', ...headers]]
for (let i = 0; i < rounds; i++) {
  pairs.push([i+1, ['G1-G2-G3', 'G2-G3-G1', 'G3-G1-G2'][i%3], ...headers.map(k => output(columns[k][i]))])
}
const summary = [['metric','rounds','min','q1','median','q3','max','negative','equal','positive']]
for (const [name,values] of Object.entries(columns)) {
  const sorted = [...values].sort((a,b) => a-b)
  summary.push([name,rounds,...[0,0.25,0.5,0.75,1].map(p => output(quantile(sorted,p))),
    values.filter(v=>v<0).length,values.filter(v=>v===0).length,values.filter(v=>v>0).length])
}
for (const [name,records] of [['rounds',pairs],['paired',summary]]) {
  writeFileSync(join(dir,name+'.csv'),records.map(row=>row.join(',')).join('\n')+'\n')
}
console.log(rounds, 'rounds,', rounds * Object.keys(cases).length, 'SQLite samples')
