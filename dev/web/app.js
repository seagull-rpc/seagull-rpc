'use strict'

const byID = id => document.getElementById(id)
const sides = { app: 'Application', server: 'Server', client: 'Client', 'gateway.node': 'Node gateway', node: 'Node' }
const flows = { request: 'Request', reply: 'Response', incoming: 'Receive', outgoing: 'Send' }
const places = { local: 'On server', remote: 'On node', node: 'On node' }
const reasons = { no_nodes: 'no nodes connected', no_provider: 'no node offers the service', capacity: 'all slots occupied' }
const phases = {
  handshake: 'Handshake', bootstrap: 'Session setup', migration: 'Migration',
  args: 'Arguments', result: 'Result', encode: 'Serialization', decode: 'Deserialization',
  seal: 'Encryption', open: 'Decryption', compress: 'Compression', decompress: 'Decompression',
  'compress.off': 'Compression disabled', 'compress.pass': 'Compression skipped',
  'compress.fallback': 'Compressed frame discarded', 'decompress.pass': 'Uncompressed data',
  'decompress.off': 'Decompression disabled', rpc: 'RPC call', exchange: 'Wait for response',
  handler: 'Handler', 'frame.write': 'Frame write', 'socket.write': 'Socket write',
  'send.wait': 'Send queue', 'writer.wait': 'Wait for writer',
  'dispatch.wait': 'Wait for handler', 'event.wait': 'Event queue',
  'broadcast.header': 'Broadcast header', 'broadcast.reuse': 'Payload reuse',
  'broadcast.item': 'Event preparation',
}
const fmt = new Intl.NumberFormat('en-GB', { maximumFractionDigits: 2 })
const clock = new Intl.DateTimeFormat('en-GB', { hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3 })
const label = (names, value) => Object.hasOwn(names, value) ? names[value] : value
const join = parts => parts.filter(Boolean).join(' · ')
function duration(ns) {
  const n = Math.abs(ns)
  if (n >= 1e9) return fmt.format(ns / 1e9) + ' s'
  if (n >= 1e6) return fmt.format(ns / 1e6) + ' ms'
  if (n >= 1e3) return fmt.format(ns / 1e3) + ' µs'
  return fmt.format(ns) + ' ns'
}
function bytes(n) {
  if (!n) return '—'
  if (n < 1024) return fmt.format(n) + ' B'
  return n < 1048576 ? fmt.format(n / 1024) + ' KiB' : fmt.format(n / 1048576) + ' MiB'
}
function size(s) {
  return s.InputBytes || s.OutputBytes ? bytes(s.InputBytes) + ' → ' + bytes(s.OutputBytes) : '—'
}

// All labels and identifiers from both the SDK and OTLP remain plain text.
function el(tag, cls = '', ...children) {
  const node = document.createElement(tag)
  if (cls) node.className = cls
  node.append(...children)
  return node
}
function button(cls, text, click) {
  const node = el('button', cls, text)
  node.addEventListener('click', click)
  return node
}
function empty(title, hint) {
  return el('div', 'empty', el('h3', '', title), el('p', '', hint))
}

let index, selected = '', shown
let page = 'overview'
let live = true
let metrics = []
const expanded = new Set()
const detail = byID('detail')
const list = byID('list')

function filter() {
  const q = byID('query').value.trim().toLowerCase()
  return index.Traces.filter(t =>
    matches(q, t.Method, t.ID, t.UserID, t.Role, t.SessionID, t.ErrorID, t.Node, t.Transport) &&
    (!byID('errors').checked || t.Errors) &&
    (!byID('callbacks').checked || t.Callbacks || t.Related))
}
function item(t) {
  const row = button('item' + (t.Errors ? ' failed' : ''), '', () => select(t.ID))
  row.dataset.id = t.ID
  row.title = t.ID
  row.setAttribute('aria-current', String(selected === t.ID))
  row.append(
    el('span', 'line', el('strong', '', t.Method || 'RPC'), el('span', '', duration(t.DurationNS))),
    el('span', 'line muted',
      el('span', '', join([clock.format(t.StartUS / 1000), t.Transport])),
      el('code', '', t.ID.slice(0, 8))),
  )
  const info = join([t.Errors && 'Failed spans ' + t.Errors, t.Callbacks && 'Reverse calls ' + t.Callbacks, t.Related && 'Linked traces ' + t.Related])
  if (info) row.append(el('span', 'muted', info))
  return row
}
function renderList() {
  if (!index) return
  const rows = filter()
  const focused = list.contains(document.activeElement) && document.activeElement.dataset.id
  byID('total').textContent = rows.length + ' / ' + index.Traces.length
  byID('limits').textContent = join(['Sample ' + fmt.format(index.Sample * 100) + ' %',
    'Limit ' + index.MaxTraces, 'Evicted ' + index.Evicted, 'Dropped ' + index.Dropped])
  if (!rows.some(t => t.ID === selected)) {
    selected = rows[0]?.ID || ''
    clearDetail()
  }
  if (!rows.length) {
    const hint = index.Traces.length ? 'Try a different method or clear the filters.'
      : index.Sample ? 'Make an RPC call to see completed requests in the trace sample.'
        : 'Sampling is off. Check the protocol stages or change -dev-sample.'
    list.replaceChildren(empty('No requests', hint))
    detail.replaceChildren(empty('Request path', 'Select a request to see its spans and stage timings.'))
    return
  }
  const elements = rows.map(item)
  list.replaceChildren(...elements)
  if (focused) elements.find(e => e.dataset.id === focused)?.focus({ preventScroll: true })
  const current = rows.find(t => t.ID === selected)
  if (shown?.Spans !== current.Spans || shown?.Related !== current.Related) loadDetail()
}
function clearDetail() {
  cancel('detail')
  shown = undefined
  expanded.clear()
  detail.replaceChildren(empty('Loading…', 'Fetching trace spans.'))
}
function select(id, linked = false) {
  if (linked) {
    byID('query').value = ''
    byID('errors').checked = byID('callbacks').checked = false
  }
  if (id !== selected) {
    selected = id
    clearDetail()
  }
  if (linked && !index.Traces.some(t => t.ID === id)) {
    // A late outbox batch can reference a trace outside this snapshot.
    loadDetail()
  } else {
    renderList()
    if (linked) list.querySelector('[aria-current=true]')?.scrollIntoView({ block: 'nearest' })
  }
  if (linked || window.matchMedia('(max-width:890px)').matches) detail.scrollIntoView({ block: 'start' })
}

function links(refs) {
  const group = el('div', 'tags', 'Linked traces')
  const ids = new Set(refs.map(r => r.Trace))
  for (const id of ids) {
    const related = index.Traces.find(t => t.ID === id)
    const node = button('related', join([related?.Method, id.slice(0, 8)]), () => select(id, true))
    node.title = id
    group.append(node)
  }
  return group
}

// A parent may arrive later, remain unsampled or be missing. Render each
// span once, including cyclic parent references in imported telemetry.
function ordered(spans) {
  const children = new Map(spans.map(s => [s.ID, []]))
  const roots = []
  for (const s of [...spans].sort((a, b) => a.StartUS - b.StartUS)) {
    const siblings = children.get(s.Parent) || roots
    siblings.push(s)
  }
  const result = []
  const stack = [...roots, ...spans].reverse().map(s => [s, 0])
  while (stack.length) {
    const [s, depth] = stack.pop()
    const next = children.get(s.ID)
    if (!next) continue
    result.push([s, depth])
    children.delete(s.ID)
    for (let i = next.length - 1; i >= 0; i--) stack.push([next[i], depth + 1])
  }
  return result
}

function steps(s) {
  const box = el('div', 'steps', el('h3', '', join(['Span ' + s.ID, s.Items > 0 && 'Items ' + s.Items])))
  if (s.Node || s.UserID || s.SessionID || s.ErrorID) box.append(identityLinks(s))
  if (s.Attributes) box.append(attributesList(s.Attributes))
  if (!s.Steps?.length) {
    box.append(el('p', '', 'No individual stages were recorded for this span.'))
    return box
  }
  const line = (cls, ...cells) => el('div', cls, ...cells.map(c => el('span', '', c)))
  box.append(line('step head', 'Start', 'Stage', 'In → out', 'Duration'))
  for (const step of [...s.Steps].sort((a, b) => a.OffsetNS - b.OffsetNS)) {
    const name = el('span', '', label(phases, step.Stage), el('small', '',
      join([step.Stage, label(flows, step.Flow), step.Transport, step.Items > 1 && '×' + step.Items])))
    box.append(line('step', duration(step.OffsetNS), name, size(step), duration(step.DurationNS)))
  }
  if (s.Steps.some(step => step.OffsetNS < 0)) {
    box.append(el('p', '', 'A negative offset means the stage began before the span, as happens when an event waits in a queue.'))
  }
  return box
}

function spanRow(s, depth, left, width) {
  const row = el('button', 'row' + (s.Error ? ' failed' : ''))
  const path = el('span', 'path', el('span', 'chevron', '›'),
    el('span', '', el('strong', '', s.Method || 'RPC'), el('small', '', join([
      label(sides, s.Side), label({ client: 'call', server: 'handler', internal: 'operation' }, s.Kind), s.Transport, label(places, s.Execution), label(reasons, s.LocalReason),
      s.Node, s.Event, s.Error && 'Error',
    ]))))
  path.style.setProperty('--depth', depth)
  const bar = el('span', 'bar')
  bar.style.left = left + '%'
  bar.style.width = width + '%'
  bar.style.setProperty('--color', s.Error ? 'var(--red)' : s.Side === 'node' ? 'var(--purple)' : s.Kind === 'client' ? 'var(--teal)' : 'var(--blue)')
  row.append(path, el('span', 'lane', bar), el('span', 'duration', duration(s.DurationNS)))
  row.dataset.id = s.ID
  row.title = s.ID
  row.setAttribute('aria-expanded', String(expanded.has(s.ID)))
  row.addEventListener('click', () => {
    if (expanded.delete(s.ID)) row.nextElementSibling.remove()
    else {
      expanded.add(s.ID)
      row.after(steps(s))
    }
    row.setAttribute('aria-expanded', String(expanded.has(s.ID)))
  })
  return row
}
function timeline(spans) {
  const start = Math.min(...spans.map(s => s.StartUS))
  const offset = s => (s.StartUS - start) * 1000
  const total = Math.max(1, ...spans.map(s => offset(s) + s.DurationNS))
  const view = el('div', 'timeline', el('div', 'scale', el('span', '', 'Method and side'),
    el('div', '', el('span', '', '0'), el('span', '', duration(total))), el('span', '', 'Duration')))
  const rows = ordered(spans)
  let pos = 0
  function more() {
    const end = Math.min(rows.length, pos + 100)
    while (pos < end) {
      const [s, depth] = rows[pos++]
      view.append(spanRow(s, depth, offset(s) * 100 / total, s.DurationNS * 100 / total))
      if (expanded.has(s.ID)) view.append(steps(s))
    }
    if (pos < rows.length) {
      const next = button('action', 'Show more · remaining ' + (rows.length - pos), () => {
        next.remove()
        more()
      })
      view.append(next)
    }
  }
  more()
  return view
}
function renderDetail(data) {
  if (!data?.Spans?.length) {
    detail.replaceChildren(empty('Trace unavailable', 'The trace has yet to arrive or has been evicted from history.'))
    return
  }
  const t = data.Summary
  const header = el('div', 'detail-head', el('h2', '', t.Method || 'RPC'),
    t.Errors ? el('span', 'tag error', 'Failed spans ' + t.Errors) : el('span', 'tag ok', 'No errors'))
  if (navigator.clipboard) {
    const copy = button('action', 'Copy ID', async () => {
      try {
        await navigator.clipboard.writeText(t.ID)
        copy.textContent = 'Copied'
      } catch {
        copy.textContent = 'Copy the ID manually'
      }
    })
    header.append(copy)
  }
  const stat = (name, value) => el('div', '', el('small', '', name), el('b', '', value))
  detail.replaceChildren(header, el('div', 'muted', clock.format(t.StartUS / 1000) + ' · ', el('code', '', t.ID)),
    el('div', 'summary', stat('Request duration', duration(t.DurationNS)), stat('Transport', transport(t.Transport)),
      stat('Spans', t.Spans), stat('Reverse RPCs', t.Callbacks)))
  detail.append(identityLinks(t, true))
  const refs = [...(data.Related || []), ...data.Spans.flatMap(s => s.Links || [])].filter(r => r.Trace !== t.ID)
  if (refs.length) detail.append(links(refs))
  detail.append(el('h3', '', 'Request path'), el('p', '', 'Expand a span to see stage timings.'),
    timeline(data.Spans),
    el('p', 'note', 'The timeline depends on each peer’s clock. Nested and parallel stages overlap. A round trip includes writing the request and processing it on the other side.'))
  shown = t
}

const headers = [...byID('stages').querySelectorAll('th')].map(th => th.textContent)
const selectors = [['side', 'Side', sides], ['channel', 'Transport', {}], ['flow', 'Flow', flows]]
function options() {
  for (const [id, key, labels] of selectors) {
    const select = byID(id)
    const values = [...new Set(metrics.map(m => m[key]).filter(Boolean))].sort()
    const previous = select.value
    if (select.options.length === values.length + 1 && values.every((v, i) => select.options[i + 1].value === v)) continue
    select.replaceChildren(new Option('All', ''), ...values.map(v => new Option(label(labels, v), v)))
    if (values.includes(previous)) select.value = previous
  }
}
function renderMetrics() {
  const sort = byID('sort').value
  const filtered = metrics.filter(s => selectors.every(([id, key]) => !byID(id).value || byID(id).value === s[key]))
  const rows = filtered.sort((a, b) => b[sort] - a[sort]).map(s => {
    const path = join([label(sides, s.Side), s.Transport, label(flows, s.Flow)])
    const row = el('tr', '',
      el('td', '', label(phases, s.Stage), el('small', '', s.Stage)),
      el('td', '', path), el('td', '', fmt.format(s.Count)),
      ...[s.Mean, s.P95UpperNS, s.MaxNS, s.TotalNS].map(n => el('td', '', duration(n))),
      el('td', '', size(s)))
    for (const cell of row.cells) cell.dataset.label = headers[cell.cellIndex]
    return row
  })
  if (!rows.length) {
    const cell = el('td', 'muted', metrics.length ? 'Try different filters.' : 'No completed stages yet.')
    cell.colSpan = 8
    rows.push(el('tr', '', cell))
  }
  byID('metrics').replaceChildren(...rows)
}

const pending = new Map()
function cancel(key) {
  pending.get(key)?.abort()
  pending.delete(key)
}
function status(text, color) {
  const node = byID('status')
  node.textContent = text
  node.style.setProperty('--status', 'var(--' + color + ')')
}
async function request(key, path, show) {
  cancel(key)
  const controller = new AbortController()
  pending.set(key, controller)
  const timer = setTimeout(() => controller.abort(), 6000)
  try {
    const response = await fetch('/api/' + path, { signal: controller.signal })
    if (!response.ok && !(response.status === 404 && key === 'detail')) throw new Error('HTTP ' + response.status)
    const data = response.ok ? await response.json() : null
    if (pending.get(key) !== controller) return
    show(data)
    if (live) status('Live', 'teal')
    byID('problem').hidden = true
  } catch (error) {
    if (pending.get(key) !== controller) return
    if (error.name !== 'AbortError') console.error(error)
    status('Error', 'red')
    byID('problem').textContent = 'Could not refresh the data. Check that the local admin panel is running.'
    byID('problem').hidden = false
  } finally {
    clearTimeout(timer)
    if (pending.get(key) === controller) pending.delete(key)
  }
}
function loadDetail() {
  if (selected && !pending.has('detail')) request('detail', 'traces/' + encodeURIComponent(selected), renderDetail)
}

let timer
function loadMetrics() {
  return request('page', 'stages', data => {
    metrics = (data || []).map(s => ({ ...s, Mean: s.Count ? s.TotalNS / s.Count : 0 }))
    options()
    renderMetrics()
    byID('updated').textContent = 'Updated ' + clock.format(Date.now())
  })
}
