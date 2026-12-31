'use strict'

// Local projections only. Every string returned by the application is rendered
// as text, even if the source is a remote node.
const tabs = [...document.querySelectorAll('nav [data-view]')]
const cache = new Map()
const charts = { ws: 'WebSocket', quic: 'QUIC', webrtc: 'WebRTC' }
const levels = { ERROR: 'Error', WARN: 'Warning', INFO: 'Info', DEBUG: 'Debug' }
const events = { connect: 'Session setup', logout: 'Sign-out', login: 'Sign-in', role: 'Role change', disconnect: 'Session closed' }
const date = new Intl.DateTimeFormat('en-GB', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit', second: '2-digit' })
const matches = (q, ...fields) => !q || fields.some(field => String(field || '').toLowerCase().includes(q))
const identifier = id => id?.slice(0, 10) || '—'
const transport = name => label(charts, name) || '—'
const pills = (name, value) => el('div', 'stat', el('small', '', name), el('strong', '', String(value)))
const stamp = iso => !iso || iso.startsWith('0001-') ? 'now' : date.format(new Date(iso))
const field = (title, value) => el('div', 'field', el('small', '', title), el('code', '', value || '—'))
const tag = (text, cls = '') => el('span', 'tag ' + cls, text)
const badge = level => tag(label(levels, level), level === 'ERROR' ? 'error' : level === 'WARN' ? 'warn' : 'neutral')
const search = id => byID(id).value.trim().toLowerCase()
const card = (title, ...children) => el('div', 'card', el('div', 'card-head', el('h2', '', title)), ...children)

function link(text, view, term = '') {
  const a = el('a', 'jump', text)
  a.href = '#' + view + (term ? '/' + encodeURIComponent(term) : '')
  return a
}
function identityLinks(row, root = false) {
  const box = el('div', 'identity')
  if (row.SessionID) box.append(link('Session ' + identifier(row.SessionID), 'sessions', row.SessionID))
  if (row.UserID) box.append(link('User ' + row.UserID, 'sessions', row.UserID))
  if (row.Role) box.append(tag(row.Role, 'neutral'))
  if (row.Node) box.append(link('Node ' + row.Node, 'nodes', row.Node))
  if (row.ErrorID) box.append(link('Error ' + identifier(row.ErrorID), 'logs', row.ErrorID))
  if (root) box.append(link('Open logs', 'logs', row.ID))
  return box
}
function attributesList(attrs) {
  const box = el('div', 'fields')
  for (const [k, v] of Object.entries(attrs || {})) box.append(field(k, v))
  return box
}
function grid(headers, rows) {
  const title = el('tr', '', ...headers.map(text => el('th', '', text)))
  const body = el('tbody')
  for (const row of rows) {
    const cells = row.map((value, i) => {
      const td = el('td', '', value)
      td.dataset.label = headers[i]
      return td
    })
    body.append(el('tr', '', ...cells))
  }
  return el('div', 'grid-scroll', el('table', 'data', el('thead', '', title), body))
}

function drawOverview(d) {
  const stat = (title, value, detail, view, cls = '') => {
    const a = link('', view)
    a.className = 'statcard ' + cls
    a.append(el('span', 'line', title, el('span', 'arrow', '↗')), el('b', '', value), el('small', '', detail))
    return a
  }
  const summary = el('div', 'stats',
    stat('Active sessions', d.Sessions, 'Users ' + d.Users, 'sessions'),
    stat('Sampled requests', d.Traces, 'Reverse RPCs ' + d.Callbacks, 'traces'),
    stat('p95 duration', d.Traces ? duration(d.P95NS) : '—', 'From sampled traces', 'stages'),
    stat('Failed requests', d.Failures, d.Traces ? fmt.format(100 * d.Failures / d.Traces) + '% of sample' : 'Waiting for requests', 'traces/errors', d.Failures ? 'alert' : ''),
  )
  const plot = card('Request durations')
  plot.firstChild.append(link('View traces →', 'traces'))
  if (d.Recent.length) {
    const max = Math.max(1, ...d.Recent.map(q => q.DurationNS))
    const bars = el('div', 'bars')
    const hint = el('div', 'chart-caption')
    const show = q => hint.replaceChildren(el('code', '', q.Method), duration(q.DurationNS), el('span', 'muted', clock.format(q.StartUS / 1000)))
    for (const row of [...d.Recent].reverse()) {
      const a = link('', 'traces', row.ID)
      a.className = row.Errors ? 'sample error' : 'sample'
      a.title = join([row.Method, duration(row.DurationNS), clock.format(row.StartUS / 1000)])
      a.setAttribute('aria-label', a.title)
      a.style.setProperty('--height', (100 * row.DurationNS / max) + '%')
      a.addEventListener('focus', () => show(row))
      a.addEventListener('pointerenter', () => show(row))
      bars.append(a)
    }
    show(d.Recent[0])
    plot.append(el('div', 'muted', 'Latest requests by start time · ' + d.Recent.length), el('div', 'chart', el('div', 'axis', duration(max), el('span', '', '0')), bars), hint)
  } else {
    plot.append(empty('No completed traces', d.Sample ? 'Make an RPC call from the application to see its duration.' : 'Trace sampling is off. Counters and logs remain available.'))
  }
  const cluster = card('Connections')
  cluster.firstChild.append(link('Nodes →', 'nodes'))
  cluster.append(el('div', 'compact-stats', pills('Nodes online', d.Nodes), pills('Slots in use', d.Busy + ' / ' + d.Capacity)))
  cluster.append(el('h3', '', 'Active session transports'))
  for (const key of new Set(['ws', 'quic', 'webrtc', ...Object.keys(d.Routes)])) {
    const n = d.Routes[key] || 0
    const bar = el('div', 'progress')
    bar.style.setProperty('--width', 100 * n / (d.Sessions || 1) + '%')
    cluster.append(el('div', 'route', transport(key), bar, el('b', '', n)))
  }
  const methods = card('Methods by total time')
  methods.firstChild.append(link('All requests →', 'traces'))
  methods.append(d.Methods.length
    ? grid(['Method', 'Requests', 'Mean', 'Maximum'], d.Methods.map(row => [
      link(row.Name, 'traces', row.Name), row.Calls, duration(row.TotalNS / row.Calls), duration(row.MaxNS),
    ]))
    : empty('No measurements yet', 'Methods from sampled traces will appear here.'))
  const problems = card('Recent warnings and errors')
  problems.firstChild.append(link('Logs →', 'logs'))
  if (!d.Attention.length) problems.append(empty('No warnings in the log', 'Errors and warnings will appear here.'))
  for (const r of d.Attention) {
    const a = link('', 'logs', r.ErrorID || r.TraceID || r.Message)
    a.className = 'incident'
    a.append(badge(r.Level), el('span', '', r.Message, el('small', '', join([r.Service, r.Method, r.Node]))), el('small', '', clock.format(new Date(r.Time))))
    problems.append(a)
  }
  byID('overview').replaceChildren(summary, el('div', 'panels', plot, cluster, methods, problems),
    el('p', 'footer', 'Trace sampling rate ' + fmt.format(d.Sample * 100) + '% · Evicted ' + d.Evicted + ' · History is stored in this process’s memory.'))
}

const limits = { logs: 50, sessions: 50 }
function showRows(view, holder, title, items, makeRow, hint) {
  const open = new Set([...holder.querySelectorAll('details[open]')].map(r => r.dataset.key))
  const pane = card(title)
  pane.firstChild.append(tag(items.length, 'neutral'))
  if (!items.length) pane.append(empty('No entries', hint))
  for (const item of items.slice(0, limits[view])) {
    const [key, heading, contents] = makeRow(item)
    const entry = el('details', 'entry', el('summary', '', heading))
    entry.dataset.key = key
    function fill() {
      if (entry.open && entry.childElementCount === 1) entry.append(contents())
    }
    entry.addEventListener('toggle', fill)
    if (open.has(key)) {
      entry.open = true
      fill()
    }
    pane.append(entry)
  }
  if (items.length > limits[view]) {
    pane.append(button('action more', 'Show more ' + Math.min(50, items.length - limits[view]), () => {
      limits[view] += 50
      showRows(view, holder, title, items, makeRow, hint)
    }))
  }
  holder.replaceChildren(pane)
}

function drawLogs(rows) {
  const sources = [...new Set(rows.map(r => r.Side).filter(Boolean))].sort()
  const select = byID('logSide')
  const prev = select.value
  select.replaceChildren(new Option('All sources', ''), ...sources.map(k => new Option(label(sides, k), k)))
  if (sources.includes(prev)) select.value = prev
  const q = search('logQuery')
  const level = byID('level').value
  const filtered = rows.filter(r => (!level || r.Level === level) && (!select.value || select.value === r.Side) &&
    matches(q, r.Message, r.Service, r.Method, r.UserID, r.SessionID, r.TraceID, r.SpanID, r.ErrorID, r.Role, r.Node, r.Transport, ...Object.values(r.Attributes || {})))
  showRows('logs', byID('logContent'), 'Events and errors', filtered, r => {
    const heading = el('div', 'log-head',
      el('time', '', clock.format(new Date(r.Time))), badge(r.Level),
      el('span', 'message', r.Message, el('small', '', join([r.Service, r.Method, r.Node]))),
      el('span', 'muted', label(sides, r.Side)), el('code', '', identifier(r.ErrorID || r.TraceID)))
    return [join([r.Time, r.SpanID, r.Message]), heading, () => {
      const details = el('div', 'inside', el('p', '', join([stamp(r.Time), r.Service, r.Method, r.Node, transport(r.Transport)])))
      const links = el('div', 'identity')
      if (r.TraceID) links.append(link('Open trace →', 'traces', r.TraceID))
      if (r.SessionID) links.append(link('Open session →', 'sessions', r.SessionID))
      if (r.Node) links.append(link('View node →', 'nodes', r.Node))
      details.append(links)
      const fields = el('div', 'fields')
      for (const [title, value] of [['Trace', r.TraceID], ['Span', r.SpanID], ['Error', r.ErrorID], ['Session', r.SessionID], ['User', r.UserID], ['Role', r.Role]]) {
        if (value) fields.append(field(title, value))
      }
      details.append(fields, attributesList(r.Attributes))
      return details
    }]
  }, rows.length ? 'Try a different search or log level.' : 'Channel logs, service logs, and RPC errors will appear here.')
}

function drawSessions(rows) {
  const q = search('sessionQuery')
  const state = byID('sessionState').value
  const filtered = [...rows].reverse().filter(r => (!state || r.State === state) &&
    (matches(q, r.ID, r.UserID, r.Role, r.Transport, transport(r.Transport)) ||
      r.Events.some(e => matches(q, e.UserID, e.Role)) || r.Paths.some(p => matches(q, p.Transport))))
  showRows('sessions', byID('sessionContent'), 'Sessions and role changes', filtered, r => {
    const active = r.State === 'active'
    const heading = el('div', 'session-head',
      el('span', '', el('code', '', identifier(r.ID)), el('small', '', stamp(r.StartedAt))),
      el('span', 'message', r.Side === 'gateway.node' ? 'Node ' + r.UserID : r.UserID || 'Guest', el('small', '', r.Role || '—')),
      el('span', 'muted', label(sides, r.Side)), el('span', '', transport(r.Transport)),
      tag(active ? 'Active' : 'Closed', active ? 'ok' : 'neutral'))
    return [r.ID, heading, () => {
      const info = el('div', 'inside', field('Telemetry session ID', r.ID),
        el('div', 'identity', link('Session requests →', 'traces', r.ID), link('Session logs →', 'logs', r.ID)))
      const paths = el('div', '', el('h3', '', 'Channel routes'))
      for (const p of r.Paths) {
        paths.append(el('div', 'event', tag(transport(p.Transport), 'ok'), el('span', '', join(['№ ' + p.Epoch, stamp(p.StartedAt) + ' – ' + stamp(p.EndedAt)]))))
      }
      const history = el('div', '', el('h3', '', 'Session events'))
      for (const item of r.Events) {
        const event = el('div', 'event', el('time', '', stamp(item.At)), el('span', '', join([label(events, item.Kind), item.Role])))
        if (item.UserID) event.append(link(item.UserID, r.Side === 'gateway.node' ? 'nodes' : 'traces', item.UserID))
        history.append(event)
      }
      info.append(el('div', 'split', paths, history))
      return info
    }]
  }, rows.length ? 'Try different filters. Newer sessions may have displaced this history.' : 'History begins when the first client or node connects.')
}

function drawNodes(rows) {
  const list = byID('nodes')
  const term = route()[1]
  const nodes = rows.filter(r => !term || r.ID === term)
  const heading = el('div', 'line', el('h2', '', 'Connected nodes'), tag(nodes.length, 'neutral'))
  if (term) heading.append(link('Show all', 'nodes'))
  list.replaceChildren(heading)
  if (!nodes.length) {
    list.append(empty('No connected nodes', 'The gateway updates this list as nodes register and disconnect.'))
  }
  for (const r of nodes) {
    const pane = card(r.ID)
    pane.firstChild.append(tag(transport(r.Transport), 'ok'))
    pane.append(el('div', 'compact-stats', pills('Slots in use', r.Busy + ' / ' + r.Capacity), pills('Calls', fmt.format(r.Calls)), pills('Version', r.Version || '—')))
    pane.append(el('h3', '', 'Services'), el('div', 'identity', ...(r.Services || []).map(name => link(name, 'traces', name + '.'))))
    const links = el('div', 'identity', link('Node requests →', 'traces', r.ID), link('Logs →', 'logs', r.ID))
    if (r.SessionID) links.append(link('Gateway session →', 'sessions', r.SessionID))
    pane.append(links)
    list.append(pane)
  }
}

function drawKeys(rows) {
  const list = byID('keys')
  const scopes = new Map()
  for (const key of rows) {
    if (!scopes.has(key.Scope)) scopes.set(key.Scope, [])
    scopes.get(key.Scope).push(key)
  }
  list.replaceChildren(el('p', 'helper', 'These are SHA-256 fingerprints of public keys the server verified at startup. Rotate the key pair with the CLI and restart the server to see the new generation.'))
  for (const [scope, history] of scopes) {
    const pane = card(label({ clients: 'Client key', nodes: 'Node key' }, scope))
    const ordered = [...history].sort((a, b) => b.Generation - a.Generation)
    const make = (r, index) => [
      '№ ' + r.Generation,
      tag(index === 0 ? 'Current' : 'Previous', index === 0 ? 'ok' : 'neutral'),
      el('code', 'fingerprint', r.Fingerprint),
    ]
    let count = 25
    const render = () => {
      pane.querySelector('.grid-scroll')?.remove()
      pane.querySelector('.more')?.remove()
      pane.append(grid(['Generation', 'State', 'SHA-256 fingerprint'], ordered.slice(0, count).map(make)))
      if (count < ordered.length) pane.append(button('action more', 'Show previous', () => { count += 25; render() }))
    }
    render()
    list.append(pane)
  }
  if (!rows.length) list.append(empty('No key history', 'The standard Seagull channel reports public key fingerprints at startup.'))
}

function drawCounters(rows) {
  const pane = byID('counters')
  pane.replaceChildren()
  if (rows.length) pane.append(el('h2', '', 'Service counters'),
    el('div', 'compact-stats', ...rows.map(row => pills(join([row.Service, row.Name]), fmt.format(row.Value)))))
}
const renderers = { overview: drawOverview, logs: drawLogs, sessions: drawSessions, nodes: drawNodes, keys: drawKeys, metrics: drawCounters }
const paths = { logs: 'logQuery', sessions: 'sessionQuery', traces: 'query' }

function route() {
  const [name, raw] = location.hash.slice(1).split('/')
  if (!tabs.some(tab => tab.dataset.view === name)) return ['overview', '']
  try { return [name, decodeURIComponent(raw || '')] } catch { return [name, ''] }
}

function loadView(name, force) {
  const draw = renderers[name]
  if (force && cache.has(name)) draw(cache.get(name))
  if (!live && cache.has(name)) return
  return request(name === 'metrics' ? 'counters' : 'page', name, data => {
    const before = cache.get(name)
    if (!before || JSON.stringify(before) !== JSON.stringify(data)) {
      cache.set(name, data)
      draw(data)
    }
  })
}
async function refresh(force = false) {
  clearTimeout(timer)
  cancel('page')
  cancel('counters')
  if ((!force && !live) || document.hidden) return
  if (page === 'traces') {
    if (force && index) renderList()
    if (live || !index) await request('page', 'traces', data => {
      const changed = JSON.stringify(index) !== JSON.stringify(data)
      index = data
      if (changed || !shown) renderList()
      else if (selected) {
        const current = index.Traces.find(t => t.ID === selected)
        if (current && (current.Spans !== shown.Spans || current.Related !== shown.Related)) loadDetail()
      }
    })
  } else if (page === 'stages') {
    await Promise.all([loadView('metrics', force), live || !metrics.length ? loadMetrics() : null])
  } else await loadView(page, force)
  if (live && !document.hidden && !pending.has('page')) {
    clearTimeout(timer)
    timer = setTimeout(refresh, 2000)
  }
}

function navigate() {
  const [name, term] = route()
  cancel('detail')
  page = name
  for (const tab of tabs) {
    const active = tab.dataset.view === name
    byID(tab.dataset.view).hidden = !active
    tab.setAttribute('aria-pressed', String(active))
    if (active) {
      byID('title').textContent = tab.textContent
      document.title = tab.textContent + ' · Seagull'
      if (window.matchMedia('(max-width: 1080px)').matches) tab.scrollIntoView({ block: 'nearest', inline: 'center' })
    }
  }
  if (paths[name]) byID(paths[name]).value = term
  if (name === 'traces') {
    byID('errors').checked = term === 'errors'
    if (term === 'errors') byID('query').value = ''
    byID('callbacks').checked = false
  }
  if (name === 'logs') byID('level').value = byID('logSide').value = ''
  if (name === 'sessions') byID('sessionState').value = ''
  if (name in limits) limits[name] = 50
  window.scrollTo(0, 0)
  refresh(true)
}
for (const tab of tabs) {
  tab.addEventListener('click', () => {
    const next = '#' + tab.dataset.view
    if (location.hash === next) navigate()
    else location.hash = next
  })
}
for (const id of ['query', 'errors', 'callbacks']) byID(id).addEventListener('input', renderList)
byID('filters').addEventListener('change', renderMetrics)
for (const id of ['sessionState', 'sessionQuery', 'logQuery', 'level', 'logSide']) {
  byID(id).addEventListener('input', () => {
    limits[page] = 50
    if (cache.has(page)) renderers[page](cache.get(page))
  })
}
byID('host').textContent = location.host
byID('live').addEventListener('click', () => {
  live = !live
  byID('live').setAttribute('aria-pressed', String(!live))
  byID('live').textContent = live ? 'Pause' : 'Resume'
  byID('live').title = live ? 'Pause updates' : 'Resume updates'
  if (!live) {
    cancel('detail')
    status('Paused', 'muted')
  }
  refresh()
})
document.addEventListener('visibilitychange', () => refresh())
window.addEventListener('hashchange', navigate)
navigate()
