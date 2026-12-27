// Puts bots from the bedrock-bot repository (dev branch) on an Endstone server and records how the server copes.
// node load.js --name base --bots 40 [--plugin file.so] [--order "goto..."|mix] [--seconds 60] [--server-cpus 0-3] [--bot-cpus 0-3] [--perf] [--setup "cmd;cmd"]
const { spawn, execSync } = require('node:child_process')
const fs = require('node:fs'), path = require('node:path')
const args = { name: 'run', bots: '20', seconds: '60', order: 'none', repo: path.resolve(__dirname, '../../bedrock-bot'), base: '/opt/srv/base', endstone: '/opt/es/bin/endstone', port: '19132', 'join-gap': '400', settle: '20', out: '/opt/srv/runs', programs: '1' }
for (let i = 2; i < process.argv.length; i++) { const k = process.argv[i].slice(2); const v = process.argv[i + 1]; if (v === undefined || v.startsWith('--')) args[k] = true; else { args[k] = v; i++ } }
const sleep = ms => new Promise(r => setTimeout(r, ms))
const say = s => console.log(`[${new Date().toISOString().slice(11, 19)}] ${s}`)
const n = Number(args.bots)
const dir = path.join(args.out, args.name)
fs.rmSync(dir, { recursive: true, force: true }); fs.mkdirSync(dir, { recursive: true })
const srv = path.join(dir, 'server')
const kids = []
process.on('exit', () => { for (const k of kids) try { process.kill(-k.pid, 'SIGKILL') } catch {} })
for (const s of ['SIGINT', 'SIGTERM']) process.on(s, () => process.exit(130))
const pin = (cpus, cmd) => cpus ? ['taskset', '-c', cpus, ...cmd] : cmd
function run (cmd, opt, log) {
  const c = spawn(cmd[0], cmd.slice(1), { ...opt, detached: true, stdio: ['pipe', 'pipe', 'pipe'] }); kids.push(c)
  c.log = ''; const f = fs.createWriteStream(log)
  for (const s of [c.stdout, c.stderr]) s.on('data', d => { c.log += d; f.write(d) })
  c.on('exit', (code, sig) => { c.done = code ?? sig })
  return c
}
const until = async (what, secs, f) => { for (const e = Date.now() + secs * 1000; ;) { const r = await f(); if (r) return r; if (Date.now() > e) throw new Error('timed out: ' + what); await sleep(200) } }
const threadTimes = pid => { const r = {}; for (const t of fs.readdirSync(`/proc/${pid}/task`)) try { const s = fs.readFileSync(`/proc/${pid}/task/${t}/stat`, 'utf8'); const m = s.match(/\((.*)\) (.*)/s); const f = m[2].split(' '); r[t] = { name: m[1], cpu: (Number(f[11]) + Number(f[12])) / 100 } } catch {} return r }
const procCpu = pid => Object.values(threadTimes(pid)).reduce((a, t) => a + t.cpu, 0)

;(async () => {
  execSync(`cp -r --reflink=auto ${args.base} ${srv} && rm -rf ${srv}/worlds ${srv}/plugins && mkdir -p ${srv}/plugins`)
  if (args.world) execSync(`mkdir -p ${srv}/worlds && cp -r ${args.world} ${srv}/worlds/bench`)
  let props = fs.readFileSync(`${srv}/server.properties`, 'utf8').replace(/^server-port=.*$/m, `server-port=${args.port}`)
  for (const kv of (args.props || '').split(',').filter(Boolean)) { const [k, v] = kv.split('='); props = props.replace(new RegExp(`^${k}=.*$`, 'm'), `${k}=${v}`) }
  fs.writeFileSync(`${srv}/server.properties`, props)
  if (args.plugin) for (const p of args.plugin.split(',')) fs.copyFileSync(p, `${srv}/plugins/${path.basename(p)}`)
  if (args.config) { fs.mkdirSync(`${srv}/plugins/bedrock_threads`, { recursive: true }); fs.copyFileSync(args.config, `${srv}/plugins/bedrock_threads/config.toml`) }
  const env = { ...process.env, BENCH_CSV: path.join(dir, 'ticks.csv') }
  const s = run(pin(args['server-cpus'], [args.endstone, '-s', srv, '-y', '--no-interactive']), { cwd: srv, env }, path.join(dir, 'server.log'))
  await until('server start', 60, () => { if (s.done !== undefined) throw new Error('server ended ' + s.done + '\n' + s.log.slice(-2000)); return /Server started/.test(s.log) })
  const pid = Number(execSync(`pgrep -f '^${srv}/bedrock_server'`).toString().trim().split('\n')[0])
  const tell = l => s.stdin.write(l + '\n')
  // --priority: the server goes before the bots when the cores are full, as if they ran on another machine
  if (args.priority) fs.writeFileSync(`/proc/${pid}/autogroup`, '-15')
  for (const c of (args.setup || '').split(';').filter(Boolean)) tell(c.trim())
  await sleep(1500)
  // The bots, as the console runs them: many in one program.
  const P = Number(args.programs)
  const groups = Array.from({ length: P }, () => [])
  for (let i = 0; i < n; i++) groups[i % P].push(`TestBot${i + 1}`)
  const all = []
  for (const [g, names] of groups.entries()) {
    const home = path.join(dir, `crowd${g}`); fs.mkdirSync(home)
    fs.writeFileSync(path.join(home, 'config.json'), JSON.stringify({ host: '127.0.0.1', port: Number(args.port), offline: true, autoRespawn: true, autoFood: false, autoChores: false, autoGear: false, maxBots: 500, reconnectSeconds: 5, joinSeconds: 120 }))
    const panel = 8440 + g
    const c = run(pin(args['bot-cpus'], [args.repo + '/target/release/bedrock-bot']), { cwd: home, env: { ...process.env, CONSOLE_PORT: String(panel), BOTCONSOLE_NO_WINDOW: '1' } }, path.join(home, 'console.log'))
    const base = `http://127.0.0.1:${panel}`
    const post = async (w, b) => (await fetch(base + w, { method: 'POST', headers: { 'x-panel': '1', 'content-type': 'application/json' }, body: JSON.stringify(b), signal: AbortSignal.timeout(30000) })).json()
    await until('console', 20, async () => (await fetch(base + '/api/state').catch(() => null))?.ok)
    for (const name of names) all.push({ name, home, post, c })
  }
  const spawned = b => { try { return fs.readFileSync(path.join(b.home, 'bots', b.name, 'bot.log'), 'utf8').includes('Spawned. ') } catch { return false } }
  const t0 = Date.now(); let started = 0
  // --order fan: each bot walks away from the middle in its own direction, --far blocks, as soon as it is in the game.
  // --spread n: they are put apart from each other first, up to n blocks from the middle.
  const start = i => { const a = i * 2.39996, r = Number(args.spread || 0) * Math.sqrt((i + 0.5) / n); return [Math.cos(a) * r, Math.sin(a) * r] }
  const walking = new Set(), put = new Map()
  const walk = async () => {
    for (const [i, b] of all.entries()) {
      if (walking.has(i) || i >= started || !spawned(b)) continue
      if (args.spread) {
        if (!put.has(i)) { put.set(i, Date.now()); tell(`effect ${b.name} resistance 30 5 true`); tell(`tp ${b.name} ${start(i).map(Math.round).join(' 180 ')}`) }
        if (Date.now() - put.get(i) < 8000) continue  // still falling
      }
      const a = i * 2.39996, far = Number(args.far || 400), o = args.spread ? start(i) : [103, -27]
      const r = await b.post(`/bot/${b.name}/command`, { name: 'goto', args: [o[0] + Math.cos(a) * far, o[1] + Math.sin(a) * far].map(x => String(Math.round(x))) }).catch(e => ({ error: String(e) }))
      if (!r.error) walking.add(i)
    }
  }
  let walks = args.order === 'fan'
  const walker = (async () => { while (walks) { await walk(); await sleep(500) } })()
  for (const [i, b] of all.entries()) {
    const r = await b.post('/api/start', { name: b.name, anyway: true }); if (r.error) say(`${b.name}: ${r.error}`)
    started++
    await sleep(Number(args['join-gap']))
    await until('room', 90, () => { if (s.done !== undefined) throw new Error('server died ' + s.done + '\n' + s.log.slice(-3000)); return all.slice(0, started).filter(x => !spawned(x)).length < Number(args.joining || 500) }).catch(e => { if (/died/.test(e)) throw e; say('slow to join') })
  }
  if (args.spread) tell('gamerule falldamage false')
  await until('all in', Number(args['all-in'] || 60), () => all.every(spawned)).catch(() => {})
  say(`${all.filter(spawned).length}/${n} bots in after ${((Date.now() - t0) / 1000).toFixed(0)} s`)
  // Where everyone is, from the server
  const where = async () => { const from = s.log.length; tell('querytarget @a'); await sleep(1500); return [...s.log.slice(from).replace(/^\[[^\]]*\]:? ?/gm, '').matchAll(/"position"\s*:\s*\{\s*"x"\s*:\s*([-\d.e]+),\s*"y"\s*:\s*([-\d.e]+),\s*"z"\s*:\s*([-\d.e]+)/g)].map(m => [Number(m[1]), Number(m[3])]) }
  const middle = v => { const f = k => v.map(p => p[k]).sort((x, y) => x - y)[v.length >> 1]; return [f(0), f(1)] }
  const spreadOut = (v, c) => { const q = v.map(p => Math.hypot(p[0] - c[0], p[1] - c[1])).sort((x, y) => x - y), near = v.map(p => v.filter(o => Math.hypot(p[0] - o[0], p[1] - o[1]) < 64).length - 1); return `${v.length} players, distance from the middle: half within ${q[v.length >> 1]?.toFixed(0)}, furthest ${q.at(-1)?.toFixed(0)} blocks; others within 64 blocks of each: ${(near.reduce((x, y) => x + y, 0) / v.length).toFixed(1)}` }
  // --order fan: each bot walks away from the middle in its own direction, --far blocks. --spread n: they are first put apart, n blocks around.
  const centre = args.spread ? [0, 0] : [103, -27]
  if (args.order === 'fan') say(`before: ${spreadOut(await where(), centre)}`)
  const file = ['none', 'fan'].includes(args.order) ? null : args.order
  if (file) for (const [i, b] of all.entries()) {
    const a = file === 'mix' ? [['mine', ['wood', '32']], ['mine', ['cobble', '64']], ['goto', [String((i * 37) % 200 - 100), String((i * 53) % 200 - 100)]], ['mine', ['dirt', '64']]][i % 4]
      : file === 'roam' ? ['goto', [String((i * 97) % 400 - 200), String((i * 61) % 400 - 200)]] : [file.split(' ')[0], file.split(' ').slice(1)]
    b.post(`/bot/${b.name}/command`, { name: a[0], args: a[1] }).then(r => r.error && say(`${b.name}: ${r.error}`)).catch(() => {})
  }
  for (const c of (args.after || '').split(';').filter(Boolean)) tell(c.trim())
  await sleep(Number(args.settle) * 1000)
  const from = Date.now() / 1000, a = threadTimes(pid), ba = all.length ? kids.slice(1).map(k => procCpu(k.pid)) : []
  if (args.perf) run(['/usr/lib/linux-tools/6.8.0-163-generic/perf', 'record', '-F', String(args.freq || 199), '-g', '--call-graph', args.perf === true ? 'fp' : args.perf, ...(args['perf-main'] ? ['-t', Object.entries(a).filter(([, v]) => v.name === 'MC_SERVER').sort((x, y) => y[1].cpu - x[1].cpu)[0][0]] : ['-p', String(pid)]), '-o', path.join(dir, 'perf.data'), 'sleep', String(args.seconds)], {}, path.join(dir, 'perf.log'))
  // --ab ["command|command"]: two settings in turn (x, y, y, x, …) for --block seconds each, to compare them in the same world with the
  // same bots. Worker threads on and off if no commands are given.
  const phases = [], B = Number(args.block || 3)
  // --at "10:command;20:command": commands for certain seconds of the measurement
  const later = (args.at || '').split(';').filter(Boolean).map(c => [Number(c.split(':')[0]), c.slice(c.indexOf(':') + 1)]), marks = []
  for (let i = 0; i < Number(args.seconds); i++) {
    for (const [t, c] of later) if (t === i) { tell(c); marks.push({ t: Date.now() / 1000, c }) }
    if (args.ab && i % B === 0) { const on = [0, 3].includes((i / B) % 4); tell(args.ab === true ? `threads ${on ? 'on' : 'off'}` : args.ab.split('|')[on ? 0 : 1]); phases.push({ on, t: Date.now() / 1000 }) }
    await sleep(1000); if (s.done !== undefined) throw new Error('server died: ' + s.done + '\n' + s.log.slice(-3000)) }
  walks = false
  const to = Date.now() / 1000, z = threadTimes(pid), bz = kids.slice(1, 1 + P).map(k => procCpu(k.pid)), wall = to - from
  const rows = fs.readFileSync(env.BENCH_CSV, 'utf8').trim().split('\n').slice(1).map(l => l.split(',').map(Number)).filter(r => r[0] >= from && r[0] <= to)
  const ms = rows.map(r => r[2]).sort((x, y) => x - y), q = p => ms[Math.min(ms.length - 1, Math.floor(p * ms.length))]
  // CPU time of the server thread per tick: unlike the tick's length, not affected by what else the machine runs
  const cpuPerTick = (x, y) => { const r = rows.filter(r => r[0] >= x && r[0] <= y); return (r.at(-1)[5] - r[0][5]) / (r.at(-1)[1] - r[0][1]) }
  if (args.ab) {
    const mean = v => v.reduce((x, y) => x + y, 0) / v.length
    for (const what of ['tick', 'cpu']) {
    phases.forEach(f => { f.ms = what === 'cpu' ? cpuPerTick(f.t + 0.7, f.t + B) : mean(rows.filter(r => r[0] > f.t + 0.7 && r[0] < f.t + B).map(r => r[2])) })
    // One difference per pair of neighbouring phases, so that slow changes of the world cancel out
    const d = []; for (let i = 0; i + 1 < phases.length; i += 2) { const [x, y] = [phases[i], phases[i + 1]]; d.push((x.on ? 1 : -1) * (y.ms - x.ms)) }
    const m = mean(d), se = Math.sqrt(mean(d.map(x => (x - m) ** 2)) / (d.length - 1))
    say(`AB ${what}: on ${mean(phases.filter(f => f.on).map(f => f.ms)).toFixed(1)} ms, off ${mean(phases.filter(f => !f.on).map(f => f.ms)).toFixed(1)} ms; saves ${m.toFixed(1)} ± ${se.toFixed(1)} ms (standard error, ${d.length} pairs): ${d.map(x => x.toFixed(1)).join(' ')}`)
    }
  }
  if (marks.length) [{ t: from, c: 'before' }, ...marks].forEach((m, i, all) => {
    const end = all[i + 1]?.t ?? to, r = rows.filter(r => r[0] >= m.t + 2 && r[0] <= end)
    if (r.length > 1) say(`${m.c}: ${cpuPerTick(m.t + 2, end).toFixed(1)} ms of CPU time per tick, ${((r.at(-1)[1] - r[0][1]) / (r.at(-1)[0] - r[0][0])).toFixed(1)} TPS, ${r.at(-1)[3]} players`)
  })
  if (args.order === 'fan') say(`after: ${spreadOut(await where(), centre)}`)
  const act = fs.readFileSync(env.BENCH_CSV, 'utf8').trim().split('\n').slice(1).map(l => l.split(',')).filter(r => r[4]).map(r => Number(r[4]))
  const by = {}
  for (const [t, v] of Object.entries(z)) { const d = v.cpu - (a[t]?.cpu || 0); const k = Number(t) === pid ? 'process' : v.name; (by[k] ||= []).push(d / wall * 100) }
  const result = { name: args.name, bots: n, players: rows.at(-1)?.[3], actors: act.at(-1), tps: (rows.at(-1)[1] - rows[0][1]) / (rows.at(-1)[0] - rows[0][0]), cpuPerTick: +cpuPerTick(from, to).toFixed(2), mspt: { mean: ms.reduce((x, y) => x + y, 0) / ms.length, p50: q(0.5), p95: q(0.95), max: ms.at(-1) },
    memoryMb: Math.round(Number(fs.readFileSync(`/proc/${pid}/status`, "utf8").match(/VmRSS:\s+(\d+)/)[1]) / 1024), serverCpuPct: Object.values(by).flat().reduce((x, y) => x + y, 0), threads: Object.fromEntries(Object.entries(by).map(([k, v]) => [k, v.filter(x => x > 0.5).map(x => +x.toFixed(1)).sort((x, y) => y - x)]).filter(([, v]) => v.length)), botCpuPct: bz.reduce((x, y, i) => x + y - (ba[i] || 0), 0) / wall * 100 }
  fs.writeFileSync(path.join(dir, 'result.json'), JSON.stringify(result, null, 1))
  say(JSON.stringify(result)); if (args.plugin) { tell('threads'); await sleep(300); say(s.log.split('\n').filter(l => /packets collected|Active with|VERIFY|Not active|LISTENER/.test(l)).join('\n')) }
  if (args.perf) await sleep(3000)
  tell('stop'); await until('stop', 30, () => s.done !== undefined).catch(() => say('server did not stop in 30 s'))
  say('server exit ' + s.done)
  const bad = s.log.split('\n').filter(l => /ERROR|WARN|CRIT|exception|crash|assert/i.test(l) && !/errorMessage=\(null\)|Contents of server|Content logging to console|STUN servers/.test(l)); if (bad.length) say('problems:\n' + bad.slice(0, 15).join('\n'))
  process.exit(0)
})().catch(e => { console.error(String(e.stack || e)); process.exit(1) })
