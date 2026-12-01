// Shared store for the emotion-support dashboard (dashboard/index.html).
// Vercel serverless function backed by Upstash Redis (REST API, no npm packages).
// Needs KV_REST_API_URL + KV_REST_API_TOKEN (or UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN),
// which Vercel adds automatically when an Upstash Redis store is connected to the project.

const REDIS_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const TTL = 60 * 60 * 24 * 60; // keep class data for 60 days after the last write

async function redis(commands) {
  const r = await fetch(REDIS_URL.replace(/\/$/, '') + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + REDIS_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(commands),
  });
  if (!r.ok) throw new Error('redis HTTP ' + r.status);
  const out = await r.json();
  return out.map((x) => {
    if (x.error) throw new Error(x.error);
    return x.result;
  });
}

const clean = (v, n = 40) => String(v == null ? '' : v).slice(0, n);
const pairs = (flat) => {
  const o = [];
  for (let i = 0; flat && i < flat.length; i += 2) o.push([flat[i], flat[i + 1]]);
  return o;
};
const keys = (cls) => ({ recs: 'dibut:recs:' + cls, ts: 'dibut:ts:' + cls, lesson: 'dibut:lesson:' + cls });

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!REDIS_URL || !REDIS_TOKEN) {
    res.status(503).json({ error: 'shared store not configured' });
    return;
  }
  try {
    if (req.method === 'GET') {
      const k = keys(clean(req.query.cls));
      const [recs, ts, lesson] = await redis([['HGETALL', k.recs], ['HGETALL', k.ts], ['GET', k.lesson]]);
      const records = [];
      for (const [, v] of pairs(recs)) {
        try { records.push(JSON.parse(v)); } catch (e) { /* skip bad row */ }
      }
      const tstate = {};
      for (const [f, v] of pairs(ts)) {
        const i = f.indexOf('|');
        const lk = f.slice(0, i), user = f.slice(i + 1);
        try { (tstate[lk] = tstate[lk] || {})[user] = JSON.parse(v); } catch (e) { /* skip */ }
      }
      let les = null;
      try { les = lesson ? JSON.parse(lesson) : null; } catch (e) { les = null; }
      res.status(200).json({ records, tstate, lesson: les });
      return;
    }

    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? JSON.parse(req.body || '{}') : req.body || {};
      const k = keys(clean(b.cls));
      if (b.type === 'record' && b.rec && b.rec.id) {
        const v = JSON.stringify(b.rec);
        if (v.length > 4000) { res.status(413).json({ error: 'record too large' }); return; }
        await redis([['HSET', k.recs, clean(b.rec.id), v], ['EXPIRE', k.recs, TTL]]);
      } else if (b.type === 'delete' && b.id) {
        await redis([['HDEL', k.recs, clean(b.id)]]);
      } else if (b.type === 'tstate' && b.key && b.user) {
        await redis([['HSET', k.ts, clean(b.key, 10) + '|' + clean(b.user), JSON.stringify(b.value || {})], ['EXPIRE', k.ts, TTL]]);
      } else if (b.type === 'lesson' && b.lesson) {
        const u = +b.lesson.u, n = +b.lesson.n;
        if (!(u >= 1 && u <= 4 && n >= 1 && n <= 12)) { res.status(400).json({ error: 'bad lesson' }); return; }
        await redis([['SET', k.lesson, JSON.stringify({ u, n }), 'EX', TTL]]);
      } else if (b.type === 'clear' && b.lessonKey) {
        const lk = clean(b.lessonKey, 10);
        const [recs, ts] = await redis([['HGETALL', k.recs], ['HGETALL', k.ts]]);
        const recIds = pairs(recs).filter(([, v]) => {
          try { const r = JSON.parse(v); return r.u + '-' + r.n === lk; } catch (e) { return false; }
        }).map(([f]) => f);
        const tsFields = pairs(ts).map(([f]) => f).filter((f) => f.startsWith(lk + '|'));
        const cmds = [];
        if (recIds.length) cmds.push(['HDEL', k.recs, ...recIds]);
        if (tsFields.length) cmds.push(['HDEL', k.ts, ...tsFields]);
        if (cmds.length) await redis(cmds);
      } else {
        res.status(400).json({ error: 'bad request' });
        return;
      }
      res.status(200).json({ ok: true });
      return;
    }

    res.setHeader('Allow', 'GET, POST');
    res.status(405).json({ error: 'method not allowed' });
  } catch (e) {
    res.status(500).json({ error: String((e && e.message) || e) });
  }
};
