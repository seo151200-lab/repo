// Voice AI verbal-information oral assessment (voice/index.html).
// Stores each student's recording and the teacher's judgment in Upstash Redis
// (same KV_REST_API_* / UPSTASH_REDIS_REST_* variables as api/records.js).

const REDIS_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const TTL = 60 * 60 * 24 * 60; // 60 days after the last write
const MAX_AUDIO_B64 = 900 * 1024; // ~650 KB of audio (about 2 minutes at 32 kbps)

async function redis(commands) {
  const r = await fetch(REDIS_URL.replace(/\/$/, '') + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + REDIS_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(commands),
  });
  if (!r.ok) throw new Error('redis HTTP ' + r.status);
  return (await r.json()).map((x) => {
    if (x.error) throw new Error(x.error);
    return x.result;
  });
}

const clean = (v, n = 40) => String(v == null ? '' : v).slice(0, n);
const metaKey = (cls) => 'vai:meta:' + cls;
const audioKey = (cls, id) => 'vai:audio:' + cls + ':' + id;

function pickMeta(m) {
  // keep only known fields, bounded in size
  return {
    id: clean(m.id),
    user: clean(m.user),
    group: +m.group || 0,
    unit: +m.unit || 0,
    item: clean(m.item, 40),
    parts: Math.min(3, Math.max(1, +m.parts || 1)),
    transcript: clean(m.transcript, 3000),
    duration: Math.min(600, +m.duration || 0),
    mime: clean(m.mime, 60),
    attempt: +m.attempt || 1,
    at: +m.at || Date.now(),
  };
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!REDIS_URL || !REDIS_TOKEN) {
    res.status(503).json({ error: 'shared store not configured' });
    return;
  }
  try {
    if (req.method === 'GET') {
      const cls = clean(req.query.cls);
      if (req.query.audio) {
        const [a] = await redis([['GET', audioKey(cls, clean(req.query.audio))]]);
        if (!a) { res.status(404).json({ error: 'not found' }); return; }
        res.status(200).json(JSON.parse(a));
        return;
      }
      const [flat] = await redis([['HGETALL', metaKey(cls)]]);
      const items = [];
      for (let i = 0; flat && i < flat.length; i += 2) {
        try { items.push(JSON.parse(flat[i + 1])); } catch (e) { /* skip */ }
      }
      res.status(200).json({ items });
      return;
    }

    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? JSON.parse(req.body || '{}') : req.body || {};
      const cls = clean(b.cls);
      const mk = metaKey(cls);

      if (b.type === 'submit' && b.meta && b.meta.id && b.audio) {
        // one recording (string) or one per question (array, e.g. first + follow-up question)
        const parts = Array.isArray(b.audio) ? b.audio.slice(0, 3).map(String) : [String(b.audio)];
        if (parts.join('').length > MAX_AUDIO_B64) { res.status(413).json({ error: 'recording too long' }); return; }
        const meta = pickMeta(b.meta);
        meta.parts = parts.length;
        const stored = parts.length > 1 ? { mime: meta.mime, parts } : { mime: meta.mime, data: parts[0] };
        await redis([
          ['SET', audioKey(cls, meta.id), JSON.stringify(stored), 'EX', TTL],
          ['HSET', mk, meta.id, JSON.stringify(meta)],
          ['EXPIRE', mk, TTL],
        ]);
      } else if (b.type === 'grade' && b.id) {
        const [cur] = await redis([['HGET', mk, clean(b.id)]]);
        if (!cur) { res.status(404).json({ error: 'not found' }); return; }
        const m = JSON.parse(cur);
        const g = b.grade || {};
        m.grade = {
          level: ['full', 'partial', 'remedial'].includes(g.level) ? g.level : null,
          score: [1, 2, 3, 4].includes(+g.score) ? +g.score : null,
          checks: Array.isArray(g.checks) ? g.checks.slice(0, 10).map((x) => !!x) : [],
          comment: clean(g.comment, 600),
          redo: !!g.redo,
          by: clean(g.by),
          at: Date.now(),
        };
        await redis([['HSET', mk, m.id, JSON.stringify(m)]]);
      } else if (b.type === 'delete' && b.id) {
        await redis([['HDEL', mk, clean(b.id)], ['DEL', audioKey(cls, clean(b.id))]]);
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
