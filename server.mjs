// GoalGrid v2 — voice-first commitments ledger on phone-number identity.
// Login: phone + OTP (test build: master OTP 9898). People = connections added by number.
// Node + Hono + MongoDB Atlas + OpenAI (ear + brain). English UI, any-language speech.
import { Hono } from "hono";
import { bodyLimit } from "hono/body-limit";
import { secureHeaders } from "hono/secure-headers";
import { serve } from "@hono/node-server";
import { serveStatic } from "@hono/node-server/serve-static";
import { MongoClient, ObjectId } from "mongodb";
import crypto from "node:crypto";
import fs from "node:fs";

const MONGODB_URI = process.env.MONGODB_URI;
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const MASTER_OTP = process.env.MASTER_OTP || "9898"; // test build: works for every number
const PORT = Number(process.env.PORT || 8790);
if (!MONGODB_URI) { console.error("MONGODB_URI missing"); process.exit(1); }

const client = new MongoClient(MONGODB_URI, { serverSelectionTimeoutMS: 6000, connectTimeoutMS: 8000 });
try {
  await client.connect();
} catch (e) {
  console.error("MONGO UNREACHABLE:", e.message);
  console.error("Fix: MongoDB Atlas -> Network Access -> Allow access from anywhere (0.0.0.0/0)");
}
const db = client.db("goalgrid");
const U = db.collection("users");
const CN = db.collection("connections");
const T = db.collection("tasks");
const SESS = db.collection("sessions");
const CTR = db.collection("counters");
try {
  await U.createIndex({ phone: 1 }, { unique: true });
  await CN.createIndex({ owner: 1, peer: 1 }, { unique: true });
  await T.createIndex({ from: 1, updated_at: -1 });
  await T.createIndex({ to: 1, updated_at: -1 });
  await SESS.createIndex({ token: 1 }, { unique: true });
  await SESS.createIndex({ expires: 1 }, { expireAfterSeconds: 0 });
  await CTR.updateOne({ _id: "serial" }, { $setOnInsert: { seq: 0 } }, { upsert: true });
  console.log("Mongo connected (v2 schema)");
} catch (e) {
  console.error("MONGO INDEX SETUP SKIPPED (db unreachable):", e.message.slice(0, 100));
  // Self-heal: keep retrying until Atlas lets us in, then finish setup.
  const revive = setInterval(async () => {
    try {
      await client.connect();
      await db.command({ ping: 1 });
      await U.createIndex({ phone: 1 }, { unique: true });
      await CN.createIndex({ owner: 1, peer: 1 }, { unique: true });
      await SESS.createIndex({ token: 1 }, { unique: true });
      console.log("MONGO RECOVERED - GoalGrid fully live");
      clearInterval(revive);
    } catch (_) { /* still blocked; retry */ }
  }, 20000);
}

/* ---------- helpers ---------- */
const IST = "Asia/Kolkata";
const todayIST = () => new Date().toLocaleDateString("en-CA", { timeZone: IST });
const nowMs = () => Date.now();
const cleanText = (s, max = 300) => (typeof s === "string" ? s.replace(/\s+/g, " ").trim().slice(0, max) : "");
const cleanName = (s, max = 40) => (typeof s === "string" ? s.replace(/[<>]/g, "").replace(/\s+/g, " ").trim().slice(0, max) : "");

const buckets = new Map();
function allow(key, limit, winMs) {
  const now = Date.now();
  const arr = (buckets.get(key) || []).filter((t) => now - t < winMs);
  if (arr.length >= limit) { buckets.set(key, arr); return false; }
  arr.push(now); buckets.set(key, arr); return true;
}

function normPhone(raw) {
  if (typeof raw !== "string") return null;
  let d = raw.replace(/[^\d+]/g, "");
  const hadCC = d.startsWith("+") || d.startsWith("00");
  if (d.startsWith("+")) d = d.slice(1);
  if (d.startsWith("00")) d = d.slice(2);
  if (!hadCC) {
    if (d.startsWith("0") && d.length === 11) d = d.slice(1);
    if (d.length === 10) d = "91" + d;         // assume India only when no country code given
  }
  if (d.length < 11 || d.length > 15) return null;
  return "+" + d;
}
async function auth(c) {
  const m = (c.req.header("cookie") || "").match(/(?:^|;\s*)gg_t=([A-Za-z0-9-]+)/);
  if (!m) return null;
  const s = await SESS.findOne({ token: m[1] });
  if (!s) return null;
  return U.findOne({ _id: s.user });
}
const setSession = (c, token) =>
  c.header("Set-Cookie", `gg_t=${token}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=31536000`);

async function nextSerial() {
  const r = await CTR.findOneAndUpdate({ _id: "serial" }, { $inc: { seq: 1 } }, { upsert: true, returnDocument: "after" });
  return "GG-" + String((r?.seq ?? 0) + 100).padStart(4, "0");
}

async function ensureConnection(ownerId, peerId, labelForPeer, labelForOwner) {
  await CN.updateOne({ owner: ownerId, peer: peerId }, { $setOnInsert: { label: labelForPeer, created_at: nowMs() } }, { upsert: true });
  await CN.updateOne({ owner: peerId, peer: ownerId }, { $setOnInsert: { label: labelForOwner, created_at: nowMs() } }, { upsert: true });
}

async function snapshot(me) {
  const conns = await CN.find({ owner: me._id }).toArray();
  const peerIds = conns.map((c) => c.peer);
  const peers = peerIds.length ? await U.find({ _id: { $in: peerIds } }).toArray() : [];
  const peerById = Object.fromEntries(peers.map((p) => [String(p._id), p]));
  const tasks = await T.find({ $or: [{ from: me._id }, { to: me._id }] }).sort({ created_at: -1 }).limit(300).toArray();
  const displayName = (uid) => {
    if (String(uid) === String(me._id)) return me.name;
    const conn = conns.find((c) => String(c.peer) === String(uid));
    const u = peerById[String(uid)];
    return (conn && conn.label) || (u && u.registered && u.name) || (u && u.name) || "Someone";
  };
  return {
    ok: true,
    me: { id: String(me._id), name: me.name, phone: me.phone },
    connections: conns.map((c) => {
      const u = peerById[String(c.peer)];
      return {
        id: String(c.peer),
        name: displayName(c.peer),
        phone: u ? u.phone : "",
        registered: u ? !!u.registered : false,
      };
    }),
    tasks: tasks.map((t) => ({
      id: String(t._id), serial: t.serial,
      from_id: String(t.from), to_id: String(t.to),
      from_name: displayName(t.from), to_name: displayName(t.to),
      title: t.title, raw: t.raw || "", due: t.due || null, status: t.status,
      blocked: t.blocked ? 1 : 0, blocked_note: t.blocked_note || null,
      created_at: t.created_at, done_at: t.done_at || null,
      items: (t.items || []).map((i) => ({ id: i.id, txt: i.txt, done: i.done ? 1 : 0 })),
      nudgedAt: t.nudges || [],
    })),
    serverTime: nowMs(),
    today: todayIST(),
  };
}

/* ---------- OpenAI ear + brain ---------- */
async function transcribe(fileBuf, filename, names) {
  const fd = new FormData();
  fd.append("file", new Blob([fileBuf]), filename || "audio.m4a");
  fd.append("model", "gpt-4o-mini-transcribe");
  fd.append("prompt", `Task app. Contact names that may be spoken: ${names.join(", ")}. Speaker may talk in Hindi, Gujarati, or English.`);
  const r = await fetch("https://api.openai.com/v1/audio/transcriptions", {
    method: "POST", headers: { Authorization: `Bearer ${OPENAI_API_KEY}` }, body: fd,
  });
  if (!r.ok) throw new Error(`transcribe ${r.status}: ${(await r.text()).slice(0, 200)}`);
  return (await r.json()).text || "";
}

const BRAIN_SCHEMA = {
  name: "gg_intent", strict: true,
  schema: {
    type: "object", additionalProperties: false,
    properties: {
      intent: { type: "string", enum: ["assign", "question", "mark_done", "unclear"] },
      to_key: { type: ["string", "null"], description: "contact key like c2 for assign/mark_done/person-question, else null" },
      items: { type: "array", items: { type: "string" } },
      title: { type: ["string", "null"] },
      due: { type: ["string", "null"], description: "YYYY-MM-DD or null" },
      question_kind: { type: ["string", "null"], enum: ["person_pending", "who_late", "done_today", "my_work", "overall", null] },
      done_serial: { type: ["string", "null"] },
      say: { type: "string", description: "ONE short plain-English sentence to speak back; for unclear, one short question" },
    },
    required: ["intent", "to_key", "items", "title", "due", "question_kind", "done_serial", "say"],
  },
};

async function brain(text, me, snap) {
  const keyMap = {};
  snap.connections.forEach((p, i) => { keyMap["c" + (i + 1)] = p.id; });
  keyMap["me"] = snap.me.id;
  const contacts = snap.connections.map((p, i) => `c${i + 1} = ${p.name}`).join("\n") || "(no contacts yet)";
  const openList = snap.tasks.filter((t) => t.status === "open").slice(0, 30)
    .map((t) => `${t.serial} -> ${t.to_name}: ${t.title}${t.due ? ` (due ${t.due})` : ""}`).join("\n");
  const sys = `You are the brain of GoalGrid, a voice task ledger.
Today is ${todayIST()} (${new Date().toLocaleDateString("en-GB", { weekday: "long", timeZone: IST })}), timezone Asia/Kolkata.
The speaker is "${me.name}" (key "me"). They may speak Hindi, Gujarati, English, or a mix. Understand all.

SPEAKER'S CONTACTS (key = name):
${contacts}

OPEN TASKS (visible to speaker):
${openList || "(none)"}

Decide intent:
- "assign": speaker gives work to a contact. Set to_key to the contact KEY (like "c2"), matching the spoken name tolerantly (accents, mispronunciation, Hindi/Gujarati name forms). Use "me" only if they clearly assign to themselves. Extract items (short imperative English phrases, translate if needed), a short English title, and due date resolved to YYYY-MM-DD (Friday/kal/aaj/parso/next week etc.); null if none said.
- "question": status question. Set question_kind; set to_key when about one person ("what is left on Pratik's side" -> person_pending + that contact; "what is left on my side" -> my_work).
- "mark_done": something is finished; identify the serial from OPEN TASKS if possible.
- "unclear": genuinely cannot tell, or the name matches no contact — ask ONE short question in "say".
"say": ONE short friendly English sentence, specific.`;
  const r = await fetch("https://api.openai.com/v1/chat/completions", {
    method: "POST",
    headers: { Authorization: `Bearer ${OPENAI_API_KEY}`, "content-type": "application/json" },
    body: JSON.stringify({
      model: "gpt-4o-mini", temperature: 0, max_tokens: 500,
      response_format: { type: "json_schema", json_schema: BRAIN_SCHEMA },
      messages: [{ role: "system", content: sys }, { role: "user", content: text }],
    }),
  });
  if (!r.ok) throw new Error(`brain ${r.status}: ${(await r.text()).slice(0, 200)}`);
  const plan = JSON.parse((await r.json()).choices[0].message.content);
  if (plan.to_key && keyMap[plan.to_key]) plan.to_id = keyMap[plan.to_key];
  else if (plan.to_key) {
    const v = String(plan.to_key).toLowerCase();
    const hit = snap.connections.find((p) => p.name.toLowerCase() === v)
      || snap.connections.find((p) => v.includes(p.name.toLowerCase()) || p.name.toLowerCase().includes(v));
    plan.to_id = hit ? hit.id : null;
  } else plan.to_id = null;
  return plan;
}

function computeAnswer(kind, personId, snap) {
  const open = snap.tasks.filter((t) => t.status === "open");
  const late = open.filter((t) => t.due && t.due < todayIST());
  const doneToday = snap.tasks.filter((t) => t.status === "done" && t.done_at &&
    new Date(t.done_at).toLocaleDateString("en-CA", { timeZone: IST }) === todayIST());
  if (kind === "person_pending" && personId) {
    const rows = open.filter((t) => t.to_id === personId);
    const rl = rows.filter((t) => t.due && t.due < todayIST()).sort((a, b) => (a.due < b.due ? -1 : 1));
    const who = rows[0]?.to_name || snap.connections.find((p) => p.id === personId)?.name || "They";
    const say = rows.length
      ? `${who} has ${rows.length} pending${rl.length ? `, oldest ${Math.round((new Date(todayIST()) - new Date(rl[0].due)) / 86400000)} days late` : ""}. ${rows.map((r) => r.title).join(". ")}`
      : `${who} has nothing pending. All clear.`;
    return { say, rows };
  }
  if (kind === "my_work") {
    const rows = open.filter((t) => t.to_id === snap.me.id);
    return { say: rows.length ? `You have ${rows.length} on your side. ${rows.map((r) => r.title).join(". ")}` : "Nothing on your side. All clear.", rows };
  }
  if (kind === "done_today") return { say: doneToday.length ? `${doneToday.length} done today.` : "Nothing marked done today yet.", rows: doneToday };
  if (kind === "who_late") {
    const names = [...new Set(late.map((t) => t.to_name))];
    return { say: late.length ? `${names.join(" and ")} ${names.length > 1 ? "are" : "is"} late - ${late.length} overdue.` : "Nobody is late. All on track.", rows: late };
  }
  return { say: `${open.length} open, ${late.length} late, ${doneToday.length} done today.`, rows: open };
}

/* ---------- app ---------- */
const app = new Hono();
app.use("*", secureHeaders());
const jsonCap = bodyLimit({ maxSize: 64 * 1024, onError: (c) => c.json({ ok: false, error: "too big" }, 413) });
app.use("/api/*", (c, next) => (c.req.path === "/api/voice" ? next() : jsonCap(c, next)));
app.use("/api/voice", bodyLimit({ maxSize: 10 * 1024 * 1024, onError: (c) => c.json({ ok: false, error: "recording too long" }, 413) }));

// Login: phone + OTP. Test build: MASTER_OTP opens every number, no SMS is sent.
app.post("/api/auth", async (c) => {
  const b = await c.req.json().catch(() => ({}));
  if (b.action === "logout") {
    const m = (c.req.header("cookie") || "").match(/(?:^|;\s*)gg_t=([A-Za-z0-9-]+)/);
    if (m) await SESS.deleteOne({ token: m[1] });
    c.header("Set-Cookie", "gg_t=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0");
    return c.json({ ok: true });
  }
  const phone = normPhone(b.phone);
  if (!phone) return c.json({ ok: false, error: "enter a valid phone number" }, 400);
  if (b.action === "request") {
    if (!allow("otp:" + phone, 6, 60_000)) return c.json({ ok: false, error: "too fast - wait a minute" }, 429);
    return c.json({ ok: true, sent: true });
  }
  if (b.action === "verify") {
    if (String(b.otp || "").trim() !== MASTER_OTP) return c.json({ ok: false, error: "wrong OTP" }, 401);
    let u = await U.findOne({ phone });
    const name = cleanName(b.name);
    if (!u) {
      if (!name) return c.json({ ok: false, needName: true, error: "tell us your name" }, 400);
      const ins = await U.insertOne({ phone, name, registered: true, created_at: nowMs() });
      u = await U.findOne({ _id: ins.insertedId });
    } else if (!u.registered) {
      if (!name) return c.json({ ok: false, needName: true, error: "tell us your name" }, 400);
      await U.updateOne({ _id: u._id }, { $set: { registered: true, name } });
      u = await U.findOne({ _id: u._id });
    } else if (name) {
      await U.updateOne({ _id: u._id }, { $set: { name } });
      u.name = name;
    }
    const token = crypto.randomUUID();
    await SESS.insertOne({ token, user: u._id, created_at: nowMs(), expires: new Date(Date.now() + 90 * 24 * 3600 * 1000) });
    setSession(c, token);
    return c.json(await snapshot(u));
  }
  return c.json({ ok: false, error: "unknown action" }, 400);
});

app.get("/api/state", async (c) => {
  const me = await auth(c);
  if (!me) return c.json({ ok: false, error: "not signed in" }, 401);
  return c.json(await snapshot(me));
});

app.post("/api/update", async (c) => {
  const me = await auth(c);
  if (!me) return c.json({ ok: false, error: "not signed in" }, 401);
  const b = await c.req.json().catch(() => ({}));
  const now = nowMs();
  if (b.op === "addConnection") {
    if (!allow("conn:" + me._id, 5, 60_000)) return c.json({ ok: false, error: "too many adds - wait a minute" }, 429);
    const phone = normPhone(b.phone);
    const label = cleanName(b.name);
    if (!phone) return c.json({ ok: false, error: "enter a valid phone number" }, 400);
    if (phone === me.phone) return c.json({ ok: false, error: "that is your own number" }, 400);
    if (!label) return c.json({ ok: false, error: "name is needed" }, 400);
    let peer = await U.findOne({ phone });
    if (!peer) {
      const ins = await U.insertOne({ phone, name: label, registered: false, created_at: now });
      peer = await U.findOne({ _id: ins.insertedId });
    }
    await ensureConnection(me._id, peer._id, label, me.name);
    return c.json(await snapshot(me));
  }
  const t = (typeof b.cId === "string" && ObjectId.isValid(b.cId))
    ? await T.findOne({ _id: new ObjectId(b.cId), $or: [{ from: me._id }, { to: me._id }] })
    : null;
  if (!t) return c.json({ ok: false, error: "not found" }, 404);
  if (b.op === "toggleItem") {
    const items = t.items.map((i) => (i.id === b.itemId ? { ...i, done: !i.done } : i));
    const allDone = items.every((i) => i.done);
    await T.updateOne({ _id: t._id }, { $set: { items, status: allDone ? "done" : "open", done_at: allDone ? now : null, updated_at: now } });
  } else if (b.op === "markDone") {
    await T.updateOne({ _id: t._id }, { $set: { items: t.items.map((i) => ({ ...i, done: true })), status: "done", done_at: now, blocked: false, updated_at: now } });
  } else if (b.op === "nudge") {
    await T.updateOne({ _id: t._id }, { $push: { nudges: now }, $set: { updated_at: now } });
  } else if (b.op === "block") {
    await T.updateOne({ _id: t._id }, { $set: { blocked: true, blocked_note: cleanText(b.note, 200) || null, updated_at: now } });
  } else if (b.op === "unblock") {
    await T.updateOne({ _id: t._id }, { $set: { blocked: false, blocked_note: null, updated_at: now } });
  } else if (b.op === "deleteTask") {
    if (String(t.from) !== String(me._id)) return c.json({ ok: false, error: "only the creator can undo" }, 403);
    await T.deleteOne({ _id: t._id });
  } else {
    return c.json({ ok: false, error: "unknown op" }, 400);
  }
  return c.json(await snapshot(me));
});

// One voice endpoint: multipart audio OR JSON {text}.
app.post("/api/voice", async (c) => {
  const me = await auth(c);
  if (!me) return c.json({ ok: false, error: "not signed in" }, 401);
  if (!OPENAI_API_KEY) return c.json({ ok: false, error: "brain key not set on server" }, 500);
  if (!allow("v:" + me._id, 10, 60_000) || !allow("v:all", 60, 60_000))
    return c.json({ ok: false, error: "too fast - wait a minute" }, 429);
  let heard = "";
  try {
    const snapBefore = await snapshot(me);
    if ((c.req.header("content-type") || "").includes("multipart")) {
      const form = await c.req.formData();
      const f = form.get("audio");
      if (!f || typeof f === "string") return c.json({ ok: false, error: "no audio" }, 400);
      const buf = Buffer.from(await f.arrayBuffer());
      if (buf.length < 400) return c.json({ ok: false, error: "too short - hold and speak" }, 400);
      if (buf.length > 8 * 1024 * 1024) return c.json({ ok: false, error: "too long" }, 400);
      heard = await transcribe(buf, f.name || "audio.m4a", snapBefore.connections.map((p) => p.name));
    } else {
      const b = await c.req.json().catch(() => ({}));
      heard = cleanText(b.text, 600);
    }
    if (!heard.trim()) return c.json({ ok: false, error: "did not catch anything - try again" }, 400);

    const plan = await brain(heard, me, snapBefore);

    const items = (plan.items || []).map((x) => cleanText(x, 200)).filter(Boolean).slice(0, 8);
    if (plan.intent === "assign" && (!plan.to_id || !items.length)) {
      const who = cleanName(String(plan.to_key || "")) || "that person";
      return c.json({ ok: true, heard, kind: "unclear",
        say: !plan.to_id
          ? `I heard the work, but ${who} is not in your People yet - add them by phone number first.`
          : "I heard the name but not the work - say what they should do." });
    }
    if (plan.intent === "assign" && plan.to_id && items.length) {
      const serial = await nextSerial();
      const doc = {
        serial, from: me._id, to: new ObjectId(plan.to_id),
        title: cleanText(plan.title, 120) || items[0],
        raw: cleanText(heard, 500), due: /^\d{4}-\d{2}-\d{2}$/.test(plan.due || "") ? plan.due : null, status: "open",
        blocked: false, blocked_note: null, created_at: nowMs(), done_at: null, updated_at: nowMs(),
        items: items.map((x) => ({ id: crypto.randomUUID(), txt: x, done: false })), nudges: [],
      };
      await T.insertOne(doc);
      const snap = await snapshot(me);
      const toName = String(doc.to) === snap.me.id ? "you" : (snap.connections.find((p) => p.id === plan.to_id)?.name || "them");
      return c.json({ ok: true, heard, kind: "entry", say: plan.say, entryId: String(doc._id), serial, toName, snap });
    }
    if (plan.intent === "mark_done" && plan.done_serial) {
      const t = await T.findOne({ serial: plan.done_serial, status: "open", $or: [{ from: me._id }, { to: me._id }] });
      if (t) {
        await T.updateOne({ _id: t._id }, { $set: { items: t.items.map((i) => ({ ...i, done: true })), status: "done", done_at: nowMs(), updated_at: nowMs() } });
        return c.json({ ok: true, heard, kind: "done", say: plan.say || `${t.serial} stamped done.`, snap: await snapshot(me) });
      }
      return c.json({ ok: true, heard, kind: "unclear", say: "I could not find that task - say the person and the work." });
    }
    if (plan.intent === "question") {
      const ans = computeAnswer(plan.question_kind || "overall", plan.to_id, snapBefore);
      return c.json({ ok: true, heard, kind: "answer", say: ans.say, rows: ans.rows.slice(0, 6) });
    }
    return c.json({ ok: true, heard, kind: "unclear", say: plan.say || "Say who, what, and by when." });
  } catch (e) {
    console.error("voice error:", e.message);
    return c.json({ ok: false, heard, error: "the brain had trouble - try once more" }, 500);
  }
});

app.use("/*", serveStatic({ root: "./public" }));
app.get("/", (c) => c.html(fs.readFileSync("./public/index.html", "utf8")));

app.onError((err, c) => {
  console.error("unhandled:", err.message);
  const dbDown = /Server selection|tlsv1|topology|ECONNREFUSED|ETIMEDOUT/i.test(err.message || "");
  return c.json({ ok: false, error: dbDown
    ? "Database is unreachable. Owner: open MongoDB Atlas -> Network Access -> Allow access from anywhere."
    : "Something went wrong - try again." }, 503);
});
app.get("/api/health", async (c) => {
  try { await db.command({ ping: 1 }); return c.json({ ok: true, db: "up" }); }
  catch (e) { return c.json({ ok: false, db: "down", why: e.message.slice(0, 120) }, 503); }
});
serve({ fetch: app.fetch, port: PORT, hostname: "0.0.0.0" }, () => console.log(`GoalGrid v2 on :${PORT}`));
