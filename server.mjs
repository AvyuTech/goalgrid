// GoalGrid Smart — voice-first commitments ledger.
// Node + Hono + MongoDB Atlas + OpenAI (ear + brain). English UI, any-language speech.
import { Hono } from "hono";
import { serve } from "@hono/node-server";
import { serveStatic } from "@hono/node-server/serve-static";
import { MongoClient, ObjectId } from "mongodb";
import crypto from "node:crypto";
import fs from "node:fs";

const MONGODB_URI = process.env.MONGODB_URI;
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const PORT = Number(process.env.PORT || 8790);
if (!MONGODB_URI) { console.error("MONGODB_URI missing"); process.exit(1); }

const client = new MongoClient(MONGODB_URI);
await client.connect();
const db = client.db("goalgrid");
const W = db.collection("workspaces");
const M = db.collection("members");
const C = db.collection("commitments");
await M.createIndex({ token: 1 });
await M.createIndex({ ws: 1 });
await C.createIndex({ ws: 1, updated_at: -1 });
await W.createIndex({ code: 1 }, { unique: true });
console.log("Mongo connected");

/* ---------- helpers ---------- */
const IST = "Asia/Kolkata";
function todayIST() {
  return new Date().toLocaleDateString("en-CA", { timeZone: IST }); // YYYY-MM-DD
}
function nowMs() { return Date.now(); }
function makeCode() {
  const a = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";
  return Array.from(crypto.randomBytes(6)).map((b) => a[b % a.length]).join("");
}
function initialsOf(name) {
  const clean = String(name).replace(/[^\p{L}\p{N} ]/gu, "").trim();
  const parts = clean.split(/\s+/).filter(Boolean);
  return ((parts.length >= 2 ? parts[0][0] + parts[1][0] : clean.slice(0, 2)) || "??").toUpperCase();
}
const cleanName = (s, max = 40) => (typeof s === "string" ? s.replace(/[<>]/g, "").replace(/\s+/g, " ").trim().slice(0, max) : "");
const cleanText = (s, max = 300) => (typeof s === "string" ? s.replace(/\s+/g, " ").trim().slice(0, max) : "");

async function auth(c) {
  const cookie = c.req.header("cookie") || "";
  const m = cookie.match(/(?:^|;\s*)gg_t=([A-Za-z0-9-]+)/);
  if (!m) return null;
  return M.findOne({ token: m[1] });
}
function setSession(c, token) {
  c.header("Set-Cookie", `gg_t=${token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=31536000`);
}
function statusOf(cm) {
  if (cm.status === "done") return "done";
  if (cm.due && cm.due < todayIST()) return "late";
  return "wait";
}
function ageDays(cm) {
  if (!cm.due) return 0;
  return Math.round((new Date(todayIST() + "T00:00Z") - new Date(cm.due + "T00:00Z")) / 86400000);
}
async function snapshot(me) {
  const ws = await W.findOne({ _id: me.ws });
  const members = await M.find({ ws: me.ws }).project({ token: 0 }).toArray();
  const commitments = await C.find({ ws: me.ws }).sort({ created_at: -1 }).limit(200).toArray();
  return {
    ok: true,
    me: { id: String(me._id), name: me.name, role: me.role, initials: me.initials, is_boss: me.is_boss },
    ws: { name: ws?.name || "", code: ws?.code || "" },
    members: members.map((m) => ({ id: String(m._id), name: m.name, role: m.role || "", initials: m.initials, is_boss: m.is_boss ? 1 : 0 })),
    commitments: commitments.map((x) => ({
      id: String(x._id), serial: x.serial, from_id: String(x.from), to_id: String(x.to),
      title: x.title, raw: x.raw || "", due: x.due || null, status: x.status,
      blocked: x.blocked ? 1 : 0, blocked_note: x.blocked_note || null,
      created_at: x.created_at, done_at: x.done_at || null,
      items: (x.items || []).map((i) => ({ id: i.id, txt: i.txt, done: i.done ? 1 : 0 })),
      nudgedAt: x.nudges || [],
    })),
    serverTime: nowMs(),
  };
}
async function createEntry(me, toId, items, due, raw, titleHint) {
  const ws = await W.findOneAndUpdate({ _id: me.ws }, { $inc: { seq: 1 } }, { returnDocument: "after" });
  const serial = "GG-" + String(ws.seq).padStart(4, "0");
  const title = titleHint || (items.length > 1 ? `${items[0]} +${items.length - 1} more` : items[0]);
  const doc = {
    ws: me.ws, serial, from: me._id, to: new ObjectId(toId), title,
    raw: cleanText(raw, 500), due: due || null, status: "open", blocked: false, blocked_note: null,
    created_at: nowMs(), done_at: null, updated_at: nowMs(),
    items: items.map((t) => ({ id: crypto.randomUUID(), txt: cleanText(t, 200), done: false })),
    nudges: [],
  };
  await C.insertOne(doc);
  return doc;
}

/* ---------- OpenAI ear + brain ---------- */
async function transcribe(fileBuf, filename, memberNames) {
  const fd = new FormData();
  fd.append("file", new Blob([fileBuf]), filename || "audio.m4a");
  fd.append("model", "gpt-4o-mini-transcribe");
  fd.append("prompt", `Team task app. Team member names that may be spoken: ${memberNames.join(", ")}. The speaker may talk in Hindi, Gujarati, or English.`);
  const r = await fetch("https://api.openai.com/v1/audio/transcriptions", {
    method: "POST", headers: { Authorization: `Bearer ${OPENAI_API_KEY}` }, body: fd,
  });
  if (!r.ok) throw new Error(`transcribe ${r.status}: ${(await r.text()).slice(0, 200)}`);
  const j = await r.json();
  return j.text || "";
}

const BRAIN_SCHEMA = {
  name: "gg_intent",
  strict: true,
  schema: {
    type: "object", additionalProperties: false,
    properties: {
      intent: { type: "string", enum: ["assign", "question", "mark_done", "unclear"] },
      to_member_id: { type: ["string", "null"], description: "member id for assign/mark_done/person question, else null" },
      items: { type: "array", items: { type: "string" }, description: "task checklist in simple English (translate if needed), empty unless assign" },
      title: { type: ["string", "null"], description: "short English title of the ask, null unless assign" },
      due: { type: ["string", "null"], description: "YYYY-MM-DD or null" },
      question_kind: { type: ["string", "null"], enum: ["person_pending", "who_late", "done_today", "my_work", "overall", null] },
      done_serial: { type: ["string", "null"], description: "serial like GG-0104 of the entry being marked done, if identifiable" },
      say: { type: "string", description: "ONE short plain-English sentence to speak back. For unclear: a short question asking what is missing." }
    },
    required: ["intent", "to_member_id", "items", "title", "due", "question_kind", "done_serial", "say"],
  },
};

function resolveMember(val, snap) {
  if (!val) return null;
  const v = String(val).trim().toLowerCase();
  let hit = snap.members.find((m) => m.id === val);
  if (hit) return hit;
  hit = snap.members.find((m) => m.name.toLowerCase() === v);
  if (hit) return hit;
  hit = snap.members.find((m) => v.includes(m.name.toLowerCase()) || m.name.toLowerCase().includes(v));
  if (hit) return hit;
  return null;
}
async function brain(text, me, snap) {
  const keyMap = {};
  snap.members.forEach((m, i) => { keyMap["m" + (i + 1)] = m.id; });
  const team = snap.members.map((m, i) => `m${i + 1} = ${m.name}${m.role ? ` (${m.role})` : ""}`).join("\n");
  const openList = snap.commitments.filter((x) => x.status === "open").slice(0, 30)
    .map((x) => `${x.serial} -> ${snap.members.find((m) => m.id === x.to_id)?.name}: ${x.title}${x.due ? ` (due ${x.due})` : ""}`).join("\n");
  const sys = `You are the brain of GoalGrid, a voice task ledger for a small Indian team.
Today is ${todayIST()} (${new Date().toLocaleDateString("en-GB", { weekday: "long", timeZone: IST })}), timezone Asia/Kolkata.
The speaker is "${me.name}" (their member key is ${"m" + (snap.members.findIndex((m) => m.id === String(me._id)) + 1)}). They may speak Hindi, Gujarati, English, or a mix. Understand it.

TEAM MEMBERS (id = name):
${team}

OPEN ENTRIES:
${openList || "(none)"}

Decide the intent:
- "assign": speaker gives work to a team member. Set to_member_id to the member KEY (like "m2"), matching the spoken name tolerantly (accents, mispronunciation, Hindi/Gujarati forms of the name). NEVER assign to the speaker unless they clearly say "for me". Extract items (each a short imperative English phrase), a short title, and due date (resolve "Friday", "kal/tomorrow", "aaj/today", "parso", "next week" etc. to YYYY-MM-DD; null if none).
- "question": speaker asks about status. Set question_kind and to_member_id when about one person.
- "mark_done": speaker says some work is finished. Identify the entry serial from OPEN ENTRIES if possible.
- "unclear": genuinely cannot tell. Ask ONE short question in "say".
"say" must be ONE short English sentence, friendly and specific (e.g. "Entered for Pratik - 2 tasks by Friday." or "Pratik has 2 pending, oldest 6 days late.").
If the spoken name matches nobody on the team, use intent "unclear" and ask who they meant.`;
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
  const j = await r.json();
  const plan = JSON.parse(j.choices[0].message.content);
  if (plan.to_member_id && keyMap[plan.to_member_id]) plan.to_member_id = keyMap[plan.to_member_id];
  return plan;
}

async function computeAnswer(kind, personId, me, snap) {
  const open = snap.commitments.filter((x) => x.status === "open");
  const late = open.filter((x) => x.due && x.due < todayIST());
  const doneToday = snap.commitments.filter((x) => x.status === "done" && x.done_at && new Date(x.done_at).toLocaleDateString("en-CA", { timeZone: IST }) === todayIST());
  const nameOf = (id) => snap.members.find((m) => m.id === id)?.name || "Someone";
  if (kind === "person_pending" && personId) {
    const rows = open.filter((x) => x.to_id === personId);
    const rl = rows.filter((x) => x.due && x.due < todayIST());
    const oldest = rl.sort((a, b) => (a.due < b.due ? -1 : 1))[0];
    const say = rows.length
      ? `${nameOf(personId)} has ${rows.length} pending${oldest ? `, oldest ${Math.round((new Date(todayIST()) - new Date(oldest.due)) / 86400000)} days late` : ""}. ${rows.map((r) => r.title).join(". ")}`
      : `${nameOf(personId)} has nothing pending. All clear.`;
    return { say, rows };
  }
  if (kind === "done_today") return { say: doneToday.length ? `${doneToday.length} done today.` : "Nothing marked done today yet.", rows: doneToday };
  if (kind === "my_work") {
    const rows = open.filter((x) => x.to_id === String(me._id));
    return { say: rows.length ? `You have ${rows.length} on your page. ${rows.map((r) => r.title).join(". ")}` : "Nothing on your page.", rows };
  }
  if (kind === "who_late") {
    const names = [...new Set(late.map((x) => nameOf(x.to_id)))];
    return { say: late.length ? `${names.join(" and ")} ${names.length > 1 ? "are" : "is"} late - ${late.length} overdue.` : "Nobody is late. All on track.", rows: late };
  }
  return { say: `${open.length} open, ${late.length} late, ${doneToday.length} done today.`, rows: open };
}

/* ---------- app ---------- */
const app = new Hono();

app.post("/api/session", async (c) => {
  const b = await c.req.json().catch(() => ({}));
  if (b.action === "create") {
    const name = cleanName(b.name);
    if (!name) return c.json({ ok: false, error: "name required" }, 400);
    const code = makeCode();
    const ws = await W.insertOne({ name: cleanName(b.teamName) || "My team", code, seq: 100, created_at: nowMs() });
    const token = crypto.randomUUID();
    const mem = { ws: ws.insertedId, name, role: cleanName(b.role, 30), initials: initialsOf(name), is_boss: true, token, created_at: nowMs() };
    const ins = await M.insertOne(mem);
    setSession(c, token);
    return c.json(await snapshot({ ...mem, _id: ins.insertedId }));
  }
  if (b.action === "join") {
    const code = cleanName(b.code, 10).toUpperCase().replace(/[^A-Z0-9]/g, "");
    const name = cleanName(b.name);
    if (!code || !name) return c.json({ ok: false, error: "code and name required" }, 400);
    const ws = await W.findOne({ code });
    if (!ws) return c.json({ ok: false, error: "team code not found" }, 404);
    const token = crypto.randomUUID();
    let mem = await M.findOne({ ws: ws._id, name: new RegExp(`^${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`, "i"), token: null });
    if (mem) await M.updateOne({ _id: mem._id }, { $set: { token } });
    else {
      const ins = await M.insertOne({ ws: ws._id, name, role: cleanName(b.role, 30), initials: initialsOf(name), is_boss: false, token, created_at: nowMs() });
      mem = await M.findOne({ _id: ins.insertedId });
    }
    mem.token = token;
    setSession(c, token);
    return c.json(await snapshot(mem));
  }
  if (b.action === "logout") {
    c.header("Set-Cookie", "gg_t=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0");
    return c.json({ ok: true });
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
  const cm = b.cId && ObjectId.isValid(b.cId) ? await C.findOne({ _id: new ObjectId(b.cId), ws: me.ws }) : null;
  const now = nowMs();
  if (b.op === "toggleItem" && cm) {
    const items = cm.items.map((i) => (i.id === b.itemId ? { ...i, done: !i.done } : i));
    const allDone = items.every((i) => i.done);
    await C.updateOne({ _id: cm._id }, { $set: { items, status: allDone ? "done" : "open", done_at: allDone ? now : null, updated_at: now } });
  } else if (b.op === "markDone" && cm) {
    await C.updateOne({ _id: cm._id }, { $set: { items: cm.items.map((i) => ({ ...i, done: true })), status: "done", done_at: now, blocked: false, updated_at: now } });
  } else if (b.op === "nudge" && cm) {
    await C.updateOne({ _id: cm._id }, { $push: { nudges: now }, $set: { updated_at: now } });
  } else if (b.op === "block" && cm) {
    await C.updateOne({ _id: cm._id }, { $set: { blocked: true, blocked_note: cleanText(b.note, 200) || null, updated_at: now } });
  } else if (b.op === "unblock" && cm) {
    await C.updateOne({ _id: cm._id }, { $set: { blocked: false, blocked_note: null, updated_at: now } });
  } else if (b.op === "deleteEntry" && cm) {
    if (String(cm.from) !== String(me._id)) return c.json({ ok: false, error: "only the creator can undo" }, 403);
    await C.deleteOne({ _id: cm._id });
  } else if (b.op === "addPerson") {
    const name = cleanName(b.name);
    if (!name) return c.json({ ok: false, error: "name required" }, 400);
    const dupe = await M.findOne({ ws: me.ws, name: new RegExp(`^${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`, "i") });
    if (dupe) return c.json({ ok: false, error: "that name is already on the team" }, 400);
    await M.insertOne({ ws: me.ws, name, role: cleanName(b.role, 30), initials: initialsOf(name), is_boss: false, token: null, created_at: now });
  } else {
    return c.json({ ok: false, error: "unknown op" }, 400);
  }
  return c.json(await snapshot(me));
});

// The one voice endpoint: audio (multipart "audio") or JSON {text}.
app.post("/api/voice", async (c) => {
  const me = await auth(c);
  if (!me) return c.json({ ok: false, error: "not signed in" }, 401);
  if (!OPENAI_API_KEY) return c.json({ ok: false, error: "brain key not set on server" }, 500);
  let heard = "";
  const ctype = c.req.header("content-type") || "";
  const snapBefore = await snapshot(me);
  try {
    if (ctype.includes("multipart")) {
      const form = await c.req.formData();
      const f = form.get("audio");
      if (!f || typeof f === "string") return c.json({ ok: false, error: "no audio" }, 400);
      const buf = Buffer.from(await f.arrayBuffer());
      if (buf.length < 400) return c.json({ ok: false, error: "too short - hold and speak" }, 400);
      if (buf.length > 8 * 1024 * 1024) return c.json({ ok: false, error: "too long" }, 400);
      heard = await transcribe(buf, f.name || "audio.m4a", snapBefore.members.map((m) => m.name));
    } else {
      const b = await c.req.json().catch(() => ({}));
      heard = cleanText(b.text, 600);
    }
    if (!heard.trim()) return c.json({ ok: false, error: "did not catch anything - try again" }, 400);

    const plan = await brain(heard, me, snapBefore);

    if (plan.intent === "assign" && plan.to_member_id && plan.items?.length) {
      const validTo = resolveMember(plan.to_member_id, snapBefore);
      if (!validTo) return c.json({ ok: true, heard, kind: "unclear", say: plan.say || "Who is that for? Say the name again." });
      const items = plan.items.map((t) => cleanText(t, 200)).filter(Boolean).slice(0, 8);
      const doc = await createEntry(me, validTo.id, items, plan.due, heard, cleanText(plan.title, 120) || null);
      const snap = await snapshot(me);
      return c.json({ ok: true, heard, kind: "entry", say: plan.say, entryId: String(doc._id), serial: doc.serial, toName: validTo.name, snap });
    }
    if (plan.intent === "mark_done" && plan.done_serial) {
      const cm = await C.findOne({ ws: me.ws, serial: plan.done_serial, status: "open" });
      if (cm) {
        await C.updateOne({ _id: cm._id }, { $set: { items: cm.items.map((i) => ({ ...i, done: true })), status: "done", done_at: nowMs(), updated_at: nowMs() } });
        const snap = await snapshot(me);
        return c.json({ ok: true, heard, kind: "done", say: plan.say || `${cm.serial} stamped done.`, snap });
      }
      return c.json({ ok: true, heard, kind: "unclear", say: "I could not find that entry - say the person and the task." });
    }
    if (plan.intent === "question") {
      const qm = resolveMember(plan.to_member_id, snapBefore);
      const ans = await computeAnswer(plan.question_kind || "overall", qm ? qm.id : null, me, snapBefore);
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

serve({ fetch: app.fetch, port: PORT, hostname: "0.0.0.0" }, () => console.log(`GoalGrid Smart on :${PORT}`));
