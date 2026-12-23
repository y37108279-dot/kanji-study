'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { URL } = require('node:url');
const crypto = require('node:crypto');
const WebSocket = require('ws');
const { MongoClient } = require('mongodb');
const QUESTION_BANK = require('./questions.json');

const PORT = Number(process.env.PORT || 10000);
const INDEX = path.join(__dirname, 'index.html');
const MAX_CHAT = 140;
const MATCH_MS = 60_000;
const START_DELAY_MS = 3_000;
const players = new Map(); // playerId -> { ws, id, name, lastChatAt }
const waiting = [];
const matches = new Map();
const recentChat = [];
const tempVerifiedPlayers = new Map();
// Account and learning data are cached in memory and persisted to MongoDB when configured.
const users = new Map(); // username -> user
const sessions = new Map(); // SHA-256 token hash -> { userId, expiresAt }
const profiles = new Map();
const studyRecords = new Map();
const rewardEvents = new Set();
const userAchievements = new Map();
const privateRooms = new Map();
const roomGames = new Map();
const bossBattles = new Map();
const userById = new Map();
const achievementCatalog = [
  ['first10','初めての一歩','10問回答'],['hundred','百戦錬磨','100問回答'],['perfect10','正確無比','10問連続正解'],
  ['streak7','継続の達人','7日連続学習'],['firstWin','初勝利','対戦で初勝利'],['boss1','魔王討伐者','ボスを初討伐'],['collector','漢字博士','100種類の漢字を正解']
];
function getProfile(id) { if (!profiles.has(id)) profiles.set(id,{id,username:userById.get(id)?.username||'',rating:1000,xp:0,level:1,wins:0,matches:0,correct:0,answered:0,equippedTitle:null}); return profiles.get(id); }
function addXp(id, amount, eventId) { if (rewardEvents.has(eventId)) return; rewardEvents.add(eventId); const p=getProfile(id); p.xp+=amount; p.level=1+Math.floor(Math.sqrt(p.xp/100)); if(dbReady){void collections.rewardEvents.updateOne({_id:String(eventId)},{$setOnInsert:{createdAt:new Date(),userId:id}},{upsert:true}).catch(err=>console.error('reward event save:',err.message));void persistProfile(id).catch(err=>console.error('profile save:',err.message));} }
function safeUser(u) { return {id:u.id,username:u.username}; }
function getSessionUser(req) { const raw=String(req.headers.cookie||'').split(';').map(x=>x.trim()).find(x=>x.startsWith('kanken_session=')); const token=raw?.slice('kanken_session='.length); const tokenHash=token&&crypto.createHash('sha256').update(token).digest('hex'); const session=tokenHash&&sessions.get(tokenHash); if(!session)return null; if(session.expiresAt<=Date.now()){sessions.delete(tokenHash);if(dbReady)void collections.sessions.deleteOne({_id:tokenHash}).catch(()=>{});return null;} return userById.get(session.userId)||null; }
function readBody(req) { return new Promise((resolve,reject)=>{let data='';req.on('data',c=>{data+=c;if(data.length>10000){reject(new Error('too_large'));req.destroy();}});req.on('end',()=>{try{resolve(data?JSON.parse(data):{});}catch{reject(new Error('invalid_json'));}});req.on('error',reject);}); }
function json(res,status,data,extra={}) { res.writeHead(status,{'content-type':'application/json; charset=utf-8','cache-control':'no-store','x-content-type-options':'nosniff',...extra});res.end(JSON.stringify(data)); }
function awardAchievement(id,key) { const set=userAchievements.get(id)||new Set();if(set.has(key))return;set.add(key);userAchievements.set(id,set);if(dbReady)void persistProfile(id).catch(err=>console.error('achievement save:',err.message)); }
function checkAchievements(id) { const p=getProfile(id); if(p.answered>=10)awardAchievement(id,'first10');if(p.answered>=100)awardAchievement(id,'hundred');if(p.wins>=1)awardAchievement(id,'firstWin');if(p.correct>=100)awardAchievement(id,'collector'); }
const MONGODB_URI = process.env.MONGODB_URI || '';
const MONGODB_DB_NAME = process.env.MONGODB_DB_NAME || 'kanken';
const SESSION_TTL_MS = 30 * 24 * 60 * 60 * 1000;
let mongoClient = null;
let mongoDb = null;
let collections = null;
let dbReady = false;

function profileDocument(profile) {
  return {
    _id: profile.id,
    username: profile.username || userById.get(profile.id)?.username || '',
    rating: Number(profile.rating ?? 1000),
    xp: Number(profile.xp || 0),
    level: Number(profile.level || 1),
    wins: Number(profile.wins || 0),
    matches: Number(profile.matches || 0),
    correct: Number(profile.correct || 0),
    answered: Number(profile.answered || 0),
    equippedTitle: profile.equippedTitle || null,
    achievements: [...(userAchievements.get(profile.id) || new Set())],
    updatedAt: new Date()
  };
}

async function persistProfile(id) {
  if (!dbReady || !collections) return;
  const profile = profiles.get(id);
  if (!profile) return;
  await collections.profiles.replaceOne({ _id: id }, profileDocument(profile), { upsert: true });
}

async function initDb() {
  if (!MONGODB_URI) return;
  mongoClient = new MongoClient(MONGODB_URI, {
    maxPoolSize: 8,
    minPoolSize: 0,
    serverSelectionTimeoutMS: 12_000,
    connectTimeoutMS: 12_000
  });
  await mongoClient.connect();
  mongoDb = mongoClient.db(MONGODB_DB_NAME);
  collections = {
    users: mongoDb.collection('users'),
    profiles: mongoDb.collection('profiles'),
    studyRecords: mongoDb.collection('study_records'),
    rewardEvents: mongoDb.collection('reward_events'),
    verifiedPlayers: mongoDb.collection('verified_players'),
    chat: mongoDb.collection('chat_messages'),
    sessions: mongoDb.collection('sessions')
  };

  await Promise.all([
    collections.users.createIndex({ usernameLower: 1 }, { unique: true }),
    collections.profiles.createIndex({ rating: -1, level: -1 }),
    collections.studyRecords.createIndex({ userId: 1, at: -1 }),
    collections.verifiedPlayers.createIndex({ grade: 1, wins: -1, correct: -1, matches: 1 }),
    collections.chat.createIndex({ createdAt: -1 }),
    collections.sessions.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 })
  ]);

  for (const doc of await collections.users.find({}).toArray()) {
    const user = { id: doc._id, username: doc.username, salt: doc.salt, hash: doc.hash };
    users.set(doc.usernameLower || doc.username.toLowerCase(), user);
    userById.set(user.id, user);
  }
  for (const doc of await collections.profiles.find({}).toArray()) {
    const id = doc._id;
    profiles.set(id, {
      id,
      username: doc.username || userById.get(id)?.username || '',
      rating: Number(doc.rating ?? 1000),
      xp: Number(doc.xp ?? 0),
      level: Number(doc.level ?? 1),
      wins: Number(doc.wins ?? 0),
      matches: Number(doc.matches ?? 0),
      correct: Number(doc.correct ?? 0),
      answered: Number(doc.answered ?? 0),
      equippedTitle: doc.equippedTitle || null
    });
    userAchievements.set(id, new Set(Array.isArray(doc.achievements) ? doc.achievements : []));
  }
  for (const user of userById.values()) getProfile(user.id);
  for (const doc of await collections.rewardEvents.find({}, { projection: { _id: 1 } }).toArray()) rewardEvents.add(String(doc._id));
  for (const doc of await collections.sessions.find({ expiresAt: { $gt: new Date() } }, { projection: { _id: 1, userId: 1, expiresAt: 1 } }).toArray()) sessions.set(String(doc._id), { userId: doc.userId, expiresAt: new Date(doc.expiresAt).getTime() });
  for (const doc of await collections.verifiedPlayers.find({}).toArray()) {
    const row = {
      player_id: doc.playerId, grade: doc.grade, name: doc.name,
      matches: Number(doc.matches || 0), wins: Number(doc.wins || 0),
      total: Number(doc.total || 0), correct: Number(doc.correct || 0)
    };
    tempVerifiedPlayers.set(`${row.player_id}:${row.grade}`, row);
  }
  const recent = await collections.chat.find({}).sort({ createdAt: -1 }).limit(30).toArray();
  recentChat.push(...recent.reverse().map(doc => ({ name: doc.name, text: doc.message, time: doc.createdAt })));

  dbReady = true;
  console.log(`MongoDB ready (${userById.size} accounts loaded)`);
}

async function createSession(userId) {
  const token = crypto.randomBytes(32).toString('hex');
  const tokenHash = crypto.createHash('sha256').update(token).digest('hex');
  const expiresAt = new Date(Date.now() + SESSION_TTL_MS);
  if (dbReady) await collections.sessions.insertOne({ _id: tokenHash, userId, createdAt: new Date(), expiresAt });
  sessions.set(tokenHash, { userId, expiresAt: expiresAt.getTime() });
  return token;
}

function sessionCookie(req, token, maxAge = 2592000) {
  const secure = process.env.NODE_ENV === 'production' || req.headers['x-forwarded-proto'] === 'https';
  return `kanken_session=${token}; HttpOnly; SameSite=Lax; Path=/; Max-Age=${maxAge}${secure ? '; Secure' : ''}`;
}

function send(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(payload));
}
function broadcast(payload) {
  const data = JSON.stringify(payload);
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN && client._identified) client.send(data);
  }
}
function cleanName(value) {
  return String(value || '').replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 12);
}
function cleanChat(value) {
  return String(value || '').replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '').trim().slice(0, MAX_CHAT);
}
function topRanking(rows) {
  return rows.map((r) => ({ name: r.name, wins: Number(r.wins || 0), matches: Number(r.matches || 0), total: Number(r.total || 0), correct: Number(r.correct || 0) }));
}
function normalizeAnswer(value) {
  return String(value || '').normalize('NFKC').replace(/[\s　]+/g, '').trim();
}
function isCorrectAnswer(input, expected) {
  const value = normalizeAnswer(input);
  if (!value || value.length > 30) return false;
  return String(expected || '').split(/[|／、]/).some((answer) => normalizeAnswer(answer) === value);
}
function shuffledQuestions(grade) {
  const source = QUESTION_BANK[grade];
  if (!Array.isArray(source) || !source.length) return [];
  const items = source.map((q, index) => ({ id: index, prompt: q[0], reading: q[1], answer: q[2] }));
  for (let i = items.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [items[i], items[j]] = [items[j], items[i]];
  }
  return items;
}


async function getChatHistory() {
  if (dbReady) {
    const rows = await collections.chat.find({}).sort({ createdAt: -1 }).limit(20).toArray();
    return rows.reverse().map(doc => ({ name: doc.name, text: doc.message, time: doc.createdAt }));
  }
  return recentChat.slice(-20);
}

async function getRanking(ws, grade = '3級') {
  try {
    let rows;
    if (dbReady) {
      rows = await collections.verifiedPlayers.find({ grade })
        .sort({ wins: -1, correct: -1, matches: 1, updatedAt: 1 }).limit(20).toArray();
      rows = rows.map(r => ({ name: r.name, matches: r.matches, wins: r.wins, total: r.total, correct: r.correct }));
    } else {
      rows = [...tempVerifiedPlayers.values()]
        .filter((r) => r.grade === grade)
        .sort((a, b) => b.wins - a.wins || b.correct - a.correct || a.matches - b.matches)
        .slice(0, 20);
    }
    send(ws, { t: 'ranking', grade, items: topRanking(rows) });
  } catch (err) {
    console.error('ranking:', err.message);
    send(ws, { t: 'error', message: 'ランキングを取得できませんでした。' });
  }
}

async function saveVerifiedMatch(match, winner) {
  if (!match || match.saved || match.grade == null) return;
  match.saved = true;
  for (const id of match.ids) {
    const score = match.scores[id] || { correct: 0, answered: 0 };
    const name = match.names[id] || '名無し';
    const won = winner === id ? 1 : 0;
    if (!dbReady) {
      const key = `${id}:${match.grade}`;
      const old = tempVerifiedPlayers.get(key) || {
        player_id: id, grade: match.grade, name, matches: 0, wins: 0, total: 0, correct: 0
      };
      old.name = name;
      old.matches += 1;
      old.wins += won;
      old.total += score.answered;
      old.correct += score.correct;
      tempVerifiedPlayers.set(key, old);
      continue;
    }
    try {
      await collections.verifiedPlayers.updateOne(
        { _id: `${id}:${match.grade}` },
        {
          $set: { playerId: id, grade: match.grade, name, updatedAt: new Date() },
          $inc: { matches: 1, wins: won, total: score.answered, correct: score.correct }
        },
        { upsert: true }
      );
    } catch (err) {
      console.error('verified match save:', err.message);
    }
  }
}

async function saveChat(user, message) {
  const item = { name: user.name, text: message, time: new Date().toISOString() };
  recentChat.push(item);
  if (recentChat.length > 30) recentChat.shift();
  if (dbReady) {
    try {
      await collections.chat.insertOne({ playerId: user.id, name: user.name, message, createdAt: new Date(item.time) });
      const oldRows = await collections.chat.find({}, { projection: { _id: 1 } }).sort({ createdAt: -1 }).skip(100).toArray();
      if (oldRows.length) await collections.chat.deleteMany({ _id: { $in: oldRows.map(row => row._id) } });
    } catch (err) {
      console.error('chat:', err.message);
    }
  }
  broadcast({ t: 'chat', item });
}

function removeFromQueue(user) {
  const index = waiting.findIndex((x) => x.id === user.id);
  if (index >= 0) waiting.splice(index, 1);
}
function finishMatch(match, reason = 'time', forfeitedId = null) {
  if (!match || match.finished) return;
  match.finished = true;
  clearTimeout(match.timeout);
  matches.delete(match.id);
  const [a, b] = match.ids;
  const sa = match.scores[a] || { correct: 0, answered: 0 };
  const sb = match.scores[b] || { correct: 0, answered: 0 };
  let winner = null;
  if (reason === 'disconnect' && forfeitedId && match.ids.includes(forfeitedId)) {
    winner = match.ids.find((id) => id !== forfeitedId) || null;
  } else {
    const metric = (score) => {
      const accuracy = score.answered ? score.correct / score.answered : 0;
      const count = score.correct;
      const avgMs = score.correct ? score.totalMs / score.correct : 60000;
      const speed = Math.max(0, Math.min(100, 100 - Math.max(0, avgMs - 1500) / 250));
      return count * 50 + accuracy * 30 + speed * 0.2;
    };
    const ma=metric(sa), mb=metric(sb);
    if (ma > mb) winner = a; else if (mb > ma) winner = b;
  }
  const payload = { t: 'battle_end', matchId: match.id, winner, reason, scores: match.scores };
  if (reason === 'time' || reason === 'disconnect') {
    for (const id of match.ids) {
      const p=getProfile(id); const won=winner===id; const opponentId=match.ids.find(x=>x!==id); const op=getProfile(opponentId);
      const expected=1/(1+Math.pow(10,(op.rating-p.rating)/400)); const delta=Math.round(24*((won?1:(winner?0:0.5))-expected));
      p.rating=Math.max(0,p.rating+delta);p.matches++;if(won)p.wins++;
      const score=match.scores[id]||{correct:0,answered:0};p.correct+=score.correct;p.answered+=score.answered;
      addXp(id,(won?30:10)+score.correct,'match:'+match.id+':'+id);checkAchievements(id);void persistProfile(id).catch(err=>console.error('profile save:',err.message));
    }
    void saveVerifiedMatch(match, winner);
  }
  for (const id of match.ids) {
    const user = players.get(id);
    if (user) send(user.ws, payload);
  }
}
function cancelQueue(user) {
  removeFromQueue(user);
  send(user.ws, { t: 'queue_cancelled' });
}
function sendBattleQuestion(match, playerId) {
  if (!match || match.finished || Date.now() >= match.endsAt) return;
  const index = match.progress[playerId] || 0;
  const question = match.sequence[index];
  if (!question) {
    send(players.get(playerId)?.ws, { t: 'battle_complete', matchId: match.id });
    return;
  }
  match.questionSentAt[playerId] = Date.now();
  const user = players.get(playerId);
  if (user) {
    send(user.ws, {
      t: 'battle_question', matchId: match.id, index,
      total: match.sequence.length, prompt: question.prompt, reading: question.reading,
      // Expose only how many handwriting cells are needed, never the answer text.
      answerLength: Array.from(String(question.answer || '')).length
    });
  }
}

function pairUsers(a, b, grade) {
  const matchId = `m${Date.now().toString(36)}${Math.random().toString(36).slice(2, 7)}`;
  const startAt = Date.now() + START_DELAY_MS;
  const endsAt = startAt + MATCH_MS;
  const match = {
    id: matchId,
    grade,
    ids: [a.id, b.id],
    names: { [a.id]: a.name, [b.id]: b.name },
    scores: {
      [a.id]: { correct: 0, answered: 0, totalMs: 0 },
      [b.id]: { correct: 0, answered: 0, totalMs: 0 }
    },
    progress: { [a.id]: 0, [b.id]: 0 },
    questionSentAt: { [a.id]: 0, [b.id]: 0 },
    lastAnswerAt: { [a.id]: 0, [b.id]: 0 },
    sequence: shuffledQuestions(grade),
    startAt,
    endsAt,
    finished: false,
    saved: false,
    timeout: null
  };
  matches.set(matchId, match);
  match.timeout = setTimeout(() => finishMatch(match, 'time'), MATCH_MS + START_DELAY_MS);
  send(a.ws, { t: 'match_found', matchId, opponent: b.name, grade, startAt, endsAt });
  send(b.ws, { t: 'match_found', matchId, opponent: a.name, grade, startAt, endsAt });
  setTimeout(() => {
    if (!match.finished) {
      for (const id of match.ids) sendBattleQuestion(match, id);
    }
  }, START_DELAY_MS);
}
function joinQueue(user, grade = '3級') {
  if (!QUESTION_BANK[grade]) {
    send(user.ws, { t: 'error', message: 'この級はオンライン対戦に対応していません。' });
    return;
  }
  if (matchesFor(user.id)) return;
  removeFromQueue(user);
  const opponentIndex = waiting.findIndex((x) => x.grade === grade && x.id !== user.id && players.get(x.id)?.ws.readyState === WebSocket.OPEN);
  if (opponentIndex >= 0) {
    const opponent = waiting.splice(opponentIndex, 1)[0];
    pairUsers(user, players.get(opponent.id) || opponent, grade);
  } else {
    waiting.push({ ...user, grade });
    send(user.ws, { t: 'queued', grade });
  }
}

function matchesFor(id) {
  for (const m of matches.values()) if (m.ids.includes(id) && !m.finished) return m;
  return null;
}

function reqOrigin(req) {
  const origin = req?.headers?.origin;
  const host = req?.headers?.host;
  if (!origin || !host) return true;
  try { return new URL(origin).host === host; }
  catch { return false; }
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (req.method === 'GET' && url.pathname === '/health') {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8', 'cache-control': 'no-store' });
    return res.end('ok');
  }
  if (req.method === 'POST' && url.pathname === '/api/register') {
    readBody(req).then(async body => {
      const username = String(body.username || '').trim();
      const password = String(body.password || '');
      if (!/^[a-zA-Z0-9_ぁ-んァ-ヶ一-龠]{3,16}$/.test(username) || password.length < 8 || password.length > 128) {
        return json(res, 400, { error: 'ユーザー名は3〜16文字、パスワードは8文字以上にしてください。' });
      }
      const usernameLower = username.toLowerCase();
      if (users.has(usernameLower)) return json(res, 409, { error: 'このユーザー名は既に使われています。' });
      const salt = crypto.randomBytes(16).toString('hex');
      const hash = await new Promise((resolve, reject) => crypto.scrypt(password, salt, 64, (e, b) => e ? reject(e) : resolve(b.toString('hex'))));
      const user = { id: crypto.randomUUID(), username, salt, hash };
      const profile = { id: user.id, username, rating: 1000, xp: 0, level: 1, wins: 0, matches: 0, correct: 0, answered: 0, equippedTitle: null };
      if (dbReady) {
        try {
          await collections.users.insertOne({ _id: user.id, username, usernameLower, salt, hash, createdAt: new Date() });
          await collections.profiles.insertOne({ ...profileDocument(profile), achievements: [] });
        } catch (err) {
          if (err.code === 11000) return json(res, 409, { error: 'このユーザー名は既に使われています。' });
          throw err;
        }
      }
      users.set(usernameLower, user);
      userById.set(user.id, user);
      profiles.set(user.id, profile);
      userAchievements.set(user.id, new Set());
      const token = await createSession(user.id);
      return json(res, 201, { user: safeUser(user), profile }, { 'set-cookie': sessionCookie(req, token) });
    }).catch(err => {
      console.error('register:', err.message);
      if (!res.headersSent) json(res, 400, { error: '登録に失敗しました。入力内容やDB接続を確認してください。' });
    });
    return;
  }
  if (req.method === 'POST' && url.pathname === '/api/login') {
    readBody(req).then(async body => {
      const usernameLower = String(body.username || '').trim().toLowerCase();
      const user = users.get(usernameLower);
      if (!user) return json(res, 401, { error: 'ユーザー名またはパスワードが違います。' });
      const hash = await new Promise((resolve, reject) => crypto.scrypt(String(body.password || ''), user.salt, 64, (e, b) => e ? reject(e) : resolve(b.toString('hex'))));
      if (!crypto.timingSafeEqual(Buffer.from(hash, 'hex'), Buffer.from(user.hash, 'hex'))) {
        return json(res, 401, { error: 'ユーザー名またはパスワードが違います。' });
      }
      const token = await createSession(user.id);
      return json(res, 200, { user: safeUser(user), profile: getProfile(user.id) }, { 'set-cookie': sessionCookie(req, token) });
    }).catch(err => {
      console.error('login:', err.message);
      if (!res.headersSent) json(res, 400, { error: 'ログイン情報を確認してください。' });
    });
    return;
  }
  if (req.method === 'POST' && url.pathname === '/api/logout') {
    const token = String(req.headers.cookie || '').split(';').map(x => x.trim()).find(x => x.startsWith('kanken_session='))?.slice('kanken_session='.length);
    if (token) {
      const tokenHash = crypto.createHash('sha256').update(token).digest('hex');
      sessions.delete(tokenHash);
      if (dbReady) void collections.sessions.deleteOne({ _id: tokenHash }).catch(err => console.error('session delete:', err.message));
    }
    json(res, 200, { ok: true }, { 'set-cookie': sessionCookie(req, '', 0) });
    return;
  }
  if (url.pathname.startsWith('/api/account/')) {
    const user = getSessionUser(req);
    if (!user) return json(res, 401, { error: 'ログインしてください。' });
    const profile = getProfile(user.id);
    if (req.method === 'GET' && url.pathname === '/api/account/me') {
      return json(res, 200, {
        user: safeUser(user), profile,
        achievements: achievementCatalog.map(([id, name, description]) => ({ id, name, description, unlocked: userAchievements.get(user.id)?.has(id) || false }))
      });
    }
    if (req.method === 'POST' && url.pathname === '/api/account/study') {
      readBody(req).then(async body => {
        const inputRows = Array.isArray(body.records) ? body.records.slice(0, 100) : [];
        const acceptedIds = [];
        let xp = 0;
        for (const row of inputRows) {
          if (typeof row.questionId !== 'string' || !['ok', 'ng'].includes(row.result)) continue;
          const at = Number(row.at) || Date.now();
          const recordKey = crypto.createHash('sha256').update(`${user.id}\0${row.questionId}\0${at}`).digest('hex');
          const record = {
            _id: recordKey, userId: user.id, questionId: row.questionId,
            result: row.result, grade: String(row.grade || '3級').slice(0, 12), at,
            elapsedMs: Math.max(0, Math.min(600000, Number(row.elapsedMs) || 0)), createdAt: new Date()
          };
          if (dbReady) {
            try { await collections.studyRecords.insertOne(record); }
            catch (err) { if (err.code === 11000) continue; throw err; }
          } else {
            const seenKey = `study:${user.id}:${recordKey}`;
            if (rewardEvents.has(seenKey)) continue;
            rewardEvents.add(seenKey);
            const list = studyRecords.get(user.id) || [];
            list.push({ questionId: record.questionId, result: record.result, grade: record.grade, at, elapsedMs: record.elapsedMs });
            studyRecords.set(user.id, list);
          }
          acceptedIds.push(recordKey);
          profile.answered++;
          if (row.result === 'ok') { profile.correct++; xp++; }
        }
        if (acceptedIds.length) {
          addXp(user.id, xp, 'study-batch:' + crypto.createHash('sha256').update(acceptedIds.sort().join(':')).digest('hex'));
          checkAchievements(user.id);
          await persistProfile(user.id);
        }
        return json(res, 200, { xp, profile });
      }).catch(err => {
        console.error('study save:', err.message);
        if (!res.headersSent) json(res, 400, { error: '学習記録を保存できませんでした。' });
      });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/account/stats') {
      (async () => {
        const rows = dbReady ? await collections.studyRecords.find({ userId: user.id }).toArray() : (studyRecords.get(user.id) || []);
        const by = new Map();
        for (const row of rows) {
          const item = by.get(row.questionId) || { total: 0, ok: 0, last: 0 };
          item.total++;
          if (row.result === 'ok') item.ok++;
          item.last = Math.max(item.last, Number(row.at) || 0);
          by.set(row.questionId, item);
        }
        return json(res, 200, {
          total: rows.length,
          correct: rows.filter(row => row.result === 'ok').length,
          weak: [...by.entries()].map(([questionId, item]) => ({ questionId, attempts: item.total, accuracy: Math.round(item.ok / item.total * 100), last: item.last }))
            .filter(item => item.accuracy < 70).sort((a, b) => a.accuracy - b.accuracy).slice(0, 30)
        });
      })().catch(err => { console.error('stats:', err.message); if (!res.headersSent) json(res, 500, { error: '学習分析を取得できませんでした。' }); });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/account/calendar') {
      (async () => {
        const rows = dbReady ? await collections.studyRecords.find({ userId: user.id }, { projection: { at: 1 } }).toArray() : (studyRecords.get(user.id) || []);
        const days = {};
        for (const row of rows) { const day = new Date(Number(row.at) || Date.now()).toISOString().slice(0, 10); days[day] = (days[day] || 0) + 1; }
        return json(res, 200, { days });
      })().catch(err => { console.error('calendar:', err.message); if (!res.headersSent) json(res, 500, { error: '学習カレンダーを取得できませんでした。' }); });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/account/leaderboard') {
      (async () => {
        let items;
        if (dbReady) {
          const rows = await collections.profiles.find({}).sort({ rating: -1, level: -1, xp: -1 }).limit(20).toArray();
          items = rows.map(row => ({ username: row.username || userById.get(row._id)?.username || '参加者', rating: Number(row.rating || 1000), level: Number(row.level || 1) }));
        } else {
          items = [...profiles.values()].sort((a, b) => b.rating - a.rating).slice(0, 20).map(p => ({ username: p.username, rating: p.rating, level: p.level }));
        }
        return json(res, 200, { items });
      })().catch(err => { console.error('leaderboard:', err.message); if (!res.headersSent) json(res, 500, { error: 'ランキングを取得できませんでした。' }); });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/account/title') {
      readBody(req).then(async body => {
        const key = String(body.id || '');
        if (!userAchievements.get(user.id)?.has(key)) return json(res, 400, { error: '未獲得の称号です。' });
        profile.equippedTitle = key;
        await persistProfile(user.id);
        return json(res, 200, { profile });
      }).catch(err => { console.error('title:', err.message); if (!res.headersSent) json(res, 400, { error: '不正な入力です。' }); });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/account/room') {
      readBody(req).then(body => {
        const code = String(Math.floor(100000 + Math.random() * 900000));
        const room = { code, host: user.id, players: [user.id], connections: new Set([user.id]), ready: new Set(), mode: ['individual', 'team', 'boss'].includes(body.mode) ? body.mode : 'individual', createdAt: Date.now() };
        privateRooms.set(code, room);
        json(res, 201, { room: { code, mode: room.mode, players: 1 } });
      }).catch(() => json(res, 400, { error: '作成できません。' }));
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/account/room/join') {
      readBody(req).then(body => {
        const room = privateRooms.get(String(body.code || ''));
        if (!room || room.players.length >= 8) return json(res, 404, { error: 'ルームが見つからないか満員です。' });
        if (!room.players.includes(user.id)) room.players.push(user.id);
        json(res, 200, { room: { code: room.code, mode: room.mode, players: room.players.length } });
      }).catch(() => json(res, 400, { error: '参加できません。' }));
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/account/boss') {
      const id = crypto.randomUUID();
      bossBattles.set(id, { id, host: user.id, hp: 1000, maxHp: 1000, players: [user.id], createdAt: Date.now(), finished: false });
      return json(res, 201, { boss: { id, hp: 1000, maxHp: 1000 } });
    }
    return json(res, 404, { error: 'not_found' });
  }
  if (req.method === 'GET' && url.pathname === '/api/grades') {
    const grades = Object.fromEntries(Object.entries(QUESTION_BANK).map(([grade, rows]) => [grade, rows.length]));
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'public, max-age=3600', 'x-content-type-options': 'nosniff' });
    return res.end(JSON.stringify({ grades }));
  }
  if (req.method === 'GET' && url.pathname === '/api/questions') {
    const grade = url.searchParams.get('grade') || '3級';
    const rows = QUESTION_BANK[grade];
    if (!Array.isArray(rows)) {
      res.writeHead(404, { 'content-type': 'application/json; charset=utf-8' });
      return res.end(JSON.stringify({ error: 'grade_not_found' }));
    }
    const questions = rows.map((q, id) => ({
      id, prompt: q[0], reading: q[1],
      // One character per recognition tile. The answer itself remains server-side.
      answerLength: Array.from(String(q[2] || '')).length,
      answerHash: crypto.createHash('sha256').update(normalizeAnswer(q[2])).digest('hex').slice(0, 16)
    }));
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'public, max-age=3600', 'x-content-type-options': 'nosniff' });
    return res.end(JSON.stringify({ grade, questions }));
  }
  if (req.method === 'GET' && url.pathname === '/api/answer') {
    const grade = url.searchParams.get('grade') || '3級';
    const rawId = url.searchParams.get('id');
    const id = rawId === null ? NaN : Number(rawId);
    const rows = QUESTION_BANK[grade];
    if (!Array.isArray(rows) || !Number.isInteger(id) || id < 0 || id >= rows.length) {
      res.writeHead(404, { 'content-type': 'application/json; charset=utf-8' });
      return res.end(JSON.stringify({ error: 'question_not_found' }));
    }
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', 'x-content-type-options': 'nosniff' });
    return res.end(JSON.stringify({ grade, id, answer: rows[id][2] }));
  }
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    res.writeHead(200, {
      'content-type': 'text/html; charset=utf-8',
      'cache-control': 'no-cache',
      'x-content-type-options': 'nosniff'
    });
    return fs.createReadStream(INDEX).pipe(res);
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});

const wss = new WebSocket.Server({ server, path: '/ws', maxPayload: 2048 });
function sendRoomQuestion(game,id){if(game.finished||Date.now()>=game.endsAt)return;const index=game.progress[id]||0;const q=game.sequence[index];const target=players.get(id);if(!q){if(target)send(target.ws,{t:'battle_complete',matchId:game.id});return;}game.sentAt[id]=Date.now();if(target)send(target.ws,{t:'battle_question',matchId:game.id,index,total:game.sequence.length,prompt:q.prompt,reading:q.reading,answerLength:Array.from(String(q.answer||'')).length});}
function finishRoomGame(room, game) {
  if (game.finished) return;
  game.finished = true;
  clearTimeout(game.timeout);
  roomGames.delete(game.id);
  const ranked = game.ids.map(id => ({
    id,
    metric: game.scores[id].correct * 50
      + (game.scores[id].answered ? game.scores[id].correct / game.scores[id].answered * 30 : 0)
      + (game.scores[id].correct ? Math.max(0, 100 - Math.max(0, game.scores[id].totalMs / game.scores[id].correct - 1500) / 250) * 0.2 : 0)
  })).sort((a, b) => b.metric - a.metric);
  const top = ranked[0]?.metric;
  const winners = ranked.filter(item => item.metric === top).map(item => item.id);
  const scores = Object.fromEntries(game.ids.map(id => [id, game.scores[id]]));
  for (const id of game.ids) {
    const profile = getProfile(id);
    const won = winners.includes(id);
    profile.matches++;
    if (won) profile.wins++;
    profile.correct += game.scores[id].correct;
    profile.answered += game.scores[id].answered;
    const delta = winners.length === game.ids.length ? 0 : (won ? 12 : -Math.max(4, Math.round(12 / (game.ids.length - 1))));
    profile.rating = Math.max(0, profile.rating + delta);
    addXp(id, (won ? 30 : 10) + game.scores[id].correct, 'room:' + game.id + ':' + id);
    checkAchievements(id);
    void persistProfile(id).catch(err => console.error('profile save:', err.message));
  }
  for (const id of game.ids) {
    const target = players.get(id);
    if (target) send(target.ws, { t: 'battle_end', matchId: game.id, winner: winners.length === 1 ? winners[0] : null, reason: 'time', scores });
  }
  room.game = null;
  room.ready = new Set();
  const roster = room.players.map(id => ({ id, name: userById.get(id)?.username || '参加者', ready: false, host: id === room.host, online: players.has(id) }));
  for (const id of room.players) { const target = players.get(id); if (target) send(target.ws, { t: 'room_state', code: room.code, host: room.host, players: roster, started: false }); }
}

wss.on('connection', (ws, req) => {
  ws._identified = false;
  const origin = reqOrigin(req);
  if (origin === false) {
    ws.close(1008, 'origin not allowed');
    return;
  }
  ws.on('error', (err) => console.warn('websocket:', err.message));
  ws.on('message', async (buffer) => {
    let msg;
    try { msg = JSON.parse(buffer.toString()); } catch { return; }
    if (!msg || typeof msg.t !== 'string') return;

    if (msg.t === 'hello') {
      const authUser = getSessionUser(req);
      if (!authUser) { send(ws, { t: 'error', message: 'ログインしてください。' }); ws.close(1008, 'login required'); return; }
      const id = authUser.id;
      const name = cleanName(authUser.username);
      const old = players.get(id);
      if (old && old.ws !== ws) {
        removeFromQueue(old);
        const oldMatch = matchesFor(id);
        if (oldMatch) finishMatch(oldMatch, 'disconnect', id);
        try { old.ws.close(4001, 'replaced'); } catch {}
      }
      const user = { ws, id, name, lastChatAt: 0 };
      ws._identified = true;
      ws._user = user;
      players.set(id, user);
      try { send(ws, { t: 'welcome', userId: id, history: await getChatHistory() }); }
      catch { send(ws, { t: 'welcome', userId: id, history: recentChat.slice(-20) }); }
      return;
    }

    const user = ws._user;
    if (!user || players.get(user.id)?.ws !== ws) return;
    if (msg.t === 'rank_get') {
      const grade = QUESTION_BANK[msg.grade] ? msg.grade : '3級';
      await getRanking(ws, grade);
    } else if (msg.t === 'chat') {
      const text = cleanChat(msg.text);
      const now = Date.now();
      if (!text || now - user.lastChatAt < 1400) return;
      user.lastChatAt = now;
      await saveChat(user, text);
    } else if (msg.t === 'queue') {
      const grade = QUESTION_BANK[msg.grade] ? msg.grade : '3級';
      joinQueue(user, grade);
    } else if (msg.t === 'queue_cancel') {
      cancelQueue(user);
    } else if (msg.t === 'room_join') {
      const room=privateRooms.get(String(msg.code||''));
      if(!room || !room.players.includes(user.id)){send(ws,{t:'room_error',message:'ルームが見つからないか、参加権限がありません。'});return;}
      room.connections=room.connections||new Set(); room.connections.add(user.id);
      const roster=room.players.map(id=>({id,name:userById.get(id)?.username||'参加者',ready:room.ready?.has(id)||false,host:id===room.host,online:players.has(id)}));
      for(const id of room.connections){const target=players.get(id);if(target)send(target.ws,{t:'room_state',code:room.code,host:room.host,players:roster,started:!!room.game});}
    } else if (msg.t === 'room_ready') {
      const room=privateRooms.get(String(msg.code||''));if(!room||!room.players.includes(user.id)||room.game)return;
      room.ready=room.ready||new Set();if(msg.ready===false)room.ready.delete(user.id);else room.ready.add(user.id);
      const roster=room.players.map(id=>({id,name:userById.get(id)?.username||'参加者',ready:room.ready.has(id),host:id===room.host,online:players.has(id)}));
      for(const id of room.players){const target=players.get(id);if(target)send(target.ws,{t:'room_state',code:room.code,host:room.host,players:roster,started:false});}
    } else if (msg.t === 'room_start') {
      const room=privateRooms.get(String(msg.code||''));if(!room||room.host!==user.id||room.game)return;
      const ids=room.players.filter(id=>players.has(id));if(ids.length<2){send(ws,{t:'room_error',message:'対戦にはオンライン参加者が2人以上必要です。'});return;}
      if(ids.some(id=>!room.ready?.has(id))){send(ws,{t:'room_error',message:'全員が準備完了してから開始してください。'});return;}
      const grade=QUESTION_BANK[msg.grade]?msg.grade:'3級';const sequence=shuffledQuestions(grade).slice(0,30);const game={id:'r'+room.code+'-'+Date.now().toString(36),ids,grade,sequence,startAt:Date.now()+2500,endsAt:Date.now()+62500,progress:{},scores:{},sentAt:{},finished:false};
      for(const id of ids){game.progress[id]=0;game.scores[id]={correct:0,answered:0,totalMs:0};}
      room.game=game;roomGames.set(game.id,{room,game});
      for(const id of ids){const target=players.get(id);if(target)send(target.ws,{t:'match_found',matchId:game.id,opponent:ids.filter(x=>x!==id).map(x=>userById.get(x)?.username||'参加者').join('・'),grade,startAt:game.startAt,endsAt:game.endsAt,roomCode:room.code});}
      setTimeout(()=>{if(!game.finished)for(const id of ids)sendRoomQuestion(game,id);},2500);
      game.timeout=setTimeout(()=>finishRoomGame(room,game),62500);
    } else if (msg.t === 'room_answer') {
      const entry=roomGames.get(String(msg.matchId||''));if(!entry)return;const {room,game}=entry;
      if(game.finished||!game.ids.includes(user.id)||Date.now()<game.startAt||Date.now()>game.endsAt)return;
      const index=game.progress[user.id]||0;if(!Number.isInteger(msg.index)||msg.index!==index)return;
      const q=game.sequence[index];if(!q)return;const now=Date.now();if(now-(game.sentAt[user.id]||0)<500)return;
      const answer=String(msg.answer||'').trim().slice(0,30);if(!answer)return;const correct=isCorrectAnswer(answer,q.answer);const score=game.scores[user.id];score.answered++;if(correct){score.correct++;score.totalMs+=Math.max(0,now-game.sentAt[user.id]);}
      game.progress[user.id]=index+1;send(ws,{t:'battle_result',matchId:game.id,index,correct,answer:q.answer,score});
      const summary=Object.fromEntries(game.ids.map(id=>[id,{correct:game.scores[id].correct,answered:game.scores[id].answered,name:userById.get(id)?.username||'参加者'}]));
      for(const id of game.ids){const target=players.get(id);if(target)send(target.ws,{t:'room_scores',matchId:game.id,scores:summary});}
      setTimeout(()=>{if(!game.finished)sendRoomQuestion(game,user.id);},650);
      if(game.ids.every(id=>game.progress[id]>=game.sequence.length))finishRoomGame(room,game);
    } else if (msg.t === 'room_chat') {
      const room=privateRooms.get(String(msg.code||'')); if(room&&room.players.includes(user.id)){const text=cleanChat(msg.text);if(text)for(const id of room.players){const target=players.get(id);if(target)send(target.ws,{t:'room_chat',name:user.name,text});}}
    } else if (msg.t === 'boss_attack') {
      const boss=bossBattles.get(String(msg.bossId||'')); if(!boss||boss.finished||!boss.players.includes(user.id))return;
      const match=matchesFor(user.id); if(!match)return;
      const score=match.scores[user.id]; const damage=Math.min(80,score.correct*5+5);boss.hp=Math.max(0,boss.hp-damage);
      if(boss.hp===0){boss.finished=true;for(const id of boss.players){addXp(id,50,'boss:'+boss.id+':'+id);awardAchievement(id,'boss1');void persistProfile(id).catch(err=>console.error('profile save:',err.message));}}
      for(const id of boss.players){const target=players.get(id);if(target)send(target.ws,{t:'boss_state',bossId:boss.id,hp:boss.hp,maxHp:boss.maxHp,finished:boss.finished});}
    } else if (msg.t === 'battle_answer') {
      const match = matchesFor(user.id);
      if (!match || match.id !== msg.matchId || Date.now() < match.startAt || Date.now() > match.endsAt) return;
      const expectedIndex = match.progress[user.id] || 0;
      if (!Number.isInteger(msg.index) || msg.index !== expectedIndex) return;
      const question = match.sequence[expectedIndex];
      if (!question) return;
      const now = Date.now();
      if (now - (match.questionSentAt[user.id] || 0) < 500 || now - (match.lastAnswerAt[user.id] || 0) < 500) {
        send(ws, { t: 'answer_rejected', reason: '回答が速すぎます。問題を確認してから回答してください。' });
        return;
      }
      const answer = String(msg.answer || '').trim().slice(0, 30);
      if (!answer) {
        send(ws, { t: 'answer_rejected', reason: '答えを入力してください。' });
        return;
      }
      const correct = isCorrectAnswer(answer, question.answer);
      match.lastAnswerAt[user.id] = now;
      match.questionSentAt[user.id] = now + 650; // block submissions before the next question is sent
      match.progress[user.id] = expectedIndex + 1;
      const score = match.scores[user.id];
      score.answered += 1;
      if (correct) { score.correct += 1; score.totalMs += Math.max(0, now - match.questionSentAt[user.id]); }
      send(ws, { t: 'battle_result', matchId: match.id, index: expectedIndex, correct, answer: question.answer, score });
      const opponentId = match.ids.find((id) => id !== user.id);
      const opponent = players.get(opponentId);
      if (opponent) send(opponent.ws, { t: 'opponent_score', matchId: match.id, correct: score.correct, answered: score.answered });
      setTimeout(() => {
        if (matches.get(match.id) === match && !match.finished) sendBattleQuestion(match, user.id);
      }, 650);

    }
  });

  ws.on('close', () => {
    const user = ws._user;
    if (!user || players.get(user.id)?.ws !== ws) return;
    players.delete(user.id);
    for(const room of privateRooms.values()){if(room.players.includes(user.id)){const roster=room.players.map(id=>({id,name:userById.get(id)?.username||'参加者',ready:room.ready?.has(id)||false,host:id===room.host,online:players.has(id)}));for(const id of room.players){const target=players.get(id);if(target)send(target.ws,{t:'room_state',code:room.code,host:room.host,players:roster,started:!!room.game});}}}
    removeFromQueue(user);
    const match = matchesFor(user.id);
    if (match) finishMatch(match, 'disconnect', user.id);
  });
});

(async () => {
  try {
    if (MONGODB_URI) await initDb();
    else if (process.env.RENDER || process.env.RENDER_SERVICE_ID) throw new Error('MONGODB_URI is required on Render. Set it in the service Environment settings.');
    server.listen(PORT, '0.0.0.0', () => {
      console.log(`Kanken online server listening on ${PORT}`);
      if (!dbReady) console.warn('WARNING: MONGODB_URI is not configured. Accounts and learning data are temporary in local mode.');
    });
  } catch (err) {
    console.error('MongoDB connection failed; server will not start:', err.message);
    process.exitCode = 1;
    await mongoClient?.close().catch(() => {});
  }
})();

process.on('SIGTERM', async () => {
  for (const match of matches.values()) finishMatch(match, 'shutdown');
  wss.close();
  server.close();
  if (mongoClient) await mongoClient.close().catch(() => {});
});
