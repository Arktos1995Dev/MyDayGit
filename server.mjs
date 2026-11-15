import { createServer } from 'node:http';
import { createReadStream, mkdirSync } from 'node:fs';
import { stat, readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { randomBytes, scryptSync, timingSafeEqual } from 'node:crypto';

const root = fileURLToPath(new URL('.', import.meta.url));
const publicDir = join(root, 'public');
const dataDir = join(root, 'data');
mkdirSync(dataDir, { recursive: true });
const db = new DatabaseSync(join(dataDir, 'planner.sqlite'));
db.exec('PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;');
db.exec(`
CREATE TABLE IF NOT EXISTS projects (
 id INTEGER PRIMARY KEY, name TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active', deadline TEXT, notes TEXT NOT NULL DEFAULT '', color TEXT NOT NULL DEFAULT '#8b7cf6', created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS tasks (
 id INTEGER PRIMARY KEY, title TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', priority TEXT NOT NULL DEFAULT 'important', status TEXT NOT NULL DEFAULT 'inbox', project_id INTEGER REFERENCES projects(id) ON DELETE SET NULL,
 due_date TEXT, start_date TEXT, planned_minutes INTEGER, actual_minutes INTEGER NOT NULL DEFAULT 0, tags TEXT NOT NULL DEFAULT '[]', recurrence TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, completed_at TEXT
);
CREATE TABLE IF NOT EXISTS schedule_blocks (
 id INTEGER PRIMARY KEY, title TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', date TEXT NOT NULL, start_time TEXT NOT NULL, end_time TEXT NOT NULL, color TEXT NOT NULL DEFAULT '#8b7cf6', task_ids TEXT NOT NULL DEFAULT '[]', completed INTEGER NOT NULL DEFAULT 0, weekdays TEXT NOT NULL DEFAULT '[]', created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS habits (
 id INTEGER PRIMARY KEY, name TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', weekdays TEXT NOT NULL DEFAULT '[1,2,3,4,5,6,0]', color TEXT NOT NULL DEFAULT '#60a891', created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS habit_completions (
 id INTEGER PRIMARY KEY, habit_id INTEGER NOT NULL REFERENCES habits(id) ON DELETE CASCADE, date TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, UNIQUE(habit_id,date)
);
CREATE TABLE IF NOT EXISTS notes (
 id INTEGER PRIMARY KEY, title TEXT NOT NULL, content TEXT NOT NULL DEFAULT '', category TEXT NOT NULL DEFAULT 'Прочее', tags TEXT NOT NULL DEFAULT '[]', project_id INTEGER REFERENCES projects(id) ON DELETE SET NULL, pinned INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS comments (
 id INTEGER PRIMARY KEY, task_id INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE, content TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS app_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS auth_user (id INTEGER PRIMARY KEY CHECK(id=1), username TEXT NOT NULL UNIQUE, salt TEXT NOT NULL, password_hash TEXT NOT NULL);
`);
const projectCount = db.prepare('SELECT COUNT(*) AS n FROM projects').get().n;
if (projectCount === 0) {
  const add = db.prepare('INSERT INTO projects(name,description,color) VALUES(?,?,?)');
  for (const [name,color] of [['Работа и поиск работы','#6e8ee8'],['Freelance','#a37cf4'],['Queendom','#d27aaa'],['Game Development','#e4a259'],['English','#59a9aa'],['Fitness','#64a782'],['Личное','#828b9e']]) add.run(name,'',color);
}

const collections = {
  tasks: { table: 'tasks', fields: ['title','description','priority','status','project_id','due_date','start_date','planned_minutes','actual_minutes','tags','recurrence','completed_at'] },
  projects: { table: 'projects', fields: ['name','description','status','deadline','notes','color'] },
  schedule: { table: 'schedule_blocks', fields: ['title','description','date','start_time','end_time','color','task_ids','completed','weekdays'] },
  habits: { table: 'habits', fields: ['name','description','weekdays','color'] },
  notes: { table: 'notes', fields: ['title','content','category','tags','project_id','pinned'] },
};
const jsonFields = new Set(['tags','task_ids','weekdays']);
const enumValues = {
  priority: ['urgent_important','urgent','important','someday'],
  status: ['inbox','planned','in_progress','waiting','done','cancelled'],
};
const defaults = { tasks: {priority:'important',status:'inbox'}, projects:{status:'active'}, schedule:{color:'#8b7cf6',completed:0}, habits:{color:'#60a891'}, notes:{category:'Прочее',pinned:0} };
const boolFields = new Set(['completed','pinned']);
const intFields = new Set(['project_id','planned_minutes','actual_minutes']);
const sessions=new Map();
const cookieName='daybook_session';
function accountExists(){return Boolean(db.prepare('SELECT id FROM auth_user WHERE id=1').get())}
function cookieValue(req,name){return (req.headers.cookie||'').split(';').map(x=>x.trim()).find(x=>x.startsWith(name+'='))?.slice(name.length+1)||''}
function authenticated(req){const token=cookieValue(req,cookieName);return Boolean(token&&sessions.has(token))}
function setSession(res){const token=randomBytes(32).toString('hex');sessions.set(token,true);res.setHeader('Set-Cookie',`${cookieName}=${token}; HttpOnly; SameSite=Strict; Path=/; Max-Age=2592000`)}
function clearSession(req,res){sessions.delete(cookieValue(req,cookieName));res.setHeader('Set-Cookie',`${cookieName}=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0`)}

function send(res, status, body, type='application/json; charset=utf-8') {
  res.writeHead(status, {'Content-Type':type,'Cache-Control':'no-store','X-Content-Type-Options':'nosniff'});
  res.end(type.startsWith('application/json') ? JSON.stringify(body) : body);
}
function parseRow(row) {
  if (!row) return row;
  const out={...row};
  for (const field of jsonFields) if (field in out) { try { out[field]=JSON.parse(out[field]); } catch { out[field]=[]; } }
  for (const field of boolFields) if (field in out) out[field]=Boolean(out[field]);
  return out;
}
async function bodyOf(req) {
  let raw=''; for await (const chunk of req) { raw+=chunk; if (raw.length>1_000_000) throw new Error('Слишком большой запрос'); }
  try { return raw ? JSON.parse(raw) : {}; } catch { throw new Error('Некорректный JSON'); }
}
function clean(collection, body) {
  const config=collections[collection]; const out={};
  for (const key of config.fields) if (Object.hasOwn(body,key)) {
    let val=body[key];
    if (key==='title' || key==='name') { val=String(val??'').trim(); if(!val) throw new Error(key==='title'?'Введите название задачи':'Введите название'); }
    if (jsonFields.has(key)) val=JSON.stringify(Array.isArray(val)?val:[]);
    if (intFields.has(key) && val!==null && val!=='' ) { val=Number(val); if (!Number.isFinite(val)) throw new Error('Некорректное числовое значение'); }
    if (boolFields.has(key)) val=val ? 1 : 0;
    if (key==='priority' && !enumValues.priority.includes(val)) throw new Error('Неизвестный приоритет');
    if (key==='status' && collection==='tasks' && !enumValues.status.includes(val)) throw new Error('Неизвестный статус');
    if (key==='date'||key==='due_date'||key==='start_date'||key==='deadline') if(val && !/^\d{4}-\d{2}-\d{2}$/.test(val)) throw new Error('Дата должна быть в формате ГГГГ-ММ-ДД');
    if ((key==='start_time'||key==='end_time') && val && !/^([01]\d|2[0-3]):[0-5]\d$/.test(val)) throw new Error('Время должно быть в формате ЧЧ:ММ');
    out[key]=val;
  }
  return out;
}
function resolveCollection(path) { return path.split('/').filter(Boolean)[1]; }
function urlPath(req) { return new URL(req.url,'http://localhost').pathname; }
async function api(req,res,path) {
  if(path==='/api/auth/status'&&req.method==='GET')return send(res,200,{needsSetup:!accountExists(),authenticated:authenticated(req),username:authenticated(req)?db.prepare('SELECT username FROM auth_user WHERE id=1').get().username:null});
  if(path==='/api/auth/setup'&&req.method==='POST'){
    if(accountExists())return send(res,409,{error:'Учётная запись уже создана'});
    const b=await bodyOf(req),username=String(b.username||'').trim(),password=String(b.password||'');
    if(username.length<3||username.length>64)return send(res,400,{error:'Логин должен содержать от 3 до 64 символов'});
    if(password.length<10)return send(res,400,{error:'Пароль должен содержать не менее 10 символов'});
    const salt=randomBytes(16).toString('hex'),hash=scryptSync(password,salt,64).toString('hex');db.prepare('INSERT INTO auth_user(id,username,salt,password_hash) VALUES(1,?,?,?)').run(username,salt,hash);setSession(res);return send(res,201,{ok:true});
  }
  if(path==='/api/auth/login'&&req.method==='POST'){
    const b=await bodyOf(req),user=db.prepare('SELECT username,salt,password_hash FROM auth_user WHERE id=1').get();
    if(!user)return send(res,409,{error:'Сначала создайте учётную запись'});
    const candidate=scryptSync(String(b.password||''),user.salt,64),expected=Buffer.from(user.password_hash,'hex');
    if(String(b.username||'').trim()!==user.username||candidate.length!==expected.length||!timingSafeEqual(candidate,expected))return send(res,401,{error:'Неверный логин или пароль'});
    setSession(res);return send(res,200,{ok:true});
  }
  if(path==='/api/auth/logout'&&req.method==='POST'){clearSession(req,res);return send(res,200,{ok:true})}
  if(path.startsWith('/api/')&&!authenticated(req))return send(res,401,{error:'Войдите в аккаунт'});
  if (path==='/api/health' && req.method==='GET') return send(res,200,{ok:true});
  if (path==='/api/export' && req.method==='GET') {
    const data={}; for(const [name,c] of Object.entries(collections)) data[name]=db.prepare(`SELECT * FROM ${c.table}`).all().map(parseRow);
    data.habit_completions=db.prepare('SELECT * FROM habit_completions').all();
    return send(res,200,data);
  }
  if (path==='/api/settings' && req.method==='GET') return send(res,200,Object.fromEntries(db.prepare('SELECT key,value FROM app_settings').all().map(x=>[x.key,x.value])));
  if (path==='/api/settings' && req.method==='PUT') {
    const data=await bodyOf(req), put=db.prepare('INSERT INTO app_settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value');
    for(const [k,v] of Object.entries(data)) if(['theme','font_size','timer_state'].includes(k)) put.run(k,String(v)); return send(res,200,{ok:true});
  }
  const parts=path.split('/').filter(Boolean); const collection=parts[1]; const id=parts[2];
  if (collection==='habits' && parts[3]==='complete' && req.method==='POST') {
    const date=parts[4]; if(!/^\d{4}-\d{2}-\d{2}$/.test(date)) return send(res,400,{error:'Некорректная дата'});
    const exists=db.prepare('SELECT id FROM habit_completions WHERE habit_id=? AND date=?').get(Number(id),date);
    if(exists) db.prepare('DELETE FROM habit_completions WHERE id=?').run(exists.id); else db.prepare('INSERT INTO habit_completions(habit_id,date) VALUES(?,?)').run(Number(id),date);
    return send(res,200,{completed:!exists});
  }
  if (collection==='habit-completions' && req.method==='GET') {
    const since=new URL(req.url,'http://localhost').searchParams.get('since')||'0000-01-01'; return send(res,200,db.prepare('SELECT * FROM habit_completions WHERE date>=?').all(since));
  }
  if(collection==='comments' && id && req.method==='GET') return send(res,200,db.prepare('SELECT * FROM comments WHERE task_id=? ORDER BY created_at').all(Number(id)));
  if(collection==='comments' && id && req.method==='POST') { const b=await bodyOf(req); const content=String(b.content||'').trim(); if(!content) throw new Error('Комментарий пуст'); const r=db.prepare('INSERT INTO comments(task_id,content) VALUES(?,?)').run(Number(id),content); return send(res,201,db.prepare('SELECT * FROM comments WHERE id=?').get(r.lastInsertRowid)); }
  const config=collections[collection]; if(!config) return send(res,404,{error:'Раздел API не найден'});
  if (req.method==='GET' && !id) {
    let rows=db.prepare(`SELECT * FROM ${config.table} ORDER BY id DESC`).all();
    if(collection==='schedule') { const date=new URL(req.url,'http://localhost').searchParams.get('date'); if(date) rows=rows.filter(x=>x.date===date); }
    return send(res,200,rows.map(parseRow));
  }
  if (req.method==='POST' && !id) {
    const values=clean(collection,{...defaults[collection],...await bodyOf(req)}); const keys=Object.keys(values); if(!keys.length) throw new Error('Нет данных для создания');
    const r=db.prepare(`INSERT INTO ${config.table}(${keys.join(',')}) VALUES(${keys.map(()=>'?').join(',')})`).run(...keys.map(k=>values[k]));
    return send(res,201,parseRow(db.prepare(`SELECT * FROM ${config.table} WHERE id=?`).get(r.lastInsertRowid)));
  }
  if (req.method==='PATCH' && id) {
    const values=clean(collection,await bodyOf(req)); const keys=Object.keys(values); if(!keys.length) throw new Error('Нет изменений');
    const stamp=collection==='notes'?',updated_at=CURRENT_TIMESTAMP':'';
    db.prepare(`UPDATE ${config.table} SET ${keys.map(k=>`${k}=?`).join(',')}${stamp} WHERE id=?`).run(...keys.map(k=>values[k]),Number(id));
    const row=db.prepare(`SELECT * FROM ${config.table} WHERE id=?`).get(Number(id)); return row?send(res,200,parseRow(row)):send(res,404,{error:'Запись не найдена'});
  }
  if (req.method==='DELETE' && id) { const r=db.prepare(`DELETE FROM ${config.table} WHERE id=?`).run(Number(id)); return send(res,r.changes?200:404,{deleted:Boolean(r.changes)}); }
  return send(res,405,{error:'Метод не поддерживается'});
}

const mime={'.html':'text/html; charset=utf-8','.css':'text/css; charset=utf-8','.js':'text/javascript; charset=utf-8','.svg':'image/svg+xml'};
const server=createServer(async(req,res)=>{
 try {
   const path=urlPath(req);
   if(path.startsWith('/api/')) return await api(req,res,path);
   const decoded=decodeURIComponent(path); const relative=normalize(decoded==='/'?'index.html':decoded.slice(1));
   if(relative.startsWith('..')) return send(res,403,'Forbidden','text/plain');
   const file=join(publicDir,relative);
   try { if(!(await stat(file)).isFile()) throw new Error(); } catch { return send(res,404,'Not found','text/plain'); }
   res.writeHead(200,{'Content-Type':mime[extname(file)]||'application/octet-stream','Cache-Control':'no-cache'}); createReadStream(file).pipe(res);
 } catch(err) { const status=/пуст|Введите|Некоррект|Неизвестн|Нет данных|большой/.test(err.message)?400:500; send(res,status,{error:err.message||'Внутренняя ошибка'}); }
});
const port=Number(process.env.PORT)||3000;
server.listen(port,'127.0.0.1',()=>console.log(`Daily Planner: http://localhost:${port}`));
for (const sig of ['SIGINT','SIGTERM']) process.on(sig,()=>{db.close();server.close(()=>process.exit(0));});
