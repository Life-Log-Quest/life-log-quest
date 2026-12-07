import { IDS } from '../../lib/catalog.js';
const MOODS=new Set(['01','02','03','04','05']);
const RESULTS=new Set(['easy','expected','hard','skip']);
const json=(value,status=200,extra={})=>new Response(JSON.stringify(value),{status,headers:{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff',...extra}});
const day=(offset=0)=>new Date(Date.now()+9*3600000+offset*86400000).toISOString().slice(0,10);
function validDate(s){return typeof s==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(s)&&s>=day(-29)&&s<=day()&&Number.isFinite(Date.parse(s))&&new Date(s).toISOString().slice(0,10)===s;}
function exact(obj,keys){return obj&&typeof obj==='object'&&!Array.isArray(obj)&&Object.keys(obj).length===keys.length&&keys.every(k=>Object.hasOwn(obj,k));}
// Daily rotating HMAC of Cloudflare's connecting IP. No raw IP in D1.
// Limits are provisional; shared connections can share a quota.
const LIMITS={GET:{global:[5000,5000,0],client:[60,300,0]},POST:{global:[2000,2000,3000],client:[12,100,240]}};
const enc=new TextEncoder();
async function bucketKey(secret,ip,date){
 const key=await crypto.subtle.importKey('raw',enc.encode(secret),{name:'HMAC',hash:'SHA-256'},false,['sign']);
 const digest=await crypto.subtle.sign('HMAC',key,enc.encode('llq-rate-v1:'+date+':'+ip));
 return Array.from(new Uint8Array(digest),x=>x.toString(16).padStart(2,'0')).join('');
}
// Client and global quotas are reserved atomically in one D1 batch.
// A blocked client never consumes the shared global budget.
async function admit(request,env,rows){
 const ip=request.headers.get('CF-Connecting-IP');
 if(!ip||ip.length>64||!env.LLQ_RATE_SECRET||!/^[a-fA-F0-9]{64}$/.test(env.LLQ_RATE_SECRET))return 'unavailable';
 const now=Date.now(), date=new Date(now+9*3600000).toISOString().slice(0,10),minute=Math.floor(now/60000),scope=request.method;
 const limits=LIMITS[scope],key=await bucketKey(env.LLQ_RATE_SECRET,ip,date);
 const [perMinute,perDay,perRows]=limits.client;
 const [,globalDay,globalRows]=limits.global;
 if(rows>perRows||rows>globalRows)return 'rate';
 const client=env.DB.prepare(`INSERT INTO rumor_rate_limits(bucket_day,scope,bucket_key,minute_slot,minute_requests,day_requests,day_rows)
 SELECT ?,?,?,?,1,1,? WHERE NOT EXISTS (
  SELECT 1 FROM rumor_rate_limits WHERE bucket_day=? AND scope=? AND bucket_key='global'
  AND (day_requests>=? OR day_rows+?>?)
 )
 ON CONFLICT(bucket_day,scope,bucket_key) DO UPDATE SET
 minute_slot=excluded.minute_slot,
 minute_requests=CASE WHEN rumor_rate_limits.minute_slot=excluded.minute_slot THEN rumor_rate_limits.minute_requests+1 ELSE 1 END,
 day_requests=rumor_rate_limits.day_requests+1,
 day_rows=rumor_rate_limits.day_rows+excluded.day_rows
 WHERE (rumor_rate_limits.minute_slot<excluded.minute_slot OR (rumor_rate_limits.minute_slot=excluded.minute_slot AND rumor_rate_limits.minute_requests<?))
 AND rumor_rate_limits.day_requests<? AND rumor_rate_limits.day_rows+excluded.day_rows<=?`).bind(date,scope,key,minute,rows,date,scope,globalDay,rows,globalRows,perMinute,perDay,perRows);
 const global=env.DB.prepare(`INSERT INTO rumor_rate_limits(bucket_day,scope,bucket_key,minute_slot,minute_requests,day_requests,day_rows)
 SELECT ?,?,'global',?,1,1,? WHERE changes()=1
 ON CONFLICT(bucket_day,scope,bucket_key) DO UPDATE SET
 minute_slot=excluded.minute_slot,
 minute_requests=CASE WHEN rumor_rate_limits.minute_slot=excluded.minute_slot THEN rumor_rate_limits.minute_requests+1 ELSE 1 END,
 day_requests=rumor_rate_limits.day_requests+1,
 day_rows=rumor_rate_limits.day_rows+excluded.day_rows RETURNING day_requests`).bind(date,scope,minute,rows);
 const [,reservation]=await env.DB.batch([client,global]);
 return reservation.results?.length===1?null:'rate';
}
const blocked=(reason)=>reason==='rate'?json({error:'rate'},429,{'Retry-After':'60'}):json({error:'unavailable'},503);
export async function onRequest({request,env}){
 const url=new URL(request.url);
 // Explicit hostname and environment pairing; default disabled.
 const enabled=url.protocol==='https:' && ((url.hostname==='life-log-quest.pages.dev' && env.LLQ_STATS_ENABLED==='production') || (/^[a-z0-9-]+\.life-log-quest\.pages\.dev$/.test(url.hostname) && env.LLQ_STATS_ENABLED==='preview'));
 if(!enabled||!env.DB)return json({error:'disabled'},503);
 try{
  if(url.search||url.pathname!=='/api/rumors')return json({error:'path'},400);
  if(request.method==='GET'){
   const reason=await admit(request,env,0);if(reason)return blocked(reason);
   const q=env.DB.prepare('SELECT quest_id,mood_code,SUM(report_count) AS report_count FROM quest_stats WHERE report_date BETWEEN ? AND ? GROUP BY quest_id,mood_code HAVING SUM(report_count)>=5 ORDER BY report_count DESC,quest_id,mood_code LIMIT 20').bind(day(-6),day());
   const r=env.DB.prepare('SELECT quest_id,mood_code,result_code,SUM(report_count) AS report_count FROM quest_results WHERE report_date BETWEEN ? AND ? GROUP BY quest_id,mood_code,result_code HAVING SUM(report_count)>=5 ORDER BY report_count DESC,quest_id,mood_code,result_code LIMIT 20').bind(day(-6),day());
   const [a,b]=await env.DB.batch([q,r]);return json({quests:a.results,results:b.results});
  }
  if(request.method!=='POST')return json({error:'method'},405,{'Allow':'GET, POST'});
  if(request.headers.get('Origin')!==url.origin)return json({error:'origin'},403);
  if(!/^application\/json(?:\s*;|$)/i.test(request.headers.get('Content-Type')||''))return json({error:'content_type'},415);
  const declared=request.headers.get('Content-Length');if(declared!==null&&(!/^\d+$/.test(declared)||Number(declared)>8192))return json({error:'size'},413);
  const reader=request.body?.getReader();if(!reader)return json({error:'body'},400);
  let size=0;const chunks=[];while(true){const {done,value}=await reader.read();if(done)break;size+=value.byteLength;if(size>8192){void reader.cancel().catch(()=>{});return json({error:'size'},413);}chunks.push(value);}
  let data;try{data=JSON.parse(await new Blob(chunks).text());}catch{return json({error:'json'},400);}
  if(!exact(data,['kind','report_date','rows'])||!['quest','result'].includes(data.kind)||!validDate(data.report_date)||!Array.isArray(data.rows)||data.rows.length<1||data.rows.length>20)return json({error:'schema'},400);
  const isResult=data.kind==='result', keys=isResult?['token','quest_id','mood_code','result_code']:['token','quest_id','mood_code'];
  if(!data.rows.every(r=>exact(r,keys)&&typeof r.token==='string'&&/^[a-f0-9]{64}$/.test(r.token)&&IDS.has(r.quest_id)&&MOODS.has(r.mood_code)&&(!isResult||RESULTS.has(r.result_code))))return json({error:'row'},400);
  // All schema checks precede reservation; no invalid report enters D1.
  const reason=await admit(request,env,data.rows.length);if(reason)return blocked(reason);
  const queries=[];
  for(const r of data.rows){
   // Each pair is executed in one D1 batch transaction; changes() gates the counter.
   queries.push(env.DB.prepare('INSERT INTO report_receipts(token,report_date) VALUES(?,?) ON CONFLICT(token) DO NOTHING').bind(data.kind+':'+r.token,data.report_date));
   if(isResult)queries.push(env.DB.prepare('INSERT INTO quest_results(report_date,quest_id,mood_code,result_code,report_count) SELECT ?,?,?,?,1 WHERE changes()=1 ON CONFLICT(report_date,quest_id,mood_code,result_code) DO UPDATE SET report_count=report_count+1').bind(data.report_date,r.quest_id,r.mood_code,r.result_code));
   else queries.push(env.DB.prepare('INSERT INTO quest_stats(report_date,quest_id,mood_code,report_count) SELECT ?,?,?,1 WHERE changes()=1 ON CONFLICT(report_date,quest_id,mood_code) DO UPDATE SET report_count=report_count+1').bind(data.report_date,r.quest_id,r.mood_code));
  }
  await env.DB.batch(queries);return json({ok:true});
 }catch{return json({error:'unavailable'},503);}
}
