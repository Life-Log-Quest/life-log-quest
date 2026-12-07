import { IDS } from '../../lib/catalog.js';
const MOODS=new Set(['01','02','03','04','05']);
const RESULTS=new Set(['easy','expected','hard','skip']);
const json=(value,status=200)=>new Response(JSON.stringify(value),{status,headers:{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff'}});
const day=(offset=0)=>new Date(Date.now()+9*3600000+offset*86400000).toISOString().slice(0,10);
function validDate(s){return typeof s==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(s)&&s>=day(-30)&&s<=day(1)&&Number.isFinite(Date.parse(s))&&new Date(s).toISOString().slice(0,10)===s;}
function exact(obj,keys){return obj&&typeof obj==='object'&&!Array.isArray(obj)&&Object.keys(obj).length===keys.length&&keys.every(k=>Object.hasOwn(obj,k));}
export async function onRequest({request,env}){
 const url=new URL(request.url);
 // Intentionally cannot run on the production hostname.
 if(!/^[a-z0-9-]+\.life-log-quest\.pages\.dev$/.test(url.hostname)||env.LLQ_STATS_ENABLED!=='preview'||!env.DB)return json({error:'disabled'},503);
 try{
  if(request.method==='GET'){
   const q=env.DB.prepare('SELECT quest_id,mood_code,SUM(report_count) AS report_count FROM quest_stats WHERE report_date BETWEEN ? AND ? GROUP BY quest_id,mood_code HAVING SUM(report_count)>=5 ORDER BY report_count DESC,quest_id,mood_code LIMIT 20').bind(day(-6),day());
   const r=env.DB.prepare('SELECT quest_id,mood_code,result_code,SUM(report_count) AS report_count FROM quest_results WHERE report_date BETWEEN ? AND ? GROUP BY quest_id,mood_code,result_code HAVING SUM(report_count)>=5 ORDER BY report_count DESC,quest_id,mood_code,result_code LIMIT 20').bind(day(-6),day());
   const [a,b]=await env.DB.batch([q,r]);return json({quests:a.results,results:b.results});
  }
  if(request.method!=='POST')return json({error:'method'},405);
  if(request.headers.get('Origin')!==url.origin)return json({error:'origin'},403);
  if(!/^application\/json(?:;|$)/i.test(request.headers.get('Content-Type')||''))return json({error:'content_type'},415);
  const reader=request.body?.getReader();if(!reader)return json({error:'body'},400);
  let size=0;const chunks=[];while(true){const {done,value}=await reader.read();if(done)break;size+=value.byteLength;if(size>12000){await reader.cancel();return json({error:'size'},413);}chunks.push(value);}
  let data;try{data=JSON.parse(await new Blob(chunks).text());}catch{return json({error:'json'},400);}
  if(!exact(data,['kind','report_date','rows'])||!['quest','result'].includes(data.kind)||!validDate(data.report_date)||!Array.isArray(data.rows)||data.rows.length<1||data.rows.length>20)return json({error:'schema'},400);
  const isResult=data.kind==='result', keys=isResult?['token','quest_id','mood_code','result_code']:['token','quest_id','mood_code'];
  if(!data.rows.every(r=>exact(r,keys)&&typeof r.token==='string'&&/^[a-f0-9]{64}$/.test(r.token)&&IDS.has(r.quest_id)&&MOODS.has(r.mood_code)&&(!isResult||RESULTS.has(r.result_code))))return json({error:'row'},400);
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
