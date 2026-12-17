// Finite frozen HTTP/oracle qualification, not a deployment orchestrator.
// Start the private Compose replicas/tunnels first. Never loads .env or invokes
// models. Writes exclusive evidence files; a failure requires diagnosis, not retry.
import fs from 'node:fs';
import http from 'node:http';
import {spawn, execFile} from 'node:child_process';
import {promisify} from 'node:util';
const exec=promisify(execFile);
const [mode,population,tag]=process.argv.slice(2);
if(!['baseline','added','diagnostic','bucket-cpu','failure','cold','cold-cursors','page-memory','page-local'].includes(mode)||!/^33\d{3}$/.test(population??'')||!/^[a-z0-9-]+$/.test(tag??''))throw Error('usage: run-scaleout.mjs baseline|added|diagnostic|bucket-cpu|failure|cold|cold-cursors|page-memory|page-local population unique-tag');
const pageMemory=['page-memory','page-local'].includes(mode), singleReader=['baseline','page-local'].includes(mode);
const primary='colima-json-qualification',remote='colima-json-scaleout';
const services=[
  [primary,'collection-scaleout-query-1',2,1073741824],
  [primary,'collection-scaleout-background-1',4,2147483648],
  [primary,'json-storage-lake-preflight-minio-1',['bucket-cpu','failure','cold','cold-cursors','page-memory','page-local'].includes(mode)?2:1,536870912],
  [primary,'json-storage-lake-preflight-catalog-1',1,805306368],
  [primary,'json-storage-lake-preflight-postgres-1',1,536870912],
  [primary,'lake-maintenance-handoff',2,2147483648],
];
if(!singleReader)services.push([remote,'collection-scaleout-query-remote-1',2,1073741824]);
const docker=async(context,...args)=>(await exec('docker',['--context',context,...args],{timeout:15000,maxBuffer:4<<20})).stdout.trim();
const sockets={};
for(const [context,cpus] of mode==='page-local'?[[primary,4]]:[[primary,8],[remote,2]]){
  if(Number(await docker(context,'info','--format','{{.NCPU}}'))!==cpus)throw Error('VM CPU allocation differs');
  const address=await docker(context,'context','inspect',context,'--format','{{.Endpoints.docker.Host}}');
  if(!address.startsWith('unix://'))throw Error('local Docker socket required');sockets[context]=address.slice(7);
  const running=(await docker(context,'ps','--format','{{.Names}}')).split(/\s+/).filter(Boolean).sort();
  const expected=services.filter(s=>s[0]===context).map(s=>s[1]).sort();
  if(JSON.stringify(running)!==JSON.stringify(expected))throw Error(`unexpected active services in ${context}: ${running}`);
}
const resources=[];
for(const [context,name,cpu,memory] of services){
  const r=JSON.parse(await docker(context,'inspect','--format','{{json .HostConfig}}',name));
  if(r.NanoCpus!==cpu*1e9||r.Memory!==memory)throw Error(`resource mismatch ${name}`);
  resources.push({context,name,nano_cpus:r.NanoCpus,memory_bytes:r.Memory,image:await docker(context,'inspect','--format','{{.Image}}',name)});
}
const engines=resources.filter(s=>s.name.startsWith('collection-scaleout-'));
// page-memory executes ONLY on the primary; others are observed but idle.
// It may carry diagnostic instrumentation and is not a replica comparison.
if(mode!=='page-memory'&&new Set(engines.map(s=>s.image)).size!==1)throw Error('replicas do not use identical built image');
for(const port of singleReader?[18091]:[18091,18092]){
  const ready=await fetch(`http://127.0.0.1:${port}/readyz`,{signal:AbortSignal.timeout(3000)});
  if(ready.status!==204)throw Error(`API ${port} is not ready; do not start workload`);
}
const prefix=`tests/lakecontract/scaleout-${tag}`;
const log=fs.openSync(`${prefix}.log`,'wx'),evidence=fs.openSync(`${prefix}-services.json`,'wx');
function stats(context,name){return new Promise((resolve,reject)=>{
  const req=http.get({socketPath:sockets[context],path:`/containers/${name}/stats?stream=false&one-shot=true`},r=>{
    let wire='';r.setEncoding('utf8');r.on('data',v=>wire+=v);r.on('end',()=>{try{if(r.statusCode!==200)throw Error(`stats ${r.statusCode}`);resolve(JSON.parse(wire));}catch(e){reject(e)}});
  });req.setTimeout(5000,()=>req.destroy(Error('stats deadline')));req.on('error',reject);
})}
const samples=[],boundaries=[],pending=[],measurementErrors=[];
async function sample(label){
  const began=Date.now();
  const rows=await Promise.all(services.map(async([context,name])=>{
    try{const r=await stats(context,name);return {context,name,cpu:r.cpu_stats,memory:r.memory_stats,io:r.blkio_stats,networks:r.networks,read:r.read};}
    catch(e){return {context,name,error:e.message};}
  }));
  samples.push({label,began,ended:Date.now(),rows});
}
async function boundedState(){return Promise.all(engines.map(async({context,name})=>{
  const out={context,name};
  // An OOM/stopped container is evidence, not a reason to lose all samples.
  try{out.state=JSON.parse(await docker(context,'inspect','--format','{{json .State}}',name));}catch(e){out.error=e.message;return out;}
  try{
    out.memory_events=await docker(context,'exec',name,'cat','/sys/fs/cgroup/memory.events');
    out.spill=await docker(context,'exec',name,'sh','-c','if [ -d /src/.tmp ]; then du -sk /src/.tmp; else printf "0 absent\\n"; fi');
  }catch(e){out.error=e.message;}
  return out;
}));}
const meter=async()=>{const r=await fetch('http://127.0.0.1:19000/__qualification/metrics',{signal:AbortSignal.timeout(5000)});if(!r.ok)throw Error('meter unavailable');return r.json();};
const scanner=async()=>['failure','cold','cold-cursors'].includes(mode)?await docker(primary,'exec','-e','MC_HOST_fixture=http://lake-local:lake-local-test-password@localhost:9000','json-storage-lake-preflight-minio-1','mc','admin','prometheus','metrics','fixture','scanner','--api-version','v3'):null;
const scannerBefore=await scanner();
const before=await boundedState();await sample('preflight');
if(before.some(s=>s.error))throw Error('incomplete preflight state; workload not started');
let metrics,partial='',busy=false;
const timer=setInterval(()=>{if(busy)return;busy=true;pending.push(sample('interval').finally(()=>busy=false));},1000);
const env={...process.env,LAKE_INTEGRATION:'1',LAKE_SCALEOUT_ENDPOINTS:singleReader?'http://127.0.0.1:18091':'http://127.0.0.1:18091,http://127.0.0.1:18092',LAKE_SCALEOUT_POPULATION:population,LAKE_SCALEOUT_WAREHOUSE:'preflight_1792189264997283105',LAKE_SCALEOUT_CONTROL_DSN:'postgres://lake:lake-local-test@127.0.0.1:15439/lake_control?sslmode=disable'};
if(mode==='diagnostic')env.LAKE_SCALEOUT_EARLY_PROFILE='1';
if(mode==='failure')env.LAKE_SCALEOUT_FAILURE='1';
if(mode==='cold')env.LAKE_SCALEOUT_COLD_MAINTENANCE='1';
if(mode==='cold-cursors')env.LAKE_SCALEOUT_COLD_CURSORS='1';
if(pageMemory)env.LAKE_SCALEOUT_PAGE_MEMORY='1';
const child=spawn('/tmp/json-storage-scaleout-test',['-test.run',pageMemory?'^TestLakeScaleoutPageMemory$':mode==='cold-cursors'?'^TestLakeScaleoutColdCursors$':mode==='cold'?'^TestLakeScaleoutColdMaintenance$':mode==='failure'?'^TestLakeScaleoutFailure$':mode==='diagnostic'?'^TestLakeScaleoutEarlyProfile$':'^TestLakeScaleoutCapacity$','-test.v',mode==='cold'?'-test.timeout=300s':pageMemory?'-test.timeout=100s':'-test.timeout=180s'],{env});
function output(chunk){fs.writeSync(log,chunk);process.stdout.write(chunk);partial+=chunk;const lines=partial.split('\n');partial=lines.pop();for(const line of lines){
  const b=line.match(/scaleout_boundary (start|end) unix_ms=(\d+)/);if(b){const mark={kind:b[1],fixture_ms:Number(b[2]),observed_ms:Date.now()};boundaries.push(mark);pending.push(Promise.all([sample(b[1]),meter().then(io=>mark.io=io)]).catch(e=>measurementErrors.push(e.message)));}
  const m=line.match(/scaleout_metrics (\{.*\})/);if(m)metrics=JSON.parse(m[1]);
}}
child.stdout.on('data',output);child.stderr.on('data',output);
const result=await new Promise(resolve=>{child.on('error',e=>resolve({error:e.message}));child.on('exit',(code,signal)=>resolve({code,signal}));});
clearInterval(timer);await Promise.all(pending);const after=await boundedState();await sample('final');
const failures=[...measurementErrors];
for(const sample of samples)for(const row of sample.rows)if(row.error)failures.push(row.error);
for(let i=0;i<before.length;i++){
  if(after[i].error)failures.push(`${after[i].name}: ${after[i].error}`);
  if(!after[i].state?.Running||after[i].state?.OOMKilled)failures.push(`${after[i].name} stopped or OOM`);
  if(!after[i].memory_events)continue;
  const parse=s=>Object.fromEntries(s.trim().split('\n').map(line=>{const [k,v]=line.split(/\s+/);return[k,Number(v)]}));
  const b=parse(before[i].memory_events),a=parse(after[i].memory_events);
  const restarted=['failure','cold','cold-cursors'].includes(mode)&&after[i].name==='collection-scaleout-query-remote-1';
  // Restart creates a new cgroup. Preserve both populations, never subtract
  // counters across that reset; in-lane samples below retain pre-kill evidence.
  for(const k of ['max','oom','oom_kill'])if((restarted?a[k]:a[k]-b[k])!==0)failures.push(`${after[i].name} memory ${k} changed`);
}
let scannerAfter;try{scannerAfter=await scanner();}catch(e){failures.push(e.message);}
const record={mode,population:Number(population),resources,result,metrics,boundaries,before,after,samples,failures,scannerBefore,scannerAfter,measurement_note:'Docker stats samples carry collection times; start/end snapshots are asynchronous to workload log receipt. Spill checks are boundary observations, not a guaranteed peak. Meter covers engine S3 traffic; catalog-internal bucket traffic is included only in service/network counters. Scanner counters include all retained fixture buckets, not just query data. '+(mode==='page-local'?'Single-reader memory regression on the original four-CPU VM; not a cross-host capacity comparison.':'Two kernels share physical host resources.')};
fs.writeFileSync(evidence,JSON.stringify(record,null,2)+'\n');fs.closeSync(evidence);fs.closeSync(log);
if(result.code!==0||failures.length)process.exitCode=1;
