// One frozen retained-fixture run. No resource changes, retries or setup.
// Only explicit subtree-live forwards model credentials, by env name, never values
// in arguments or logs. Counters are sampled at logged workload boundaries, with
// observed clock/command offsets retained rather than claimed simultaneous.
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {spawn, execFile} from 'node:child_process';
import {promisify} from 'node:util';
import http from 'node:http';
const exec = promisify(execFile);
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const [mode, tag] = process.argv.slice(2);
const tests = {
  'subtree-seed':'TestLakeSubtreeVolumeSeed',
  'subtree-cold':'TestLakeSubtreeVolumeCold',
  'subtree-load':'TestLakeSubtreeVolumeLoad',
  'subtree-live':'TestLakeSubtreeVolumeLive',
  'subtree-sustained-one':'TestLakeSubtreeSustainedOne',
  'subtree-sustained-three':'TestLakeSubtreeSustainedThree',
  'subtree-sustained-current':'TestLakeSubtreeSustainedCurrent',
  'subtree-sustained-diagnostic':'TestLakeSubtreeSustainedDiagnostic',
  'subtree-stable-claim':'TestLakeSubtreeSustainedStableClaim',
  'subtree-stable-current':'TestLakeSubtreeStableClaimCurrent',
  'subtree-memory-budget':'TestLakeSubtreeSustainedMemoryBudget',
  'subtree-memory-current':'TestLakeSubtreeMemoryBudgetCurrent',
  'subtree-memory-batch':'TestLakeSubtreeSustainedBatchedInventory',
  'subtree-memory-batch-current':'TestLakeSubtreeBatchedInventoryCurrent',
  'subtree-memory-deadline':'TestLakeSubtreeSustainedDeadlineClaim',
  'subtree-memory-deadline-current':'TestLakeSubtreeDeadlineClaimCurrent',
  'subtree-memory-byte-cache':'TestLakeSubtreeSustainedByteCache',
  'subtree-memory-byte-cache-current':'TestLakeSubtreeByteCacheCurrent',
  'subtree-memory-byte-cache-diagnostic':'TestLakeSubtreeByteCacheSetupDiagnostic',
  'subtree-memory-byte-cache-three':'TestLakeSubtreeSustainedThreeReaders',
  'subtree-memory-byte-cache-three-current':'TestLakeSubtreeThreeReadersCurrent',
  cold:'TestLakeLayoutMatchProfile',
  capacity:'TestLakeLayoutMatchCapacity',
  'balanced-grow':'TestLakeBalancedVolumeGrow',
  'balanced-resume':'TestLakeBalancedVolumeResume',
  'balanced-worker-resume':'TestLakeBalancedVolumeWorkerResume',
  'balanced-cold':'TestLakeBalancedVolumeCold',
  'balanced-baseline':'TestLakeBalancedVolumeBaseline',
  'balanced-capacity':'TestLakeBalancedVolumeCapacity',
  'balanced-publication-diagnostic':'TestLakeBalancedPublicationDiagnostic',
  'balanced-publication-recovery':'TestLakeBalancedPublicationRecovery',
  'source-profile':'TestLakeSourceCheckProfile',
  'source-cold':'TestLakeSourceCheckCold',
  'source-capacity':'TestLakeSourceCheckCapacity',
  'stage-cold':'TestLakeQueryStageCold',
  'stage-capacity':'TestLakeQueryStageCapacity',
  'queue-attribution':'TestLakeQueryQueueAttribution',
  'added-cold':'TestLakeQueryAddedComputeCold',
  'added-capacity':'TestLakeQueryAddedCompute',
  'offered-baseline':'TestLakeQueryOfferedBaseline',
  'offered-added':'TestLakeQueryOfferedAdded',
  'two-gib-grow':'TestLakeTwoGiBVolumeGrow',
  'two-gib-cold':'TestLakeTwoGiBCold',
  'two-gib-diagnostic':'TestLakeTwoGiBFailureDiagnostic',
  'two-gib-load':'TestLakeTwoGiBLoad',
  'two-gib-regressions':'TestLake(ArrayRelationships|ArrayRelationshipsProjected|ProjectionSchemaFallback|QueryFieldCoverage|QueryCoverageEvidence|RecordPages|QueryShapes|NestedRootArrays|QueryFailureAndRootArray|JoinTree|RelationshipValidation|RelationshipValidationProjected|PublishedSchemaNonblocking|PublishedSchemaProjectedNonblocking)',
  'source-regressions':'TestLake(ArrayRelationships|ArrayRelationshipsProjected|ProjectionSchemaFallback|QueryFieldCoverage|QueryCoverageEvidence|RecordPages|QueryShapes|NestedRootArrays|QueryFailureAndRootArray|JoinTree|RelationshipValidation|RelationshipValidationProjected|PublishedSchemaNonblocking|PublishedSchemaProjectedNonblocking)',
};
if (!Object.hasOwn(tests,mode) || !/^[a-z0-9-]{1,80}$/.test(tag ?? '')) throw Error(`Usage: node scripts/run-layout-matching.mjs ${Object.keys(tests).join('|')} unique-tag`);
const base = path.join(root, 'tests/lakecontract', `matching-${tag}`);
const log = fs.openSync(`${base}.log`, 'wx');
const countersFile = fs.openSync(`${base}-services.json`, 'wx');
const context = ['--context', 'colima-json-qualification'];
const offered = mode==='offered-baseline'||mode==='offered-added';
const added = mode==='added-cold'||mode==='added-capacity'||mode==='offered-added'||mode.startsWith('two-gib-')||mode.startsWith('subtree-');
const warehouse = mode.startsWith('subtree-') ? process.env.LAKE_SUBTREE_WAREHOUSE : 'preflight_1792173213589917989';
if (mode.startsWith('subtree-') && mode!=='subtree-seed' && !/^preflight_[0-9]+$/.test(warehouse ?? '')) throw Error('Explicit LAKE_SUBTREE_WAREHOUSE required; no implicit partial-fixture resume');
const vmCPUs = Number((await exec('docker',[...context,'info','--format','{{.NCPU}}'])).stdout.trim());
if ((added && vmCPUs!==8) || ((mode==='queue-attribution'||mode==='offered-baseline') && vmCPUs!==4)) throw Error(`unexpected VM CPUs ${vmCPUs}`);
const services = ['lake-maintenance-handoff', 'json-storage-lake-preflight-minio-1', 'json-storage-lake-preflight-catalog-1', 'json-storage-lake-preflight-postgres-1'];
if (mode.startsWith('subtree-memory-')) {
  const target=(await exec('docker',[...context,'exec',services[1],'printenv','GOMEMLIMIT'])).stdout.trim();
  if(target!=='320MiB') throw Error('Expected frozen MinIO GOMEMLIMIT=320MiB');
}
if (mode.startsWith('subtree-memory-byte-cache')) {
  const args=JSON.parse((await exec('docker',[...context,'inspect','--format','{{json .Config.Cmd}}',services[1]])).stdout);
  const at=args.indexOf('--memlimit');
  if(at<0 || args[at+1]!=='320MiB') throw Error('Pinned MinIO overrides GOMEMLIMIT: explicit --memlimit 320MiB required');
}
const bystanders = mode==='queue-attribution'||added||offered?(await exec('docker',[...context,'ps','--format','{{.Names}}'])).stdout.trim().split(/\s+/).filter(s=>s && !services.includes(s)):[];
const sampledServices = [...services,...bystanders];
const endpoint = (await exec('docker',[...context,'context','inspect','colima-json-qualification','--format','{{.Endpoints.docker.Host}}'])).stdout.trim();
if (!endpoint.startsWith('unix://')) throw Error('Qualification requires a local Docker socket');
const resources = [];
for (const service of services) {
  const wire = (await exec('docker',[...context,'inspect','--format','{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.State.Running}}',service])).stdout.trim().split(/\s+/);
  const entry = {service,nano_cpus:Number(wire[0]),memory_bytes:Number(wire[1]),running:wire[2]==='true'};
  resources.push(entry);
  const treatment = mode==='balanced-capacity'||added;
  const expectedCPU = service===services[0]?(added?6e9:4e9):service===services[2]?1e9:(treatment?1e9:5e8);
  const expectedMemory = service===services[0]?2147483648:service===services[2]?805306368:536870912;
  if (!entry.running || entry.nano_cpus!==expectedCPU || entry.memory_bytes!==expectedMemory) throw Error(`resource mismatch ${service}`);
}
function dockerStats(service) {
  return new Promise((resolve,reject) => {
    const req=http.get({socketPath:endpoint.slice(7),path:`/containers/${encodeURIComponent(service)}/stats?stream=false&one-shot=true`},res=>{
      let body='';
      res.setEncoding('utf8');res.on('data',s=>{body+=s;});
      res.on('end',()=>{try{if(res.statusCode!==200)throw Error(`stats HTTP ${res.statusCode}`);resolve(JSON.parse(body));}catch(e){reject(e);}});
      res.on('error',reject);
    });
    req.setTimeout(5000,()=>req.destroy(Error('stats timeout')));req.on('error',reject);
  });
}
const pending = [], counters = [];
function sample(boundary, fixtureMS) {
  const receivedMS = Date.now();
  pending.push(Promise.all(sampledServices.map(async service => {
    const startedMS = Date.now();
    try {
      const stats = await dockerStats(service);
      const c=stats.cpu_stats, throttle=c?.throttling_data;
      if (!Number.isFinite(c?.cpu_usage?.total_usage) || !Number.isFinite(throttle?.throttled_time)) throw Error('missing stats CPU counters');
      const cpu = {usage_usec:c.cpu_usage.total_usage/1000,throttled_usec:throttle.throttled_time/1000,nr_periods:throttle.periods,nr_throttled:throttle.throttled_periods};
      counters.push({boundary,service,fixture_ms:fixtureMS,received_ms:receivedMS,started_ms:startedMS,finished_ms:Date.now(),sample_read_at:stats.read,cpu,memory:stats.memory_stats});
    } catch (e) { counters.push({boundary,service,fixture_ms:fixtureMS,started_ms:startedMS,finished_ms:Date.now(),error:e.message,stdout:e.stdout ?? '',stderr:e.stderr ?? ''}); }
  })));
}
const test = tests[mode];
// Fail before workload admission if the metric source is unavailable. Unlike
// exec(cat), the stats endpoint also works for the shell-less catalog image.
await Promise.all(sampledServices.map(async service => {
  const stats = await dockerStats(service);
  if (!Number.isFinite(stats.cpu_stats?.cpu_usage?.total_usage) || !Number.isFinite(stats.cpu_stats?.throttling_data?.throttled_time)) throw Error(`stats preflight failed ${service}`);
}));
const profileEnv = mode==='source-profile'?['-e','LAKE_SOURCE_PROFILE_DIR=/tmp']:[];
if(mode==='subtree-sustained-diagnostic' && process.env.LAKE_SUBTREE_PROBE_IO==='1') profileEnv.push('-e','LAKE_SUBTREE_PROBE_IO=1');
const childEnv = {...process.env};
if (mode==='subtree-live') {
  const keys=['PLANNER_PROVIDER','PLANNER_MODEL','PLANNER_BASE_URL','PLANNER_ALLOW_REMOTE','PLANNER_MAX_OUTPUT_TOKENS','PLANNER_REQUEST_TIMEOUT_SECONDS','PLANNER_REASONING_EFFORT','OPENAI_API_KEY','OPENAI_BASE_URL'];
  for (const line of fs.readFileSync(path.join(root,'.env'),'utf8').split(/\r?\n/)) {
    const at=line.indexOf('='); if(at<1) continue;
    const key=line.slice(0,at).trim(); if(!keys.includes(key)) continue;
    let value=line.slice(at+1).trim();
    if ((value.startsWith('"')&&value.endsWith('"'))||(value.startsWith("'")&&value.endsWith("'"))) value=value.slice(1,-1);
    childEnv[key]=value;
  }
  // Same frozen development model/settings as the previous volume live gate.
  // The Go harness remains provider/model agnostic through modelwire.FromEnv.
  Object.assign(childEnv,{PLANNER_PROVIDER:'openai',PLANNER_MODEL:'gpt-5.4-2026-03-05',PLANNER_ALLOW_REMOTE:'true',PLANNER_MAX_OUTPUT_TOKENS:'4096',PLANNER_REQUEST_TIMEOUT_SECONDS:'28',PLANNER_REASONING_EFFORT:'medium'});
  if(!childEnv.OPENAI_API_KEY) throw Error('Missing configured model key');
  profileEnv.push('-e','LAKE_LIVE_MODEL=1');
  for(const key of keys) if(childEnv[key]!==undefined) profileEnv.push('-e',key);
}
const timeout = mode==='subtree-seed'?'1980s':mode==='two-gib-grow'?'1020s':['balanced-grow','balanced-resume','balanced-worker-resume'].includes(mode)?'720s':mode.endsWith('regressions')?'240s':'150s';
const child = spawn('docker', [...context, 'exec', '-w', '/src/tests/lakecontract', '-e', 'LAKE_INTEGRATION=1', '-e', 'LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions', '-e', `GOMAXPROCS=${added?6:4}`, '-e', `LAKE_LAYOUT_CAPACITY_WAREHOUSE=${warehouse ?? ''}`, '-e', `LAKE_SUBTREE_VOLUME=${mode==='subtree-seed'?'1':'0'}`, ...profileEnv, 'lake-maintenance-handoff', '/tmp/lake-layout-load-test', '-test.run', `^${test}$`, '-test.v', '-test.timeout', timeout], {cwd:root,env:childEnv,stdio:['ignore','pipe','pipe']});
let partial = '';
let observedTest = false;
child.stdout.on('data', chunk => {
  fs.writeSync(log,chunk); process.stdout.write(chunk);
  partial += chunk.toString();
  const lines = partial.split('\n'); partial = lines.pop();
  for (const line of lines) {
    if (line.startsWith('=== RUN   ')) observedTest = true;
    const match = line.match(/layout_workload_boundary (start|end) unix_ms=(\d+)/);
    if (match) sample(match[1],Number(match[2]));
  }
});
child.stderr.on('data', b => {fs.writeSync(log,b);process.stderr.write(b);});
const code = await new Promise((resolve,reject) => { child.on('close',resolve);child.on('error',reject); });
await Promise.all(pending);
const effectiveCode = code === 0 && !observedTest ? 1 : (code ?? 1);
if (!observedTest) process.stderr.write('Qualification failed: no selected test executed.\n');
fs.writeSync(countersFile, JSON.stringify({mode,test,code:effectiveCode,process_code:code,observedTest,vmCPUs,resources,bystanders,counter_source:'Docker stats API cumulative CPU nanoseconds converted to microseconds',counters,note:'App clock and stats.read are VM UTC;received/start/end are host UTC. API retrieval and actual stats read timestamps are retained. No claim of simultaneous or per-query exclusive CPU.'},null,2)+'\n');
fs.closeSync(log); fs.closeSync(countersFile);
process.exitCode = effectiveCode;
