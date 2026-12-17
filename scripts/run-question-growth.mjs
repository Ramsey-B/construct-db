// Finite synthetic qualification. Start/copy/compile the isolated test container
// first. Never prints keys or passes their values in process arguments.
// Automatic-discovery profiles: inferred-discovery (20 collections) and
// inferred-discovery-growth (100), inferred-opaque (competing sources),
// inferred-exclusion (versioned source/entity regression), dense-continuation,
// and
// inferred-opaque-preparation (scripted metadata budget check). Compile ./tests/lakecontract to
// /tmp/lake-inferred-discovery-test; scripted means exact compiler baseline,
// live means question-only provider planning without seeded relationship mappings.
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import {fileURLToPath} from 'node:url';
import {spawn, execFileSync} from 'node:child_process';

const root=path.resolve(path.dirname(fileURLToPath(import.meta.url)),'..');
const [mode,tag,requestedProfile='original',requestedCapacity]=process.argv.slice(2);
const topology=requestedProfile==='topology';
const denseContinuation=requestedProfile==='dense-continuation';
const inferredPreparation=['inferred-opaque-preparation','inferred-exclusion-preparation','inferred-requirement-preparation','inferred-drafts'].includes(requestedProfile);
if(inferredPreparation && mode!=='scripted') throw new Error('Metadata preparation is a model-free diagnostic');
if(requestedProfile==='inferred-manufacturing-growth' && mode!=='live') throw new Error('Manufacturing growth uses the live lane');
if(requestedProfile==='inferred-many-namespace' && mode!=='scripted') throw new Error('Many-namespace qualification is a model-free relationship/path/answer capacity gate');
if(requestedProfile==='inferred-ambiguity' && mode!=='live') throw new Error('Ambiguity repetitions use the live lane');
if(['inferred-mixed-scoped','inferred-scope-probe'].includes(requestedProfile) && mode!=='live') throw new Error('Scoped planner diagnosis requires a real model; it is not discovery qualification');
const inferredDiscovery=['inferred-discovery','inferred-discovery-growth','inferred-opaque','inferred-opaque-preparation','inferred-exclusion','inferred-exclusion-preparation','inferred-requirement-preparation','inferred-drafts','inferred-manufacturing','inferred-manufacturing-growth','inferred-ambiguity','inferred-mixed','inferred-mixed-scoped','inferred-scope-probe','inferred-many-namespace'].includes(requestedProfile);
const inferredManyNamespace=requestedProfile==='inferred-many-namespace';
const coldVolume=requestedProfile==='cold-volume';
const arrayMemory=requestedProfile==='array-memory';
const layoutLoad=requestedProfile==='layout-load';
const layoutCapacity=requestedProfile==='layout-capacity';
const volume=requestedProfile==='volume'||coldVolume||arrayMemory||layoutLoad||layoutCapacity;
if(layoutCapacity && mode!=='scripted') throw new Error('Layout-capacity is an executor comparison with no live-provider lane');
if(layoutLoad && mode!=='scripted') throw new Error('Layout-load uses scripted planning and exact replay; no live-provider lane');
if(arrayMemory && mode!=='scripted') throw new Error('Array-memory confirmation has no live-provider lane');
if(coldVolume && mode!=='scripted') throw new Error('Cold-volume execution has no live-provider lane');
const retrievalLoad=['retrieval-load','retrieval-notes','retrieval-diagnostic'].includes(requestedProfile);
if(requestedProfile==='retrieval-diagnostic' && mode!=='scripted') throw new Error('Preparation diagnosis has no live-provider lane');
const capacityCPU=retrievalLoad?(requestedCapacity??'1'):requestedCapacity;
if(retrievalLoad && capacityCPU!=='1') throw new Error('retrieval-load freezes one write/second');
const fieldRanges=requestedProfile==='field-ranges';
const followupLoad=requestedProfile==='followup-load';
const crossDomain=requestedProfile==='crossdomain-followup'||followupLoad;
// crossdomain-followup shares the snapshot binary/provider setup; its Go test
// remains configurable through modelwire.FromEnv outside this frozen runner.
const profile=volume?'discovery-capacity':topology||inferredDiscovery||denseContinuation?'breadth':retrievalLoad?'discovery-ingest':fieldRanges?'snapshot-wide':crossDomain?'snapshot-followup':requestedProfile;
const snapshotProfile=['snapshot-followup','snapshot-wide'].includes(profile);
if(!['scripted','live'].includes(mode) || !/^[a-zA-Z0-9-]{1,80}$/.test(tag??'') || !['original','meaning','thousand','breadth','concurrent','sustained','wide-writes','discovery-writes','discovery-notes','discovery-sustained','discovery-capacity','discovery-ingest','question-policy','larger-graphs','followup','followup-context','snapshot-followup','snapshot-wide'].includes(profile) || (profile==='meaning' && mode!=='scripted') || (profile==='thousand' && mode!=='live') || (profile==='discovery-capacity' ? !(layoutCapacity?['4']:['1','2']).includes(capacityCPU) : profile==='discovery-ingest' ? !['1','2','4'].includes(capacityCPU) : inferredManyNamespace ? !['1','2','4'].includes(capacityCPU) : capacityCPU!==undefined)) {
  throw new Error('Usage: node scripts/run-question-growth.mjs scripted|live unique-evidence-tag [original|dense-continuation|meaning(scripted)|thousand(live)|breadth|concurrent|sustained|wide-writes|discovery-writes|discovery-notes|discovery-sustained|discovery-capacity|discovery-ingest|question-policy|larger-graphs|followup|followup-context|snapshot-followup|snapshot-wide] [capacity CPU: 1|2; ingest writes/sec: 1|2|4]');
}
const followupProfile=['followup','followup-context'].includes(profile);
const env={...process.env};
if(inferredDiscovery) {
  // This runner has copied source, not a bind mount. Refuse stale-source trials
  // before spending provider calls. The binary must still be rebuilt as above.
  const files=execFileSync('rg',['--files','internal/collectionapi','internal/lakerecords','internal/schemacatalog','internal/schemapg','internal/jsonprofile','internal/backgroundwork','internal/modelwire','internal/queryspec','-g','*.go'],{cwd:root,encoding:'utf8'}).trim().split('\n');
  files.push('tests/lakecontract/questions_inferred_discovery_test.go','tests/lakecontract/testdata/questions-inferred-discovery-v1.json','tests/lakecontract/testdata/questions-inferred-opaque-v1.json','tests/lakecontract/schema_acceptance_test.go');
  files.push('tests/lakecontract/testdata/questions-inferred-exclusion-v2.json');
  files.push('tests/lakecontract/testdata/questions-inferred-manufacturing-v1.json');
  files.push('tests/lakecontract/questions_inferred_mixed_test.go','tests/lakecontract/testdata/questions-inferred-mixed-v1.json');
  files.push('tests/lakecontract/testdata/questions-requirement-intents-v1.json');
  files.push('tests/lakecontract/testdata/questions-requirement-intents-v2.json');
  const hashes=execFileSync('docker',['--context','colima-json-qualification','exec','lake-maintenance-handoff','sha256sum',...files],{encoding:'utf8'}).trim().split('\n');
  for(let i=0;i<files.length;i++) {
    const expected=crypto.createHash('sha256').update(fs.readFileSync(path.join(root,files[i]))).digest('hex');
    if(!hashes[i]?.startsWith(expected+' ')) throw new Error(`Stale runner source: ${files[i]}; copy current source and rebuild before running`);
  }
  process.stdout.write(`Runner source preflight matched ${files.length} files\n`);
}
if(denseContinuation) {
  for(const file of ['tests/lakecontract/questions_dense_topology_test.go','internal/collectionapi/question_discovery_inspection.go','internal/collectionapi/question_requirements.go','internal/schemacatalog/transforms.go','internal/schemapg/meaning.go']) {
    const actual=execFileSync('docker',['--context','colima-json-qualification','exec','lake-maintenance-handoff','sha256sum',file],{encoding:'utf8'});
    const expected=crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex');
    if(!actual.startsWith(expected+' ')) throw new Error(`Stale runner source: ${file}; copy current source and rebuild before running`);
  }
  process.stdout.write('Dense continuation runner source preflight matched 5 files\n');
}
if(coldVolume || layoutLoad || layoutCapacity) {
  const df=execFileSync('docker',['--context','colima-json-qualification','exec','lake-maintenance-handoff','df','-Pk','/'],{encoding:'utf8'});
  const availableKiB=Number(df.trim().split('\n').at(-1).trim().split(/\s+/)[3]);
  if(!Number.isFinite(availableKiB)||availableKiB<4*1024*1024) throw new Error(`${requestedProfile} setup needs at least4GiB free in the qualification VM; preserve data and resolve capacity first`);
  process.stdout.write(`${requestedProfile} preflight available_kib=${availableKiB}\n`);
}
if(layoutCapacity && !env.LAKE_LAYOUT_CAPACITY_WAREHOUSE) throw new Error('Explicit retained layout-capacity warehouse required');
if(volume) env.LAKE_VOLUME_CPUS=capacityCPU;
if(coldVolume) env.LAKE_COLD_VOLUME='1';
if(layoutLoad) Object.assign(env,{LAKE_LAYOUT_LOAD:'1',LAKE_LAYOUT_TEST_BINARY:'/tmp/lake-layout-test'});
if(arrayMemory) Object.assign(env,{LAKE_VOLUME_DIAGNOSTIC:'preflight_1792166418817136437',LAKE_VOLUME_DIAGNOSTIC_ROWS:'2048',LAKE_VOLUME_DIAGNOSTIC_ARRAY:'1'});
if(profile==='discovery-capacity') env.LAKE_CAPACITY_CPUS=capacityCPU;
if(profile==='discovery-ingest') env.LAKE_INGEST_RATE=capacityCPU;
if(inferredManyNamespace) env.LAKE_RELATIONSHIP_NAMESPACE_COUNT=capacityCPU;
const keys=['PLANNER_PROVIDER','PLANNER_MODEL','PLANNER_BASE_URL','PLANNER_ALLOW_REMOTE','PLANNER_MAX_OUTPUT_TOKENS','PLANNER_REQUEST_TIMEOUT_SECONDS','PLANNER_REASONING_EFFORT','OPENAI_API_KEY','OPENAI_BASE_URL'];
if(mode==='live') {
  for(const line of fs.readFileSync(path.join(root,'.env'),'utf8').split(/\r?\n/)) {
    const at=line.indexOf('=');if(at<1)continue;
    const key=line.slice(0,at).trim();if(!keys.includes(key))continue;
    let value=line.slice(at+1).trim();
    if((value.startsWith('"')&&value.endsWith('"'))||(value.startsWith("'")&&value.endsWith("'")))value=value.slice(1,-1);
    env[key]=value;
  }
  Object.assign(env,{PLANNER_PROVIDER:'openai',PLANNER_MODEL:'gpt-5.4-2026-03-05',PLANNER_ALLOW_REMOTE:'true',PLANNER_MAX_OUTPUT_TOKENS:'4096',PLANNER_REQUEST_TIMEOUT_SECONDS:'28',PLANNER_REASONING_EFFORT:'medium'});
  if(!env.OPENAI_API_KEY)throw new Error('Missing configured model key');
}
const log=fs.createWriteStream(path.join(root,'tests/lakecontract',`questions-growth-${mode}-${tag}.log`),{flags:'wx'});
// Refuse to run if evidence would overwrite an earlier trial.
await new Promise((resolve,reject)=>{log.once('open',resolve);log.once('error',reject)});
const protocol=`profile=${requestedProfile}; model/API deadlines unchanged; no automatic retries\n`;
process.stdout.write(protocol);log.write(protocol);
if(inferredDiscovery) {
  const exclusionFiles=['tests/lakecontract/testdata/questions-inferred-exclusion-v2.json','tests/lakecontract/testdata/questions-inferred-manufacturing-v1.json','internal/collectionapi/question_scope_ambiguity.go','internal/collectionapi/question_exclusion.go','internal/collectionapi/question_schema.go','internal/collectionapi/question_discovery_schema.go','internal/collectionapi/question_discovery_query.go'];
  exclusionFiles.push('internal/collectionapi/question_intent.go','internal/collectionapi/question_requirements.go','internal/collectionapi/question_requirements_test.go');
  exclusionFiles.push('internal/collectionapi/question_requirement_draft.go','internal/collectionapi/question_requirement_draft_test.go');
  exclusionFiles.push('internal/collectionapi/question_requirement_paths.go','internal/collectionapi/question_requirement_paths_test.go','internal/schemacatalog/transforms.go','internal/schemapg/relationship_preferred_integration_test.go');
  exclusionFiles.push('internal/collectionapi/question_discovery.go','internal/collectionapi/question_discovery_dispatch.go','internal/collectionapi/question_discovery_dispatch_test.go','internal/collectionapi/question_discovery_focus.go','internal/collectionapi/question_discovery_focus_test.go');
  exclusionFiles.push('internal/collectionapi/question_candidate_wire.go','internal/collectionapi/question_candidate_wire_test.go');
  exclusionFiles.push('internal/collectionapi/question_discovery_stability_test.go','internal/collectionapi/question_discovery_inspection.go','internal/collectionapi/question_discovery_compatibility.go');
  exclusionFiles.push('internal/collectionapi/question_field_phrase.go','internal/collectionapi/question_field_phrase_test.go');
  exclusionFiles.push('internal/collectionapi/question_discovery_pages.go','internal/collectionapi/question_discovery_pages_test.go','internal/collectionapi/question_intent.go','internal/collectionapi/question_intent_test.go','internal/collectionapi/question_discovery_search_fallback_test.go');
  exclusionFiles.push('tests/lakecontract/questions_inferred_mixed_test.go','tests/lakecontract/testdata/questions-inferred-mixed-v1.json','internal/schemapg/background_work.go','internal/schemapg/background_claim_integration_test.go');
  exclusionFiles.push('internal/schemapg/background_fairness_integration_test.go','internal/backgroundwork/types.go','internal/schemapg/repository.go','internal/lakerecords/relationship_background.go');
  exclusionFiles.push('internal/lakerecords/relationship_context.go','tests/lakecontract/relationship_hybrid_test.go','internal/backgroundwork/scheduling_group_test.go');
  exclusionFiles.push('internal/lakerecords/relationship_decided_test.go');
  exclusionFiles.push('internal/backgroundwork/claim_batch.go','internal/backgroundwork/claim_batch_test.go','internal/schemapg/background_claim_batch.go','internal/schemapg/background_claim_batch_integration_test.go','internal/lakerecords/relationship_observation_batch.go','internal/lakerecords/relationship_observation_batch_test.go');
  exclusionFiles.push('internal/schemacatalog/relationship_domain_evidence.go','internal/lakerecords/relationship_domain_evidence_test.go','internal/lakerecords/relationship_validation.go','tests/lakecontract/relationship_cost_test.go');
  exclusionFiles.push('internal/schemapg/relationships.go','internal/schemapg/automatic_relationships.go');
  exclusionFiles.push('internal/jsonprofile/domain.go','internal/jsonprofile/domain_test.go','internal/schemapg/relationship_neighbor_integration_test.go');
  exclusionFiles.push('internal/backgroundwork/runner.go','internal/backgroundwork/runner_test.go');
  exclusionFiles.push('internal/schemapg/relationship_context.go','internal/schemapg/relationship_context_integration_test.go');
  exclusionFiles.push('internal/lakerecords/query_capture_load.go','internal/lakerecords/query_capture_load_test.go','internal/lakerecords/query_snapshot.go','internal/lakerecords/query_protection.go');
  exclusionFiles.push('internal/backgroundwork/batch.go','internal/schemapg/background_batch.go','internal/schemapg/background_batch_integration_test.go','internal/lakerecords/relationship_enqueue.go','internal/lakerecords/relationship_enqueue_test.go');
  exclusionFiles.push('internal/lakerecords/relationship_metadata.go','internal/lakerecords/relationship_metadata_test.go','tests/lakecontract/relationship_metadata_test.go');
  for(const file of exclusionFiles) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
  for(const file of ['tests/lakecontract/questions_inferred_discovery_test.go','tests/lakecontract/testdata/questions-inferred-discovery-v1.json','tests/lakecontract/testdata/questions-inferred-opaque-v1.json','internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json','internal/collectionapi/question_inference_wire.go','internal/collectionapi/question_discovery_wire.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(volume) {
  for(const file of ['tests/lakecontract/questions_volume_test.go','tests/lakecontract/questions-volume-protocol-2026-10-16.json','tests/lakecontract/questions-volume-memory-protocol-2026-10-16.json','tests/lakecontract/projection_pruning_test.go','tests/lakecontract/publication_pruning_test.go','internal/lakerecords/query.go','internal/lakerecords/query_tree.go','internal/lakerecords/query_arrays.go','internal/lakerecords/query_coverage.go','internal/lakerecords/query_raw_values.go','internal/lakerecords/query_source_checks.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(coldVolume) {
  for(const file of ['tests/lakecontract/questions_cold_volume_test.go','tests/lakecontract/questions-cold-volume-protocol-2026-10-16.json','internal/lakerecords/admission.go','internal/lakerecords/retention.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(layoutLoad) {
  for(const file of ['tests/lakecontract/layout_load_test.go','tests/lakecontract/layout-load-protocol-2026-10-16.json','internal/lakemaintenance/layout.go','internal/lakemaintenance/layout_test.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(layoutCapacity) {
  for(const file of ['tests/lakecontract/layout_capacity_test.go','tests/lakecontract/layout_load_test.go','tests/lakecontract/layout-capacity-protocol-2026-10-16.json','internal/lakerecords/query_session.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(arrayMemory) {
  for(const file of ['tests/lakecontract/array-memory-protocol-2026-10-16.json','internal/lakerecords/query_narrow.go']) {
  const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
  process.stdout.write(line);log.write(line);
  }
}
if(topology) {
  for(const file of ['tests/lakecontract/questions_topology_test.go','tests/lakecontract/testdata/questions-topology-v2.json','tests/lakecontract/questions-topology-protocol-2026-10-16.json']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(denseContinuation) {
  const file='tests/lakecontract/questions_dense_topology_test.go';
  const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
  process.stdout.write(line);log.write(line);
}
if(retrievalLoad) {
  for(const file of ['tests/lakecontract/questions-preparation-protocol-2026-10-15.json','internal/collectionapi/question_preparation_stats.go','internal/collectionapi/question_discovery_wire.go','internal/collectionapi/question_schema_compact.go','internal/collectionapi/question_field_handles.go','internal/collectionapi/question_navigation_compatibility.go','internal/schemacatalog/catalog.go','internal/schemapg/index.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
  for(const file of ['tests/lakecontract/questions-retrieval-published-protocol-2026-10-15.json','internal/lakerecords/query_projection.go','internal/lakerecords/query_coverage.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
  for(const file of ['tests/lakecontract/questions-retrieval-navigation-protocol-2026-10-15.json','internal/collectionapi/question_discovery_matches.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
  for(const file of ['tests/lakecontract/questions_retrieval_load_test.go','tests/lakecontract/questions-retrieval-load-protocol-2026-10-15.json','tests/lakecontract/questions_followup_load_test.go','tests/lakecontract/questions_ingest_test.go','tests/lakecontract/questions_ingest_oracle_test.go','tests/lakecontract/questions_capacity_test.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(crossDomain) {
  if(followupLoad) {
    for(const file of ['tests/lakecontract/questions_followup_load_test.go','tests/lakecontract/questions-followup-load-protocol-2026-10-15.json','tests/lakecontract/questions_ingest_oracle_test.go']) {
      const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
      process.stdout.write(line);log.write(line);
    }
  }
  for(const file of ['tests/lakecontract/questions_crossdomain_followup_test.go','tests/lakecontract/questions-crossdomain-followup-protocol-2026-10-15.json','internal/collectionapi/question_group_followup.go','internal/schemapg/history.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(fieldRanges) {
  for(const file of ['tests/lakecontract/schema-range-live-protocol-2026-10-14.json','tests/lakecontract/schema-range-publication-protocol-2026-10-14.json','internal/schemacatalog/ranges.go','internal/schemapg/ranges.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(profile==='snapshot-wide') {
  for(const file of ['internal/collectionapi/question_followup.go','internal/collectionapi/question_followup_fields.go','tests/lakecontract/questions-snapshot-wide-live-correction-2026-10-14.json']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
  for(const file of ['tests/lakecontract/questions_snapshot_wide_test.go','tests/lakecontract/questions-snapshot-wide-protocol-2026-10-14.json','tests/lakecontract/questions-snapshot-wide-correction-2026-10-14.json','tests/lakecontract/schema_history_test.go','internal/schemacatalog/history.go','internal/schemapg/history.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(snapshotProfile) {
  for(const file of ['tests/lakecontract/questions_snapshot_test.go','tests/lakecontract/questions-snapshot-protocol-2026-10-14.json','internal/collectionapi/snapshots.go','internal/lakerecords/query_snapshots.go','internal/lakerecords/record_cursor.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(['breadth','sustained'].includes(profile)) {
  for(const file of ['tests/lakecontract/testdata/questions-breadth-v1.json','tests/lakecontract/questions_breadth_test.go','tests/lakecontract/questions_holdout_test.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(profile==='sustained') {
  for(const file of ['tests/lakecontract/questions_sustained_test.go','tests/lakecontract/questions-sustained-protocol-2026-10-13.json','internal/lakerecords/meaning_tree.go','internal/lakerecords/meaning.go','internal/collectionapi/question_compatibility.go','internal/collectionapi/question_cache.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(profile==='concurrent') {
  const file='tests/lakecontract/questions_concurrent_test.go';
  const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
  process.stdout.write(line);log.write(line);
}
if(followupProfile) {
  for(const file of ['tests/lakecontract/questions_followup_test.go','tests/lakecontract/questions-followup-protocol-2026-10-14.json','tests/lakecontract/questions-followup-correction-protocol-2026-10-14.json','tests/lakecontract/questions-followup-isolation-protocol-2026-10-14.json','internal/collectionapi/question_followup.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(profile==='larger-graphs') {
  for(const file of ['tests/lakecontract/larger_graphs_test.go','tests/lakecontract/larger-graphs-protocol-2026-10-14.json','tests/lakecontract/larger-graphs-latency-protocol-2026-10-14.json','internal/collectionapi/question_discovery_wire.go','internal/collectionapi/question_discovery_query.go','internal/queryspec/plan.go','internal/lakerecords/query_tree.go','internal/lakerecords/record_cursor.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(profile==='question-policy') {
  for(const file of ['tests/lakecontract/questions_policy_test.go','internal/collectionapi/question_policy.go','internal/queryspec/plan.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(profile==='discovery-ingest') {
  for(const file of ['tests/lakecontract/questions_ingest_test.go','tests/lakecontract/questions_ingest_oracle_test.go','tests/lakecontract/questions-ingest-protocol-2026-10-13.json']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(['discovery-capacity','discovery-ingest'].includes(profile)) {
  for(const file of ['tests/lakecontract/questions_capacity_test.go','tests/lakecontract/questions-capacity-protocol-2026-10-13.json','internal/lakerecords/schema.go','internal/lakerecords/collection_api.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(['discovery-sustained','discovery-capacity','discovery-ingest'].includes(profile)) {
  for(const file of ['internal/collectionapi/question_discovery_descriptions.go','internal/lakerecords/meaning.go','internal/schemacatalog/meaning.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
  for(const file of ['tests/lakecontract/questions_discovery_sustained_test.go','tests/lakecontract/schema_acceptance_test.go','tests/lakecontract/questions_sustained_test.go','tests/lakecontract/questions-discovery-sustained-protocol-2026-10-13.json','internal/collectionapi/question_readiness.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
if(['wide-writes','discovery-writes','discovery-notes','discovery-sustained','discovery-capacity','discovery-ingest'].includes(profile)) {
	const prefetch='internal/collectionapi/question_discovery_fields.go';
	const fingerprint=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,prefetch))).digest('hex')} ${prefetch}\n`;
	process.stdout.write(fingerprint);log.write(fingerprint);
  for(const file of ['tests/lakecontract/questions_fields_test.go','internal/collectionapi/question_discovery_compatibility.go','internal/collectionapi/question_navigation_compatibility.go','internal/collectionapi/question_compatibility.go','internal/collectionapi/question_cache.go']) {
    const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
    process.stdout.write(line);log.write(line);
  }
}
for(const file of ['tests/lakecontract/questions_growth_test.go','internal/collectionapi/questions.go','internal/collectionapi/question_schema.go','internal/collectionapi/question_discovery.go','internal/collectionapi/question_discovery_schema.go','internal/collectionapi/question_discovery_query.go','internal/collectionapi/question_discovery_inspection.go','internal/collectionapi/question_fields.go','internal/collectionapi/question_description_navigation.go','internal/schemacatalog/collections.go','internal/schemapg/collections.go','internal/schemapg/meaning.go','internal/schemacatalog/service.go','internal/schemacatalog/work.go','internal/lakerecords/schema_work.go','internal/lakerecords/recovery.go','internal/lakerecords/maintenance.go','internal/lakerecords/retention.go']) {
  const line=`sha256 ${crypto.createHash('sha256').update(fs.readFileSync(path.join(root,file))).digest('hex')} ${file}\n`;
  process.stdout.write(line);log.write(line);
}
const args=['--context','colima-json-qualification','exec','-w','/src/tests/lakecontract','-e','LAKE_INTEGRATION=1','-e','LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions','-e','GOMAXPROCS=2'];
if(layoutCapacity) args[args.indexOf('GOMAXPROCS=2')]='GOMAXPROCS=4';
if(inferredManyNamespace) args[args.indexOf('GOMAXPROCS=2')]=`GOMAXPROCS=${Number(capacityCPU)*2}`;
if(profile==='discovery-capacity') args.push('-e','LAKE_CAPACITY_CPUS');
if(volume) args.push('-e','LAKE_VOLUME_CPUS');
if(coldVolume) args.push('-e','LAKE_COLD_VOLUME');
if(layoutLoad) {
  args.push('-e','LAKE_LAYOUT_LOAD','-e','LAKE_LAYOUT_TEST_BINARY');
  if(env.LAKE_LAYOUT_LOAD_RESUME) args.push('-e','LAKE_LAYOUT_LOAD_RESUME');
}
if(layoutCapacity) args.push('-e','LAKE_LAYOUT_CAPACITY_WAREHOUSE');
if(arrayMemory) for(const key of ['LAKE_VOLUME_DIAGNOSTIC','LAKE_VOLUME_DIAGNOSTIC_ROWS','LAKE_VOLUME_DIAGNOSTIC_ARRAY']) args.push('-e',key);
if(profile==='discovery-ingest') args.push('-e','LAKE_INGEST_RATE');
if(inferredManyNamespace) args.push('-e','LAKE_RELATIONSHIP_NAMESPACE_COUNT');
if(mode==='live') {
  args.push('-e','LAKE_LIVE_MODEL=1');
  for(const key of keys)if(env[key]!==undefined)args.push('-e',key);
}
const test=profile==='discovery-writes'?`TestLakeQuestionDiscoveryWrites${mode==='live'?'Live':''}`:profile==='wide-writes'?`TestLakeQuestionWideWrites${mode==='live'?'Live':''}`:profile==='sustained'?`TestLakeQuestionSustained${mode==='live'?'Live':''}`:profile==='concurrent'?`TestLakeQuestionConcurrent${mode==='live'?'Live':''}`:profile==='breadth'?`TestLakeQuestionBreadth${mode==='live'?'Live':'Compiler'}`:profile==='thousand'?'TestLakeQuestionCatalogThousandLive':profile==='meaning'?'TestLakeQuestionCatalogMeaning':`TestLakeQuestionCatalogGrowth${mode==='live'?'Live':''}`;
const testPattern=fieldRanges?`^TestLakeFieldRangeIngestion${mode==='live'?'Live':''}$`:snapshotProfile?`^TestLakeQuestionSnapshot${profile==='snapshot-wide'?'Wide':''}${mode==='live'?'Live':''}$`:followupProfile?`^TestLakeQuestionFollowUp${profile==='followup-context'?'FromQuery':''}${mode==='live'?'Live':''}$`:profile==='larger-graphs'?`^TestLakeLargerGraphs${mode==='live'?'Live':''}$`:profile==='question-policy'?`^TestLakeQuestionPolicy${mode==='live'?'Live':''}$`:profile==='discovery-ingest'?`^TestLakeQuestionIngest${mode==='live'?'Live':''}$`:profile==='discovery-capacity'?`^TestLakeQuestionCapacity${mode==='live'?'Live':''}$`:profile==='discovery-sustained'?`^TestLakeQuestionDiscoverySustained${mode==='live'?'Live':''}$`:profile==='discovery-notes'?`^TestLakeQuestionPagedDescriptions${mode==='live'?'Live':''}$/^discovered-array$`:`^${test}$`;
args.push('lake-maintenance-handoff',fieldRanges?'/tmp/range-test':snapshotProfile?'/tmp/snapshot-test':followupProfile?'/tmp/followup-test':profile==='larger-graphs'?'/tmp/larger-graphs-test':'/tmp/lake-questions-test','-test.run',testPattern,'-test.count=1','-test.v',snapshotProfile||followupProfile||profile==='larger-graphs'?'-test.timeout=240s':['thousand','breadth'].includes(profile)?'-test.timeout=2400s':'-test.timeout=1200s');
if(crossDomain) {
  args[args.indexOf('-test.run')+1]=`^${followupLoad?'TestLakeFollowUpLoad':'TestLakeCrossDomainFollowUp'}${mode==='live'?'Live':''}$`;
  args[args.length-1]='-test.timeout=600s'; // Whole suite, not a per-question deadline.
}
if(retrievalLoad) {
  args[args.indexOf('-test.run')+1]=`^TestLakeRetrievalLoad${mode==='live'?'Live':''}$`;
  if(requestedProfile==='retrieval-notes') args[args.indexOf('-test.run')+1]+='/^retrieval-load-described$';
  if(requestedProfile==='retrieval-diagnostic') args[args.indexOf('-test.run')+1]='^TestLakeRetrievalPreparation$';
  args[args.length-1]='-test.timeout=900s'; // Includes two 100-collection fixture builds.
}
if(topology) {
  args[args.indexOf('-test.run')+1]=`^TestLakeQuestionTopology${mode==='live'?'Live':''}$`;
  args[args.length-1]='-test.timeout=600s';
}
if(denseContinuation) {
  args[args.indexOf('/tmp/lake-questions-test')]='/tmp/lake-inferred-discovery-test';
  args[args.indexOf('-test.run')+1]=`^TestLakeQuestionDenseTwoHopBucketBacked${mode==='live'?'Live':''}$`;
  args[args.length-1]='-test.timeout=240s';
}
if(inferredDiscovery) {
  args[args.indexOf('/tmp/lake-questions-test')]='/tmp/lake-inferred-discovery-test';
  args[args.indexOf('-test.run')+1]=`^TestLakeInferredDiscovery${requestedProfile==='inferred-opaque'?'Opaque':requestedProfile==='inferred-discovery-growth'?'Growth':''}${mode==='live'?'Live':'Compiler'}$`;
  if(inferredPreparation) args[args.indexOf('-test.run')+1]=requestedProfile==='inferred-exclusion-preparation'?'^TestLakeInferredExclusionPreparation$':'^TestLakeInferredOpaquePreparation$';
  if(requestedProfile==='inferred-requirement-preparation') args[args.indexOf('-test.run')+1]='^TestLakeInferredDiscoveryMixedRequirementPreparation$';
  if(requestedProfile==='inferred-drafts') args[args.indexOf('-test.run')+1]='^TestLakeInferredDiscoveryMixedDrafts$';
  if(requestedProfile==='inferred-exclusion') args[args.indexOf('-test.run')+1]=`^TestLakeInferredDiscoveryExclusion${mode==='live'?'Live':'Compiler'}$`;
  if(requestedProfile==='inferred-manufacturing') args[args.indexOf('-test.run')+1]=`^TestLakeInferredDiscoveryManufacturing${mode==='live'?'Live':'Compiler'}$`;
  if(requestedProfile==='inferred-mixed') args[args.indexOf('-test.run')+1]=`^TestLakeInferredDiscoveryMixed${mode==='live'?'Live':'Compiler'}$`;
  if(requestedProfile==='inferred-mixed-scoped') args[args.indexOf('-test.run')+1]='^TestLakeInferredDiscoveryMixedScopedDiagnostic$';
  if(requestedProfile==='inferred-scope-probe') {
    args[args.indexOf('/tmp/lake-inferred-discovery-test')]='/tmp/requirement-scope-probe';
    args[args.indexOf('-test.run')+1]='^TestRequirementScopeLiveProbe$';
  }
  if(requestedProfile==='inferred-manufacturing-growth') {
    args[args.indexOf('-test.run')+1]='^TestLakeInferredDiscoveryManufacturingGrowthLive$';
  }
  if(inferredManyNamespace) {
    args[args.indexOf('-test.run')+1]='^TestLakeInferredDiscoveryManyNamespaceDrafts$';
    args[args.length-1]='-test.timeout=900s';
  }
  args[args.length-1]='-test.timeout=360s';
  if(requestedProfile==='inferred-ambiguity') {
    args[args.indexOf('-test.run')+1]='^TestLakeInferredDiscoveryExclusionLive$/^indistinguishable-assays-clarify$';
    args.push('-test.count=3');
  }
}
if(volume) {
	args[args.indexOf('-test.run')+1]=`^TestLakeQuestionVolume${mode==='live'?'Live':''}$`;
	args[args.length-1]='-test.timeout=900s';
}
if(coldVolume) {
  args[args.indexOf('/tmp/lake-questions-test')]='/tmp/lake-cold-volume-test';
  args[args.indexOf('-test.run')+1]='^TestLakeColdVolume$';
}
if(arrayMemory) {
  args[args.indexOf('/tmp/lake-questions-test')]='/tmp/lake-array-memory-test';
  args[args.indexOf('-test.run')+1]='^TestLakeVolumeDiagnostic$';
  args[args.length-1]='-test.timeout=180s';
}
if(layoutLoad) {
  args[args.indexOf('/tmp/lake-questions-test')]='/tmp/lake-layout-load-test';
  args[args.indexOf('-test.run')+1]='^TestLakeLayoutLoad$';
}
if(layoutCapacity) {
  args[args.indexOf('/tmp/lake-questions-test')]='/tmp/lake-layout-load-test';
  args[args.indexOf('-test.run')+1]='^TestLakeLayoutCapacity$';
  args[args.length-1]='-test.timeout=240s';
}
const child=spawn('docker',args,{env,stdio:['ignore','pipe','pipe']});
for(const stream of [child.stdout,child.stderr])stream.on('data',data=>{process.stdout.write(data);log.write(data)});
child.on('error',()=>{log.end('runner could not start\n');process.exitCode=1});
child.on('close',code=>{log.end();process.exitCode=code??1});
