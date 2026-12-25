import test from 'node:test';
import assert from 'node:assert/strict';
import {spawnSync} from 'node:child_process';
import {workflowRuns, hostRuns, matchesFilter, agentRuns, statusGroup, totalUsage, formatDuration, formatAge} from './runs.mjs';
import {searchConcepts} from './search.mjs';
import {openWorkspace} from './workspace-session.mjs';
import {hostAdapter} from './host-adapter.mjs';
import {emptyWorkspace} from './workspace.mjs';

const step = (key, kind, extra = {}) => ({key, kind, status:'completed', attempts:1, failed_attempts:0, agent_id:null,
    failure_reason:null, attempt_diagnostics:[], ...extra});
const sampleReport = {limit:20,status:null,runs:[{
    workflow_run_id:'run-1',workflow_id:'review-flow',submission_id:'ticket-1',status:'running',version:'1',
    created_at:'2026-12-21T10:00:00.000Z',deadline_at:'2026-12-21T11:00:00.000Z',ended_at:null,duration_ms:null,failure_reason:null,
    usage:{input_tokens:100,output_tokens:20,cost_usd:null},
    steps:[
        step('prepare','code'),
        step('review','agent',{agent_id:'reviewer',status:'failed',attempts:2,failed_attempts:1,failure_reason:'backend_failed',
            attempt_diagnostics:[{model_id:'model-1',model_fallback:false,technical_exit_code:1,failure_reason:'backend_failed'}],input:{secret:'hidden'}}),
        step('finish','workflow'),
    ],
}]};
test('workflow runs keep every step; agent runs group retries by logical step; payloads are excluded', () => {
    const runs = workflowRuns(sampleReport);
    assert.deepEqual(runs[0].steps.map(item => item.key), ['prepare','review','finish']);
    const [run,...others] = agentRuns(runs);
    assert.equal(others.length,0);
    assert.equal(run.identity,JSON.stringify(['run-1','review']));
    assert.equal(run.agent_id,'reviewer');
    assert.equal(run.attempts,2);
    assert.equal(run.failed_attempts,1);
    assert.equal(run.diagnostics[0].technical_exit_code,1);
    assert.ok(!JSON.stringify(runs).includes('hidden'));
});
test('invalid reports are refused; older reports without usage or attempt failure_reason are accepted', () => {
    assert.throws(() => workflowRuns({runs:[]}), /Invalid/);
    const broken = change => { const report = structuredClone(sampleReport); change(report.runs[0]); return () => workflowRuns(report); };
    assert.throws(broken(run => { run.steps[1].failed_attempts = 3; }), /Invalid/);
    assert.throws(broken(run => { run.steps[2].key = 'review'; }), /Invalid/);
    assert.throws(broken(run => { run.usage.cost_usd = -1; }), /Invalid/);
    assert.throws(broken(run => { delete run.created_at; }), /Invalid/);
    assert.equal(broken(run => { delete run.usage; })()[0].usage, null);
    const v6 = broken(run => { delete run.steps[1].attempt_diagnostics[0].failure_reason; })();
    assert.equal(v6[0].steps[1].diagnostics[0].failure_reason, null);
});
test('the report produced by the real Python ledger is accepted', () => {
    const result = spawnSync('python', ['-c', `
import json, tempfile
from pathlib import Path
from agentengine import build_workflow_runs_report
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
path = Path(tempfile.mkdtemp()) / "ledger.sqlite"
with WorkflowLedger(path) as ledger:
    ledger.record_submission("review-flow", {"text": "hidden"}, submission_id="ticket-1")
    run_id = ledger.resolve(ledger.due()[0], AdmittableWorkflow("review-flow", 90_000)).workflow_run_id
    with ledger._transaction():
        ledger._db.execute("INSERT INTO wf_imperative_steps (run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,status) "
                           "VALUES(?,'review',0,'agent','reviewer','hash',0,1,'running')", (run_id,))
        ledger._db.execute("INSERT INTO wf_imperative_attempts (id,run_id,step_key,n,status,started_at) "
                           "VALUES('a',?,'review',1,'running','2026-12-21T10:00:00.000Z')", (run_id,))
print(json.dumps(build_workflow_runs_report(path).as_json_data()))
`], {encoding:'utf-8'});
    assert.equal(result.status, 0, result.stderr);
    const [run] = workflowRuns(JSON.parse(result.stdout));
    assert.equal(run.workflow_id, 'review-flow');
    assert.equal(agentRuns([run])[0].agent_id, 'reviewer');
});
test('usage totals separate unreported from zero; statuses are grouped by what the operator must do', () => {
    const usage = (input_tokens, output_tokens, cost_usd) => ({usage:{input_tokens, output_tokens, cost_usd}});
    assert.deepEqual(totalUsage([{usage:null}]), {tokens:null, cost_usd:null});
    assert.deepEqual(totalUsage([{usage:null}, usage(100, 20, null), usage(5, null, 0.5)]), {tokens:125, cost_usd:0.5});
    assert.deepEqual(totalUsage([usage(0, 0, 0)]), {tokens:0, cost_usd:0});
    assert.deepEqual(['running','timed_out','indeterminate','completed','constructor'].map(statusGroup), ['active','attention','attention','completed','other']);
});
test('durations and ages keep the two largest units', () => {
    assert.deepEqual([0, 59_000, 60_000, 988_000, 3_600_000, 90_061_000].map(formatDuration), ['< 1 s','59 s','1 min','16 min 28 s','1 h','1 d 1 h']);
    const now = Date.parse('2026-12-21T12:00:00Z');
    assert.equal(formatAge('2026-12-21T11:59:30Z', now), 'just now');
    assert.equal(formatAge('2026-12-21T09:30:00Z', now), '2 h ago');
    assert.equal(formatAge('not a date', now), 'not a date');
});
test('global search covers every configured concept and both kinds of runs, including secondary fields, with filtering', () => {
    const workspace = emptyWorkspace();
    for (const kind of Object.keys(workspace)) workspace[kind].push({id:kind+'-1', description:'Review task'});
    const runs = workflowRuns(sampleReport);
    const search = (query, kind) => searchConcepts(workspace,runs,agentRuns(runs),query,kind);
    assert.deepEqual(search('REVIEW').map(x=>x.kind),['agent','workflow','model','provider','mcp','skill','trigger','workflow-run','agent-run']);
    assert.equal(search('MODEL-1 BACKEND','agent-run').length,1);
    assert.equal(search('ticket-1','workflow-run').length,1);
    assert.equal(search('review','skill').length,1);
    assert.deepEqual(search('hidden'),[]);
    assert.deepEqual(search(' '),[]);
});
test('a failed host load rejects before any write', async () => {
    let writes = 0;
    await assert.rejects(openWorkspace({async loadWorkspace(){throw Error('down');},async saveWorkspace(){writes++;}}), /down/);
    assert.equal(writes, 0);
});
test('host owns persistence; failed saves do not change the displayed snapshot; default reload is empty', async () => {
    const definition = {id:'review',description:'Review',instructions:'Inspect',source:'skills/review'};
    let stored = emptyWorkspace();
    let fail = false;
    const adapter = {async loadWorkspace(){return stored;},async saveWorkspace(next){if(fail) throw Error('host rejected');stored=next;}};
    const session = await openWorkspace(adapter);
    await session.save(previous=>({...previous,skill:[definition]}));
    assert.deepEqual((await openWorkspace(adapter)).snapshot.skill,[definition]);
    fail = true;
    await assert.rejects(session.save(previous=>({...previous,skill:[]})), /host rejected/);
    assert.deepEqual(session.snapshot.skill,[definition]);
    assert.deepEqual(stored.skill,[definition]);
    const ephemeral = await openWorkspace(hostAdapter);
    await ephemeral.save(previous=>({...previous,skill:[definition]}));
    assert.deepEqual(ephemeral.snapshot.skill,[definition]);
    assert.deepEqual((await openWorkspace(hostAdapter)).snapshot.skill,[]);
});
test('an unreadable instance is named as missing and never hides the others', () => {
    const [run] = sampleReport.runs;
    const other = {...run, workflow_run_id:'run-2', instance:'b', created_at:'2026-12-21T12:00:00.000Z'};
    const broken = {...run, workflow_run_id:'run-3', instance:'c', steps:null};
    const {runs, missing} = hostRuns({...sampleReport, runs:[{...run, instance:'a'}, broken, other], errors:{d:'timed out'}});
    assert.deepEqual(runs.map(item => [item.instance, item.workflow_run_id]), [['b','run-2'],['a','run-1']]);
    assert.deepEqual(missing, ['d (timed out)','c (unreadable report)']);
    assert.equal(agentRuns(runs)[0].instance, 'b');
    assert.equal(hostRuns(sampleReport).runs[0].instance, null);
    assert.deepEqual(hostRuns({limit:500,status:null,runs:[],errors:{a:'down'}}), {runs:[], missing:['a (down)']});
    assert.throws(() => hostRuns({...sampleReport, runs:[{...run, steps:null}]}), /Invalid/);
    assert.throws(() => hostRuns(null), /Invalid/);
});
test('step filters find a completed run with a failed step', () => {
    const [run] = workflowRuns({...sampleReport, runs:[{...sampleReport.runs[0], status:'completed'}]});
    assert.ok(matchesFilter(run,'failed-step') && matchesFilter(run,'agent-step') && matchesFilter(run,'completed') && matchesFilter(run,'all'));
    assert.ok(!matchesFilter(run,'attention') && !matchesFilter({...run, steps:[]},'agent-step'));
});
