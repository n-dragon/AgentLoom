import test from 'node:test';
import assert from 'node:assert/strict';
import { checkedWorkspace, save, remove, emptyWorkspace, pythonExport, skillDocument, applyProposal, proposedChanges, fields } from './workspace.mjs';

const provider = { id: 'openrouter', engine: 'opencode', prefix: 'openrouter', secrets: ['OPENROUTER_API_KEY'] };
const model = { id: 'review-model', provider: 'openrouter', name: 'anthropic/claude' };
const skill = { id: 'review', description: 'Review code', instructions: 'Inspect the diff.', source: 'skills/review' };
const mcp = { id: 'github', command: 'github-mcp-server', args: ['stdio'], secrets: ['GITHUB_TOKEN'] };
const agent = { id: 'reviewer', engine: 'claude', input_model: 'models:Input', output_model: 'models:Output', timeout_ms: 60000, max_attempts: 2, model: 'review-model', prompt: 'Review "this"\ncarefully', environment: 'python', skills: ['review'], mcp_servers: ['github'], allowed_secrets: ['GITHUB_TOKEN', 'OPENROUTER_API_KEY'] };
const workflow = { id: 'review-flow', version: '1', input_model: 'models:Input', output_model: 'models:Output', handler: 'flows:review', timeout_ms: 120000, max_tokens: null, max_cost_usd: 1.5 };
const trigger = { id: 'daily', source: 'schedule', configuration: '0 9 * * *', workflow: 'review-flow' };

test('create every kind, edit, round-trip and export actual contracts', () => {
    let workspace = emptyWorkspace();
    for (const [kind, definition] of Object.entries({provider, model, skill, mcp, agent, workflow, trigger})) {
        workspace = save(workspace, kind, definition);
    }
    workspace = JSON.parse(JSON.stringify(workspace));
    assert.deepEqual(workspace.agent, [agent]);
    workspace = save(workspace, 'agent', {...agent, prompt: 'Updated'}, agent.id);
    assert.equal(workspace.agent[0].prompt, 'Updated');
    const code = pythonExport(workspace);
    for (const expected of ['AgentDefinition(', 'WorkflowDefinition(', 'HostCatalog(', 'ResolvedMcpServer(', 'SkillRef(id="review")', 'SecretRef(id="GITHUB_TOKEN")', 'from flows import review as ']) assert.ok(code.includes(expected), expected);
    assert.ok(!code.includes('daily'));
    assert.equal(skillDocument(skill), '---\nname: review\ndescription: "Review code"\n---\n\nInspect the diff.\n');
});

test('reject invalid inputs, duplicates, unknown refs, and dependent deletion without mutation', () => {
    const initial = save(emptyWorkspace(), 'skill', skill);
    assert.throws(() => save(initial, 'skill', skill), /already exists/);
    assert.throws(() => save(initial, 'agent', agent), /MCP/);
    assert.throws(() => save(initial, 'skill', {...skill, id: '../review'}), /ID/);
    assert.throws(() => save(initial, 'workflow', {...workflow, handler: 'flows:review();'}), /module:symbol/);
    const withMcp = save(initial, 'mcp', mcp);
    assert.throws(() => save(withMcp, 'agent', {...agent, allowed_secrets: []}), /GITHUB_TOKEN/);
    assert.throws(() => save(withMcp, 'agent', {...agent, environment: 'bad env'}), /Environment ID/);
    assert.throws(() => save(withMcp, 'agent', {...agent, environment: 'x'.repeat(129)}), /Environment ID/);
    assert.throws(() => save(withMcp, 'agent', {...agent, model: ''}), /Model ID/);
    assert.throws(() => save(withMcp, 'agent', {...agent, max_attempts: 0}), /Max attempts/);
    assert.throws(() => save(initial, 'workflow', {...workflow, max_tokens: 0}), /Token budget/);
    assert.throws(() => save(initial, 'workflow', {...workflow, max_cost_usd: 0}), /Cost budget/);
    const ready = save(withMcp, 'agent', agent);
    assert.throws(() => remove(ready, 'skill', 'review'), /referenced/);
    assert.equal(ready.skill.length, 1);
    assert.equal(initial.mcp.length, 0);
    assert.throws(() => save(ready, 'trigger', trigger), /workflow/);
});

test('models belong to a provider; agents must allow its secrets; older workspaces still load', () => {
    assert.throws(() => save(emptyWorkspace(), 'model', model), /model provider/);
    const providers = save(emptyWorkspace(), 'provider', provider);
    for (const [change, message] of [[{prefix:''}, /prefix/], [{engine:'claude-code'}, /prefix/], [{engine:'openai'}, /engine type/], [{secrets:['sk-secret']}, /Secret IDs/]]) {
        assert.throws(() => save(emptyWorkspace(), 'provider', {...provider, ...change}), message);
    }
    assert.throws(() => save(providers, 'model', {...model, name:'--help'}), /Model name/);
    let workspace = save(providers, 'model', model);
    assert.throws(() => remove(workspace, 'provider', 'openrouter'), /referenced/);
    const plain = {...agent, skills:[], mcp_servers:[], allowed_secrets:[]};
    assert.throws(() => save(workspace, 'agent', plain), /OPENROUTER_API_KEY/);
    assert.equal(save(workspace, 'agent', {...plain, model:'configured-by-host'}).agent.length, 1);
    workspace = save(workspace, 'agent', {...plain, allowed_secrets:['OPENROUTER_API_KEY']});
    assert.throws(() => remove(workspace, 'model', 'review-model'), /referenced/);
    const {model: _model, provider: _provider, ...older} = emptyWorkspace();
    assert.deepEqual(checkedWorkspace(older), emptyWorkspace());
    assert.throws(() => checkedWorkspace({...older, other:[]}), /Invalid workspace/);
    const {agent: _agent, ...broken} = emptyWorkspace();
    assert.throws(() => checkedWorkspace(broken), /Invalid workspace|Missing/);
});

test('exported Python is importable with real AgentEngine definitions and trusted fixtures', async () => {
    const { mkdtemp, writeFile, rm } = await import('node:fs/promises');
    const { tmpdir } = await import('node:os');
    const { join } = await import('node:path');
    const { spawnSync } = await import('node:child_process');
    const directory = await mkdtemp(join(tmpdir(), 'agentengine-ui-'));
    try {
        let workspace = emptyWorkspace();
        for (const [kind, definition] of Object.entries({provider, model, skill, mcp, agent, workflow, trigger})) workspace = save(workspace, kind, definition);
        await writeFile(join(directory, 'configuration.py'), pythonExport(workspace));
        await writeFile(join(directory, 'models.py'), 'from agentengine import StrictModel\nclass Input(StrictModel):\n    text: str\nclass Output(StrictModel):\n    result: str\n');
        await writeFile(join(directory, 'flows.py'), 'async def review(ctx):\n    raise AssertionError("not executed")\n');
        const result = spawnSync('python', ['-c', [
            'import configuration as c',
            'assert c.agents["reviewer"].prompt == ' + JSON.stringify(agent.prompt),
            'assert c.agents["reviewer"].quota.max_attempts == 2',
            'assert c.workflows["review-flow"].quota.max_cost_usd == 1.5 and c.workflows["review-flow"].quota.max_tokens is None',
            'assert c.agents["reviewer"].skills[0].id == "review"',
            'assert c.workflows["review-flow"].handler.__name__ == "review"',
            'assert c.catalog.skills["review"] == "skills/review"',
            'assert c.catalog.mcp_servers["github"].secrets == ("GITHUB_TOKEN",)',
            'assert c.provider_secrets == {"openrouter": ("OPENROUTER_API_KEY",)}',
            'assert not hasattr(c, "triggers")',
            // The real engine accepts the exported model and passes its full name to the worker.
            'import json',
            'from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig, EngineContext',
            'engine = CLIEngine(EngineConfig(id="e", provider="opencode", expected_version="1", secret_env=c.provider_secrets["openrouter"]))',
            'command = engine.command(EngineContext(run_id="r", attempt_id="a", input_payload={}, output_json_schema={}, model=c.models[c.agents["reviewer"].model], options={}))',
            'assert json.loads(command[3])["model"] == "openrouter/anthropic/claude"',
        ].join('\n')], {cwd:directory, encoding:'utf-8'});
        assert.equal(result.status, 0, result.stderr);
    } finally { await rm(directory, {recursive:true,force:true}); }
});

const proposal = (save = {}, deleted = []) => ({save: {...emptyWorkspace(), ...save}, delete: deleted, files: []});
test('a proposal is applied as a whole, in any order, or not at all', () => {
    const everything = proposal({agent: [agent], workflow: [workflow], model: [model], provider: [provider], mcp: [mcp], skill: [skill], trigger: [trigger]});
    const empty = emptyWorkspace();
    const workspace = applyProposal(empty, everything);
    assert.deepEqual(workspace, everything.save);
    assert.deepEqual(empty, emptyWorkspace());
    assert.deepEqual(proposedChanges(workspace, everything), []); // nothing left to do
    assert.throws(() => applyProposal(empty, proposal({agent: [agent]})), /Unknown skill: review/);
    assert.throws(() => applyProposal(workspace, proposal({}, [{kind: 'skill', id: 'review'}])), /Unknown skill/);
    assert.throws(() => applyProposal(workspace, proposal({}, [{kind: 'model', id: 'review-model'}])), /still used by agent reviewer/);
    assert.throws(() => applyProposal(workspace, proposal({}, [{kind: 'agent', id: 'absent'}])), /Nothing to delete/);
    assert.throws(() => applyProposal(workspace, proposal({agent: [{...agent, max_attempts: 0}]})), /Max attempts/);
    const next = applyProposal(workspace, proposal({agent: [{...agent, model: 'host-model', prompt: 'Short'}]}, [{kind: 'model', id: 'review-model'}]));
    assert.deepEqual([next.model, next.agent[0].prompt], [[], 'Short']);
});
test('proposed changes name each field with its value before and after', () => {
    const workspace = applyProposal(emptyWorkspace(), proposal({provider: [provider], model: [model]}));
    assert.deepEqual(proposedChanges(workspace, proposal({model: [{...model, name: 'other'}], skill: [skill]}, [{kind: 'provider', id: 'openrouter'}])), [
        {kind: 'provider', id: 'openrouter', action: 'delete', fields: []},
        {kind: 'model', id: 'review-model', action: 'update', fields: [{name: 'name', before: 'anthropic/claude', after: 'other'}]},
        {kind: 'skill', id: 'review', action: 'create', fields: ['description', 'instructions', 'source'].map(name => ({name, before: undefined, after: skill[name]}))},
    ]);
});
test('the assistant contract has exactly the fields of the workspace', async () => {
    const { spawnSync } = await import('node:child_process');
    const result = spawnSync('python', ['-c', [
        'import json',
        'from ui.assistant.contracts import Definitions',
        'print(json.dumps({kind: list(field.annotation.__args__[0].model_fields) for kind, field in Definitions.model_fields.items()}))',
    ].join('\n')], {cwd: new URL('..', import.meta.url), encoding: 'utf-8'});
    assert.equal(result.status, 0, result.stderr);
    const sorted = source => Object.fromEntries(Object.entries(source).map(([kind, names]) => [kind, [...names].sort()]));
    assert.deepEqual(sorted(JSON.parse(result.stdout)), sorted(fields));
});
test('a pasted secret value is recognised, a secret name is not', async () => {
    const { holdsSecret } = await import('./assistant-view.mjs');
    for (const text of ['use sk-ant-' + 'a1'.repeat(12), 'ghp_' + 'x'.repeat(36), '-----BEGIN RSA PRIVATE KEY-----']) assert.ok(holdsSecret(text), text);
    for (const text of ['Allow GITHUB_TOKEN and OPENROUTER_API_KEY', 'a task-force agent', 'sk-short']) assert.ok(!holdsSecret(text), text);
});
