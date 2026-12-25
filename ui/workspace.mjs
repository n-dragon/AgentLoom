// Configuration drafts owned by the client, not by AgentEngineInstance.
export const kinds = ['agent', 'workflow', 'model', 'provider', 'mcp', 'skill', 'trigger'];
export const emptyWorkspace = () => Object.fromEntries(kinds.map(kind => [kind, []]));
// Values of ModelDefinition.provider: the kind of engine that reaches the model.
export const engineTypes = ['claude-code', 'codex', 'cursor', 'opencode', 'acp'];
const slug = /^[a-z0-9](?:[a-z0-9_-]{0,62}[a-z0-9])?$/;
const skillName = /^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$/;
const secretName = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;
const symbolName = /^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*:[A-Za-z_][A-Za-z0-9_]*$/;
const keywords = new Set('False None True and as assert async await break class continue def del elif else except finally for from global if import in is lambda nonlocal not or pass raise return try while with yield'.split(' '));
const require = (condition, message) => { if (!condition) throw new Error(message); };
const text = (value, label, optional = false) => require(typeof value === 'string' && !value.includes('\0') && (optional || value.trim()), label + ' is required.');
const symbol = (value, label) => require(typeof value === 'string' && symbolName.test(value) && !value.split(/[.:]/).some(part => keywords.has(part)), label + ' must be a Python module:symbol reference.');
const positive = (value, label) => require(Number.isSafeInteger(value) && value > 0, label + ' must be a positive integer.');
function names(values, pattern, label) {
    require(Array.isArray(values) && values.every(value => typeof value === 'string' && pattern.test(value)), label + ' contains an invalid name.');
    require(new Set(values).size === values.length, label + ' must be unique.');
}
function refs(values, kind, workspace, label) {
    names(values, kind === 'skill' ? skillName : slug, label);
    for (const id of values) require(workspace[kind].some(item => item.id === id), 'Unknown ' + label + ': ' + id);
}

export const fields = {
    agent: ['id','engine','input_model','output_model','timeout_ms','max_attempts','model','prompt','environment','skills','mcp_servers','allowed_secrets'],
    workflow: ['id','version','input_model','output_model','handler','timeout_ms','max_tokens','max_cost_usd'],
    model: ['id','provider','name'],
    provider: ['id','engine','prefix','secrets'],
    mcp: ['id','command','args','secrets'],
    skill: ['id','description','instructions','source'],
    trigger: ['id','source','configuration','workflow'],
};
function validate(kind, item, workspace) {
    require(item && typeof item === 'object' && !Array.isArray(item), 'Invalid definition.');
    require(Object.keys(item).length === fields[kind].length && fields[kind].every(key => Object.hasOwn(item, key)), 'Unexpected or missing definition fields.');
    require(typeof item.id === 'string' && (kind === 'skill' ? skillName : slug).test(item.id), 'ID must use lowercase letters, digits and hyphens (underscores except for skills), up to 64 characters.');
    if (kind === 'agent' || kind === 'workflow') {
        symbol(item.input_model, 'Input model');
        symbol(item.output_model, 'Output model');
        positive(item.timeout_ms, 'Timeout (ms)');
    }
    switch (kind) {
        case 'agent':
            positive(item.max_attempts, 'Max attempts');
            text(item.engine, 'Engine ID');
            text(item.model, 'Model ID');
            text(item.prompt, 'Prompt', true);
            text(item.environment, 'Environment ID', true);
            require(!item.environment || (item.environment.length <= 128 && /^[A-Za-z0-9][A-Za-z0-9._/-]*$/.test(item.environment)), 'Environment ID must start with an alphanumeric character and contain at most 128 letters, digits, dots, underscores, slashes or hyphens.');
            refs(item.skills, 'skill', workspace, 'skill');
            refs(item.mcp_servers, 'mcp', workspace, 'MCP server');
            names(item.allowed_secrets, secretName, 'Allowed secret IDs');
            for (const secret of workspace.provider.find(provider => provider.id === workspace.model.find(model => model.id === item.model)?.provider)?.secrets ?? []) {
                require(item.allowed_secrets.includes(secret), 'Model ' + item.model + ' requires allowed secret ' + secret + '.');
            }
            for (const id of item.mcp_servers) {
                for (const secret of workspace.mcp.find(server => server.id === id).secrets) {
                    require(item.allowed_secrets.includes(secret), 'MCP ' + id + ' requires allowed secret ' + secret + '.');
                }
            }
            break;
        case 'workflow':
            if (item.max_tokens !== null) positive(item.max_tokens, 'Token budget');
            require(item.max_cost_usd === null || (Number.isFinite(item.max_cost_usd) && item.max_cost_usd > 0), 'Cost budget must be a positive number.');
            text(item.version, 'Version');
            symbol(item.handler, 'Handler');
            break;
        case 'model':
            text(item.name, 'Model name');
            require(!/^-|\s/.test(item.name), 'Model name must not start with a hyphen or contain spaces.');
            require(workspace.provider.some(provider => provider.id === item.provider), 'Choose an existing model provider.');
            break;
        case 'provider':
            require(engineTypes.includes(item.engine), 'Choose an engine type.');
            require(typeof item.prefix === 'string' && /^(?:[A-Za-z0-9][A-Za-z0-9._-]*)?$/.test(item.prefix), 'Model prefix must be a single name such as openrouter.');
            require(item.engine !== 'opencode' || item.prefix, 'OpenCode names models provider/model: enter the model prefix.');
            require(!item.prefix || ['opencode','acp'].includes(item.engine), 'Only OpenCode and ACP engines use a model prefix.');
            names(item.secrets, secretName, 'Secret IDs');
            break;
        case 'mcp':
            text(item.command, 'Command');
            require(Array.isArray(item.args) && item.args.length <= 32 && item.args.every(arg => typeof arg === 'string' && !arg.includes('\0')), 'Arguments must be an array of at most 32 strings.');
            names(item.secrets, secretName, 'Secret IDs');
            break;
        case 'skill':
            text(item.description, 'Description');
            require(item.description.length <= 1024, 'Description must be at most 1024 characters.');
            text(item.instructions, 'Instructions');
            text(item.source, 'Host folder');
            break;
        case 'trigger':
            require(['schedule','webhook','polling','mcp-event','other'].includes(item.source), 'Choose a trigger source.');
            text(item.configuration, 'Source configuration');
            require(workspace.workflow.some(workflow => workflow.id === item.workflow), 'Choose an existing workflow.');
            break;
    }
}
export function checkedWorkspace(source) {
    require(source && typeof source === 'object' && !Array.isArray(source), 'Invalid workspace.');
    const workspace = {model: [], provider: [], ...source}; // both are absent from older exports
    require( Object.keys(workspace).length === kinds.length, 'Invalid workspace.');
    for (const kind of kinds) require(Array.isArray(workspace[kind]), 'Missing ' + kind + ' list.');
    for (const kind of kinds) {
        for (const item of workspace[kind]) validate(kind, item, workspace);
        const ids = workspace[kind].map(item => item.id);
        require(new Set(ids).size === ids.length, 'A ' + kind + ' with this ID already exists.');
    }
    return workspace;
}
export function save(workspace, kind, definition, editingId = null) {
    require(kinds.includes(kind), 'Unknown resource type.');
    const next = structuredClone(workspace);
    const index = next[kind].findIndex(item => item.id === (editingId ?? definition.id));
    if (editingId !== null) {
        require(index >= 0 && definition.id === editingId, 'Cannot change a saved ID.');
        next[kind][index] = structuredClone(definition);
    } else {
        require(index < 0, 'A ' + kind + ' with this ID already exists.');
        next[kind].push(structuredClone(definition));
    }
    return checkedWorkspace(next);
}
export function remove(workspace, kind, id) {
    require(kinds.includes(kind), 'Unknown resource type.');
    const used = kind === 'skill' ? workspace.agent.some(agent => agent.skills.includes(id))
        : kind === 'mcp' ? workspace.agent.some(agent => agent.mcp_servers.includes(id))
        : kind === 'model' ? workspace.agent.some(agent => agent.model === id)
        : kind === 'provider' ? workspace.model.some(model => model.provider === id)
        : kind === 'workflow' && workspace.trigger.some(trigger => trigger.workflow === id);
    require(!used, 'This definition is referenced by another resource. Remove that reference first.');
    const next = structuredClone(workspace);
    next[kind] = next[kind].filter(item => item.id !== id);
    return checkedWorkspace(next);
}

// A proposal of the assistant: `{save: {kind: [definition]}, delete: [{kind, id}], files}`, all or nothing.
export function applyProposal(workspace, proposal) {
    const next = structuredClone(workspace);
    for (const {kind, id} of proposal.delete) {
        require(kinds.includes(kind) && next[kind].some(item => item.id === id), 'Nothing to delete: ' + kind + ' ' + id + '.');
        next[kind] = next[kind].filter(item => item.id !== id);
    }
    for (const kind of kinds) {
        for (const definition of proposal.save[kind]) {
            const index = next[kind].findIndex(item => item.id === definition.id);
            next[kind].splice(index < 0 ? next[kind].length : index, 1, structuredClone(definition));
        }
    }
    // The other references are checked with the workspace; an agent may name a model of the host, so not this one.
    for (const {kind, id} of proposal.delete) {
        const user = kind === 'model' && !next.model.some(item => item.id === id) && next.agent.find(agent => agent.model === id);
        require(!user, 'Model ' + id + ' is still used by agent ' + user?.id + '.');
    }
    return checkedWorkspace(next);
}
// What a proposal changes: `[{kind, id, action, fields: [{name, before, after}]}]`, without what is already there.
export function proposedChanges(workspace, proposal) {
    const differs = (left, right) => JSON.stringify(left) !== JSON.stringify(right);
    const saved = kinds.flatMap(kind => proposal.save[kind].map(definition => {
        const existing = workspace[kind].find(item => item.id === definition.id);
        const changed = fields[kind].filter(name => name !== 'id' && (!existing || differs(existing[name], definition[name])));
        return {kind, id: definition.id, action: existing ? 'update' : 'create',
            fields: changed.map(name => ({name, before: existing?.[name], after: definition[name]}))};
    }));
    return [...proposal.delete.map(({kind, id}) => ({kind, id, action: 'delete', fields: []})), ...saved.filter(change => change.fields.length)];
}

// JSON's double quoted string escapes are also valid Python string escapes.
const quote = value => JSON.stringify(value);
const nullable = value => value ? quote(value) : 'None';
const tuple = parts => '(' + parts.map(part => part + ',').join(' ') + ')';
const referenceTuple = (name, values) => tuple(values.map(id => name + '(id=' + quote(id) + ')'));
// The name the engine receives, such as openrouter/anthropic/model.
export const engineModelName = (model, provider) => (provider.prefix ? provider.prefix + '/' : '') + model.name;
export function pythonExport(source) {
    const workspace = checkedWorkspace(source);
    const imports = new Map();
    const ref = reference => {
        if (!imports.has(reference)) imports.set(reference, '_ui_ref_' + imports.size);
        return imports.get(reference);
    };
    const agents = workspace.agent.map(agent =>
        '    ' + quote(agent.id) + ': AgentDefinition(\n' +
        '        id=' + quote(agent.id) + ', engine=' + quote(agent.engine) + ',\n' +
        '        input_model=' + ref(agent.input_model) + ', output_model=' + ref(agent.output_model) + ',\n' +
        '        quota=AgentQuota(timeout_ms=' + agent.timeout_ms + ', max_attempts=' + agent.max_attempts + '), model=' + nullable(agent.model) + ', prompt=' + quote(agent.prompt) + ',\n' +
        '        environment=' + (agent.environment ? 'EnvironmentRef(id=' + quote(agent.environment) + ')' : 'None') + ',\n' +
        '        skills=' + referenceTuple('SkillRef', agent.skills) + ',\n' +
        '        mcp_servers=' + referenceTuple('McpServerRef', agent.mcp_servers) + ',\n' +
        '        allowed_secrets=' + referenceTuple('SecretRef', agent.allowed_secrets) + ',\n    ),');
    const workflows = workspace.workflow.map(workflow =>
        '    ' + quote(workflow.id) + ': WorkflowDefinition(\n' +
        '        id=' + quote(workflow.id) + ', version=' + quote(workflow.version) + ',\n' +
        '        quota=WorkflowQuota(timeout_ms=' + workflow.timeout_ms + ', max_tokens=' + (workflow.max_tokens ?? 'None') + ', max_cost_usd=' + (workflow.max_cost_usd ?? 'None') + '),\n' +
        '        input_model=' + ref(workflow.input_model) + ', output_model=' + ref(workflow.output_model) + ',\n' +
        '        handler=' + ref(workflow.handler) + ',\n    ),');
    const models = workspace.model.map(model => {
        const provider = workspace.provider.find(item => item.id === model.provider);
        return '    ' + quote(model.id) + ': ModelDefinition(id=' + quote(model.id) + ', provider=' + quote(provider.engine) +
            ', options={"model": ' + quote(engineModelName(model, provider)) + '}),';
    });
    const providerSecrets = workspace.provider.map(provider => '    ' + quote(provider.id) + ': ' + tuple(provider.secrets.map(quote)) + ',');
    const skillEntries = workspace.skill.map(skill => '        ' + quote(skill.id) + ': ' + quote(skill.source) + ',');
    const servers = workspace.mcp.map(server => '        ' + quote(server.id) + ': ResolvedMcpServer(command=' + quote(server.command) + ', args=' + tuple(server.args.map(quote)) + ', secrets=' + tuple(server.secrets.map(quote)) + '),');
    const importLines = [...imports].map(([reference, alias]) => {
        const [module, name] = reference.split(':');
        return 'from ' + module + ' import ' + name + ' as ' + alias;
    });
    return [
        '# AgentEngine configuration fragment. Review before importing in a trusted host.',
        '# Configure the host engines, environments and secret resolver separately.',
        '# Trigger drafts are deliberately excluded; no handler is executed here by the UI.',
        'from agentengine import AgentDefinition, AgentQuota, ModelDefinition, WorkflowDefinition, WorkflowQuota, EnvironmentRef, SkillRef, McpServerRef, SecretRef, ResolvedMcpServer, HostCatalog',
        ...importLines, '', 'models = {', ...models, '}', '',
        '# Secret names each model provider needs: add them to secret_env of the engine that serves it.',
        'provider_secrets = {', ...providerSecrets, '}', '', 'agents = {', ...agents, '}', '', 'workflows = {', ...workflows, '}', '',
        'catalog = HostCatalog(', '    skills={', ...skillEntries, '    },', '    mcp_servers={', ...servers, '    },', ')', '',
    ].join('\n');
}
export function skillDocument(skill) {
    return '---\nname: ' + skill.id + '\ndescription: ' + quote(skill.description) + '\n---\n\n' + skill.instructions + '\n';
}
