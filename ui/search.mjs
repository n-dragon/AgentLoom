import { kinds } from './workspace.mjs';

const labels = {agent:'Agent', workflow:'Workflow', model:'Model', provider:'Model provider', mcp:'MCP server', skill:'Skill', trigger:'Trigger', 'workflow-run':'Workflow Run', 'agent-run':'Agent Run'};
const textValues = value => value === null || value === undefined ? '' : typeof value === 'object' ? Object.values(value).map(textValues).join(' ') : String(value);
const matches = (entry, query) => query.toLowerCase().trim().split(/\s+/).every(token => entry.includes(token));
export function searchConcepts(workspace, workflowRuns, agentRuns, query, kind = 'all') {
    if (!query.trim()) return [];
    const entries = kinds.flatMap(type => workspace[type].map(item => ({kind:type, label:labels[type], title:item.id,
        item, searchable: labels[type] + ' ' + textValues(item)})));
    entries.push(...workflowRuns.map(({steps: _steps, ...item}) => ({kind:'workflow-run', label:labels['workflow-run'],
        title:item.workflow_id, item, searchable:labels['workflow-run'] + ' ' + textValues(item)})));
    entries.push(...agentRuns.map(item => ({kind:'agent-run', label:labels['agent-run'], title:item.agent_id ?? item.key,
        item, searchable:labels['agent-run'] + ' ' + textValues(item)})));
    return entries.filter(entry => (kind === 'all' || kind === entry.kind) && matches(entry.searchable.toLowerCase(), query));
}
