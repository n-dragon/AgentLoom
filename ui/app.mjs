import { kinds, emptyWorkspace, checkedWorkspace, engineTypes, engineModelName, save, remove, applyProposal, pythonExport, skillDocument } from './workspace.mjs';
import {hostAdapter} from './host-adapter.mjs';
import {openWorkspace} from './workspace-session.mjs';
import {hostRuns, agentRuns, matchesFilter, statusGroup, totalUsage, formatDuration, formatAge} from './runs.mjs';
import {element} from './dom.mjs';
import {instancesPanel, reportsView, stepDetail, runDetail} from './host-views.mjs';
import {secretsView} from './secrets-view.mjs';
import {assistantView} from './assistant-view.mjs';
import {icons} from './icons.mjs';
import {searchConcepts} from './search.mjs';

const info = {
    overview: { title: 'Overview' },
    report: {title: 'Follow-up'},
    secrets: {title: 'Secrets'},
    search: {title: 'Search'},
    'workflow-run': {title:'Workflow Runs'},
    'agent-run': {title:'Agent Runs'},
    agent: { title: 'Agents', singular: 'agent', description: 'Instructions, typed contracts and tools.', subtitle: 'Define reusable agent behavior and reference host-provided capabilities.' },
    workflow: { title: 'Workflows', singular: 'workflow', description: 'Typed, imperative Python orchestration.', subtitle: 'Reference a trusted Python handler and its input and output models.' },
    model: { title: 'Models', singular: 'model', description: 'Named models agents can use.', subtitle: 'Give a stable ID to a model of a provider. Agents reference this ID.' },
    provider: { title: 'Model providers', singular: 'model provider', description: 'Where models are served, and by which engine.', subtitle: 'Name the engine type, the model prefix and the secrets a provider needs. The host still configures the engine itself.' },
    mcp: { title: 'MCP servers', singular: 'MCP server', description: 'Host-provided tool connections.', subtitle: 'Configure local stdio servers and secret references. Remote HTTP is not yet supported.' },
    skill: { title: 'Skills', singular: 'skill', description: 'Reusable instructions and skill folders.', subtitle: 'Author SKILL.md and specify the folder the host resolver will use.' },
    trigger: { title: 'Triggers', singular: 'trigger', description: 'Draft event sources and workflow targets.', subtitle: 'Prepare trigger definitions for the host. Draft only: no scheduler or activation yet.' },
};
const $ = id => document.getElementById(id);
function button(label, classes, action) {
    const result = element('button', 'button ' + classes, [label]);
    result.type = 'button';
    result.addEventListener('click', action);
    return result;
}
function notify(message, error = false) {
    const notice = $('notice');
    notice.textContent = message;
    notice.classList.toggle('error', error);
    notice.hidden = false;
    noticePage = location.hash;
}
let workspace = emptyWorkspace();
let session = null;
let report = null; // {source, workflowRuns, agentRuns, missing}
let instances = []; // optional host states
let reports = []; // optional reports written by the instances
let unexported = false;
let noticePage = '';
let formDirty = false;
let statusFilter = 'all';
let instanceFilter = 'all';
let current = 'overview';
let editing = null;
let formSaving = false;
let searchKind = 'all';
let selectedRun = null;
let secretsPage = null; // kept while displayed: a background refresh must not clear a value being typed
const dialog = $('editor');
function setUnexported(value) {
    unexported = value && hostAdapter.ephemeral === true;
    $('host-status').classList.toggle('warning', unexported);
    $('host-label').textContent = unexported ? 'Changes not exported' : hostAdapter.label ?? 'Host workspace';
    $('host-description').textContent = hostAdapter.description ?? 'Persistence managed by the host.';
}
setUnexported(false);
if (hostAdapter.signOutUrl) {
    const link = element('a', 'link', ['Sign out']);
    link.href = hostAdapter.signOutUrl;
    $('host-description').after(link);
}
window.addEventListener('beforeunload', event => { if (unexported) event.preventDefault(); });
try {
    session = await openWorkspace(hostAdapter);
    workspace = session.snapshot;
} catch {
    notify('Workspace could not be loaded from the host. Reload to retry; editing is disabled.', true);
}
async function persist(update) {
    if (!session) throw new Error('Workspace unavailable. Reload to retry loading it from the host.');
    workspace = await session.save(update);
    setUnexported(true);
}
function navigate(kind) { location.hash = kind; }
function icon(kind, classes = 'icon') {
    const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    svg.setAttribute('viewBox', '0 0 24 24');
    svg.setAttribute('class', classes);
    svg.setAttribute('aria-hidden', 'true');
    path.setAttribute('d', icons[kind]);
    svg.append(path);
    return svg;
}
function navLink(kind) {
    const count = kinds.includes(kind) ? workspace[kind].length
        : kind === 'workflow-run' ? report?.workflowRuns.length : kind === 'agent-run' ? report?.agentRuns.length : undefined;
    const link = element('a', 'nav-link', [icon(kind), info[kind].title]);
    if (count !== undefined) link.append(element('span', 'count', [String(count)]));
    link.href = '#' + kind;
    link.setAttribute('aria-label', info[kind].title);
    if (current === kind) link.setAttribute('aria-current', 'page');
    return link;
}
function renderNav() {
    $('navigation').replaceChildren(...(reports.length ? [navLink('report')] : []), navLink('overview'),
        element('span', 'nav-label', ['Execution']), navLink('workflow-run'), navLink('agent-run'),
        element('span', 'nav-label', ['Definitions']), ...kinds.map(navLink),
        ...(typeof hostAdapter.loadSecrets === 'function' ? [element('span', 'nav-label', ['Host']), navLink('secrets')] : []));
    document.title = info[current].title + ' · AgentEngine';
    $('configuration-actions').hidden = !kinds.includes(current) && current !== 'overview';
}
function heading(title, subtitle, action) {
    const children = [element('div', '', [element('h1', '', [title]), element('p', 'subtitle', [subtitle])])];
    if (action) children.push(action);
    const header = element('div', 'page-header', children);
    header.querySelector('h1').id = 'page-title';
    return header;
}
function newButton(kind, classes = 'primary') { return button('New ' + info[kind].singular, classes, () => openEditor(kind)); }
function overview() {
    const cards = kinds.map(kind => {
        const link = element('a', 'card-link', [info[kind].title]);
        link.href = '#' + kind;
        return element('article', 'resource-card', [
            element('div', 'card-top', [icon(kind), element('h3', '', [link]), element('span', 'card-number', [String(workspace[kind].length)])]),
            element('p', '', [info[kind].description]),
            newButton(kind, 'secondary'),
        ]);
    });
    const attention = report?.workflowRuns.filter(run => statusGroup(run.status) === 'attention') ?? [];
    const execution = !report ? [element('div', 'panel', [noReport()])] : [
        ...missingReports(), runMetrics(),
        element('div', 'panel', attention.length
            ? [element('div', 'toolbar', [element('strong', '', ['Needs attention']), element('span', 'results-count', [String(attention.length)])]),
                element('div', 'resource-list', attention.slice(0, 5).map(run => workflowRunDetails(run))),
                ...(attention.length > 5 ? [button('View all ' + attention.length, 'secondary view-all', () => { statusFilter = 'attention'; navigate('workflow-run'); })] : [])]
            : [element('div', 'empty', [element('h2', '', ['Nothing needs attention']), element('p', '', ['No failed, timed out or indeterminate run in this report.'])])]),
    ];
    return [
        heading('Overview', 'What ran, what needs attention, and what is defined.', report && typeof hostAdapter.loadRunsReport !== 'function' ? undefined : reportActions()),
        ...(instances.length ? [element('h2', 'section-title', ['Instances']), instancesPanel(instances, name => { statusFilter = 'all'; instanceFilter = name; navigate('workflow-run'); })] : []),
        element('h2', 'section-title', ['Execution']), ...execution,
        element('h2', 'section-title', ['Definitions']), element('div', 'overview-grid', cards),
    ];
}
function summary(kind, item) {
    switch (kind) {
        case 'agent': return [item.engine, item.model, item.skills.length + ' skills', item.mcp_servers.length + ' MCP'].filter(Boolean).join(' · ');
        case 'workflow': return 'v' + item.version + ' · ' + item.handler;
        case 'model': return item.provider + ' · ' + engineModelName(item, workspace.provider.find(provider => provider.id === item.provider));
        case 'provider': return [item.engine, item.prefix && item.prefix + '/…', item.secrets.join(', ')].filter(Boolean).join(' · ');
        case 'mcp': return 'stdio · ' + item.command;
        case 'skill': return item.description;
        case 'trigger': return item.source + ' → ' + item.workflow;
    }
}
function download(file, content, mime) {
    const href = URL.createObjectURL(new Blob([content], {type: mime}));
    const anchor = element('a', '', []);
    anchor.href = href; anchor.download = file;
    document.body.append(anchor); anchor.click(); anchor.remove();
    setTimeout(() => URL.revokeObjectURL(href), 1000);
}
function row(kind, item) {
    const actions = explainButton('the ' + info[kind].singular + ' ' + item.id);
    if (kind === 'skill') actions.push(button('SKILL.md', 'secondary', () => download('SKILL.md', skillDocument(item), 'text/markdown')));
    actions.push(button('Edit', 'secondary', () => openEditor(kind, item)),
        button('Delete', 'secondary danger', async () => {
            if (!confirm('Delete ' + item.id + '?')) return;
            try { await persist(previous => remove(previous, kind, item.id)); render(); notify('Deleted ' + item.id + '.'); }
            catch (error) { notify(error.message, true); }
        }));
    const heading = [element('strong', '', [item.id]), element('small', '', [summary(kind, item)])];
    const children = [icon(kind), element('div', 'row-info', heading)];
    if (kind === 'trigger') children.push(element('span', 'draft', ['Draft']));
    children.push(element('div', 'actions', actions));
    return element('article', 'resource-row', children);
}
function resourceView(kind) {
    const data = info[kind];
    const search = element('input', 'search');
    search.type = 'search'; search.placeholder = 'Search ' + data.title.toLowerCase(); search.setAttribute('aria-label', search.placeholder);
    const count = element('span', 'results-count');
    const list = element('div', 'resource-list');
    const updateList = () => {
        const query = search.value.toLowerCase().trim();
        const items = workspace[kind].filter(item => (item.id + ' ' + summary(kind, item)).toLowerCase().includes(query));
        count.textContent = items.length + ' of ' + workspace[kind].length;
        if (items.length) list.replaceChildren(...items.map(item => row(kind, item)));
        else {
            const children = [icon(kind), element('h2', '', [query ? 'No matching results' : 'No ' + data.title.toLowerCase() + ' yet']),
                element('p', '', [query ? 'Try another search.' : 'Create your first ' + data.singular + ' to get started.'])];
            if (!query) children.push(newButton(kind));
            list.replaceChildren(element('div', 'empty', children));
        }
    };
    search.addEventListener('input', updateList);
    updateList();
    const result = [heading(data.title, data.subtitle, newButton(kind))];
    if (kind === 'trigger') result.push(element('div', 'callout', ['Drafts are saved and exported as JSON only. They are never scheduled or submitted to AgentEngine.']));
    result.push(element('div', 'panel', [element('div', 'toolbar', [search, count]), list]));
    return result;
}
const statusText = status => status.replaceAll('_', ' ');
const plural = (count, noun) => count + ' ' + noun + (count === 1 ? '' : 's');
const number = new Intl.NumberFormat('en', {notation:'compact', maximumFractionDigits:1});
const money = new Intl.NumberFormat('en', {style:'currency', currency:'USD'});
const costText = cost => cost === null ? 'Not reported' : cost > 0 && cost < 0.01 ? '< $0.01' : money.format(cost);
const tokenText = count => count === null ? 'Not reported' : number.format(count);
const dateText = value => Number.isNaN(Date.parse(value)) ? value : new Date(value).toLocaleString();
function statusBadge(status) { return element('span', 'run-status ' + statusGroup(status), [statusText(status)]); }
function metadata(entries) {
    return element('dl', 'run-metadata', entries.map(([name, value]) =>
        element('div', '', [element('dt', '', [name]), element('dd', '', [value])])));
}
function age(timestamp) {
    const node = element('time', '', [formatAge(timestamp)]);
    node.dateTime = timestamp; node.title = dateText(timestamp);
    return node;
}
function attemptText(attempt, index) {
    return ['Attempt ' + (index + 1), attempt.model_id, attempt.model_fallback === true && 'fallback model',
        attempt.technical_exit_code !== null && 'exit code ' + attempt.technical_exit_code, attempt.failure_reason].filter(Boolean).join(' · ');
}
// Attempts are listed only when they explain something: a retry or a failure.
function stepRow(step, detail) {
    const row = element('li', 'step ' + statusGroup(step.status), [
        element('div', 'row-info', [
            element('strong', '', [step.key]),
            element('small', '', [[step.agent_id ? step.kind + ' ' + step.agent_id : step.kind, step.attempts > 1 && plural(step.attempts, 'attempt')].filter(Boolean).join(' · ')]),
            ...(step.failure_reason ? [element('small', 'reason', [step.failure_reason])] : []),
            ...(!detail && step.failed_attempts > 0 ? step.diagnostics.map((attempt, index) => element('small', '', [attemptText(attempt, index)])) : []),
            ...(detail ? stepDetail(detail) : []),
        ]),
        statusBadge(step.status),
    ]);
    return row;
}
function runShell(run, title, subtitle, facts, body) {
    const details = element('details', 'run-details', [
        element('summary', 'run-summary', [element('span', 'row-info', [element('strong', '', [title]), element('small', '', subtitle)]),
            ...facts.map(fact => element('span', 'run-fact', [fact])), statusBadge(run.status)]),
        element('div', 'run-body', body),
    ]);
    details.open = selectedRun === run.identity;
    if (run.instance && run.submission_id) details.dataset.run = 'run ' + run.submission_id + ' of ' + run.instance;
    return details;
}
const explainRun = (run, what) => run.instance && run.submission_id ? explainButton(what + ' (' + run.workflow_id + ', ' + run.instance + ', submission ' + run.submission_id + ')') : [];
function workflowRunDetails(run) {
    const usage = totalUsage([run]);
    const steps = element('ol', 'steps', run.steps.map(step => stepRow(step)));
    const extra = element('div', 'run-extra');
    const done = run.steps.filter(step => step.status === 'completed').length;
    const details = runShell(run, run.workflow_id,
        [...(run.instance ? [run.instance + ' · '] : []), age(run.created_at), ...(run.failure_reason ? [' · ', element('span', 'reason', [run.failure_reason])] : [])],
        [done + '/' + plural(run.steps.length, 'step'), run.duration_ms === null ? '—' : formatDuration(run.duration_ms),
            usage.cost_usd === null ? '—' : costText(usage.cost_usd)],
        [...explainRun(run, 'this run'), run.steps.length ? steps : element('p', 'help', ['No step recorded yet.']), extra,
            metadata([['Run ID', run.workflow_run_id], ['Submission ID', run.submission_id ?? 'Not recorded'], ['Workflow version', run.version ?? 'Not recorded'],
                ['Created', dateText(run.created_at)], ['Ended', run.ended_at ? dateText(run.ended_at) : 'Not recorded'], ['Deadline', dateText(run.deadline_at)],
                ['Tokens', tokenText(usage.tokens)], ['Cost', costText(usage.cost_usd)]])]);
    if (typeof hostAdapter.loadRunDetail === 'function' && run.instance && run.submission_id) {
        let loaded = false;
        details.addEventListener('toggle', async () => { // fetched when opened, again after a failure
            if (!details.open || loaded) return;
            loaded = true;
            extra.replaceChildren(element('p', 'help', ['Loading details…']));
            try {
                const detail = await hostAdapter.loadRunDetail(run);
                const byKey = new Map(detail.steps.map(step => [step.key, step]));
                const rows = run.steps.map(step => stepRow(step, byKey.get(step.key)));
                extra.replaceChildren(...runDetail(detail));
                steps.replaceChildren(...rows);
            } catch (error) {
                loaded = false;
                extra.replaceChildren(element('p', 'reason', ['Details could not be loaded: ' + error.message]));
            }
        });
    }
    return details;
}
function agentRunDetails(run) {
    return runShell(run, run.agent_id ?? '(Agent not recorded)', [[run.instance, run.workflow_id + ' / ' + run.key, 'workflow started '].filter(Boolean).join(' · '), age(run.created_at)],
        [plural(run.attempts, 'attempt')],
        [...explainRun(run, 'the step ' + run.key + ' of this run'), metadata([['Step key', run.key], ['Workflow run ID', run.workflow_run_id], ['Workflow status', statusText(run.workflow_status)],
            ['Workflow version', run.version ?? 'Not recorded'], ['Failed attempts', String(run.failed_attempts)], ['Failure reason', run.failure_reason ?? '—']]),
            run.diagnostics.length ? element('ul', 'diagnostics', run.diagnostics.map((attempt, index) => element('li', '', [attemptText(attempt, index)])))
                : element('p', 'help', ['No attempt diagnostics in the report.']),
            button('Open workflow run', 'secondary', () => openRun('workflow-run', run.workflow_run_id))]);
}
function openRun(kind, identity) { selectedRun = identity; statusFilter = 'all'; instanceFilter = 'all'; navigate(kind); }
function filterSelect(label, choices, value, onChange) {
    const select = element('select','filter-select');
    select.setAttribute('aria-label',label);
    for(const [id,title] of choices) { const opt = element('option','',[title]); opt.value=id; select.append(opt); }
    select.value=value;
    select.addEventListener('change',()=>onChange(select.value));
    return select;
}
function setReport(data, source) {
    const {runs, missing} = hostRuns(data);
    report = {source, workflowRuns: runs, agentRuns: agentRuns(runs), missing};
    selectedRun = null; statusFilter = 'all'; instanceFilter = 'all';
}
async function loadHostState() {
    const optional = name => typeof hostAdapter[name] === 'function' ? hostAdapter[name]() : [];
    [instances, reports] = await Promise.all([optional('loadInstances'), optional('loadReports')]);
}
async function refreshReport() {
    try {
        const [data] = await Promise.all([hostAdapter.loadRunsReport(), loadHostState()]);
        if (data === null) report = null;
        else setReport(data, 'Host report');
        render(); notify(report ? 'Host report refreshed.' : 'No report available from the host.');
    } catch (error) { notify('Host report could not be loaded: ' + error.message, true); }
}
$('run-report-file').addEventListener('change', async event => {
    const file = event.target.files[0]; event.target.value = '';
    if (!file) return;
    try {
        if (file.size > 10 * 1024 * 1024) throw new Error('Run report exceeds 10 MB.');
        setReport(JSON.parse(await file.text()), file.name);
        render(); notify('Run report imported.');
    } catch (error) { notify('Import failed: ' + error.message, true); }
});
function reportActions() {
    const actions = [button('Import run report', report ? 'secondary' : 'primary', () => $('run-report-file').click())];
    if (typeof hostAdapter.loadRunsReport === 'function') actions.unshift(button('Refresh', 'primary', refreshReport));
    if (report) actions.push(button('Clear', 'secondary', () => { report = null; selectedRun = null; render(); }));
    return element('div', 'actions', actions);
}
function noReport() {
    return element('div', 'empty', [icon('workflow-run'), element('h2', '', ['No run report loaded']),
        element('p', '', ['Generate a read-only report on the host, then import the file.']),
        element('code', 'run-command', ['agentengine runs-report DATABASE --limit 100 > runs.json'])]);
}
function missingReports() {
    return report?.missing.length ? [element('p', 'callout', ['Missing from this report: ' + report.missing.join(' · ')])] : [];
}
function runMetrics() {
    const total = group => report.workflowRuns.filter(run => statusGroup(run.status) === group).length;
    const usage = totalUsage(report.workflowRuns);
    const metric = (label, value, group) => {
        const node = element('button', 'run-metric', [element('span', '', [label]), element('strong', '', [String(value)])]);
        node.type = 'button';
        node.addEventListener('click', () => { statusFilter = group; instanceFilter = 'all'; if (current === 'workflow-run') render(); else navigate('workflow-run'); });
        return node;
    };
    return element('div', 'run-overview', [
        metric('Workflow runs', report.workflowRuns.length, 'all'), metric('In progress', total('active'), 'active'),
        metric('Needs attention', total('attention'), 'attention'), metric('Completed', total('completed'), 'completed'),
        element('div', 'run-metric', [element('span', '', ['Reported cost']), element('strong', '', [costText(usage.cost_usd)]),
            element('small', '', [usage.tokens === null ? 'No tokens reported' : tokenText(usage.tokens) + ' tokens'])]),
    ]);
}
const statusFilters = [['all','All statuses'],['attention','Needs attention'],['active','In progress'],['completed','Completed'],['cancelled','Cancelled'],['other','Other'],['failed-step','With a failed step'],['agent-step','With an agent step']];
function runsView(kind) {
    const workflow = kind === 'workflow-run';
    const output = [heading(info[kind].title, workflow ? 'Each run with its steps, duration and reported cost.' : 'Each agent step with its attempts and diagnostics.', reportActions())];
    if (!report) return [...output, element('div', 'panel', [noReport()])];
    const runs = workflow ? report.workflowRuns : report.agentRuns;
    const label = info[kind].title.toLowerCase();
    const search = element('input', 'search');
    search.type = 'search'; search.placeholder = 'Search ' + label; search.setAttribute('aria-label', search.placeholder);
    const list = element('div', 'resource-list');
    const count = element('span', 'results-count');
    function updateList() {
        const query = search.value.trim();
        const found = query ? new Set(searchConcepts(emptyWorkspace(), report.workflowRuns, report.agentRuns, query, kind).map(entry => entry.item.identity)) : null;
        const visible = runs.filter(run => (!found || found.has(run.identity)) && matchesFilter(run, statusFilter)
            && (instanceFilter === 'all' || run.instance === instanceFilter));
        count.textContent = visible.length + ' of ' + runs.length;
        list.replaceChildren(...(visible.length ? visible.map(workflow ? workflowRunDetails : agentRunDetails)
            : [element('div', 'empty', [element('h2', '', ['No matching ' + label])])]));
    }
    search.addEventListener('input', updateList);
    const names = [...new Set(runs.map(run => run.instance).filter(Boolean))].sort();
    const instanceSelect = names.length ? [filterSelect('Filter ' + label + ' by instance', [['all', 'All instances'], ...names.map(name => [name, name])],
        instanceFilter, value => { instanceFilter = value; updateList(); })] : [];
    const select = filterSelect('Filter ' + label + ' by status', workflow ? statusFilters : statusFilters.slice(0, 6), statusFilter, value => { statusFilter = value; updateList(); });
    updateList();
    output.push(...missingReports());
    if (workflow) output.push(runMetrics());
    output.push(element('div', 'panel', [element('div', 'toolbar', [search, ...instanceSelect, select, count]), list]),
        element('p', 'help', ['Snapshot from ' + report.source + '. Read-only, not live.']));
    return output;
}
function followUp() {
    return [heading('Follow-up', 'Reports written by the connected instances.', typeof hostAdapter.loadRunsReport === 'function' ? button('Refresh', 'primary', refreshReport) : undefined),
        ...(reports.length ? reportsView(reports) : [element('div', 'panel', [element('div', 'empty', [element('h2', '', ['No report from the host'])])])])];
}
function secrets() {
    if (typeof hostAdapter.loadSecrets !== 'function') return [heading('Secrets', 'This host does not store secrets.')];
    const suggested = [...workspace.agent.flatMap(item => item.allowed_secrets), ...workspace.mcp.flatMap(item => item.secrets), ...workspace.provider.flatMap(item => item.secrets)];
    return [heading('Secrets', 'Values the instances give to their agents and tools.'), ...secretsView(hostAdapter, suggested, notify)];
}
// Beside every page, outside the part that navigation redraws: the conversation stays while the user looks around.
let assistant = null;
function toggleAssistant(open) {
    if (open && !assistant) assistant = assistantView(hostAdapter, {
        workspace: () => workspace,
        page: currentPage,
        title: kind => info[kind].singular,
        download,
        openRun(instance, submission) {
            const run = report?.workflowRuns.find(item => item.instance === instance && item.submission_id === submission);
            if (!run) { notify('This run is not in the loaded report. Refresh Workflow Runs.', true); return; }
            if (narrow.matches) toggleAssistant(false);
            openRun('workflow-run', run.identity);
            if (current === 'workflow-run') render(); // already there: no navigation event
        },
        async apply(proposal) { await persist(previous => applyProposal(previous, proposal)); render(); },
    });
    if (open && !$('assistant-body').hasChildNodes()) $('assistant-body').append(...assistant.nodes);
    $('assistant').hidden = !open;
    document.body.classList.toggle('with-assistant', open);
    $('assistant-toggle').setAttribute('aria-expanded', String(open));
    (open ? $('assistant-input') : $('assistant-toggle'))?.focus();
}
function explainButton(what) {
    return typeof hostAdapter.askAssistant !== 'function' ? [] : [button('Explain', 'secondary', () => { toggleAssistant(true); assistant.explain(what); })];
}
// What "this run" means in a question: the page and the runs unfolded on it.
function currentPage() {
    const open = [...$('workspace-view').querySelectorAll('details[data-run][open]')].slice(0, 3).map(node => node.dataset.run);
    return [info[current].title, ...open].join('; ');
}
const narrow = matchMedia('(max-width: 1180px)'); // same width as in styles.css: the panel covers the page
if (typeof hostAdapter.askAssistant === 'function') {
    $('assistant-toggle').hidden = false;
    $('assistant-toggle').addEventListener('click', () => toggleAssistant($('assistant').hidden));
    $('close-assistant').addEventListener('click', () => toggleAssistant(false));
    $('assistant').addEventListener('keydown', event => { if (event.key === 'Escape') toggleAssistant(false); });
}
function searchView() {
    const query=$('global-search').value;
    const matches=searchConcepts(workspace,report?.workflowRuns ?? [],report?.agentRuns ?? [],query,searchKind);
    const filter=filterSelect('Concept type',[['all','All concepts'],...kinds.map(kind=>[kind,info[kind].title]),['workflow-run','Workflow Runs'],['agent-run','Agent Runs']],searchKind,value=>{searchKind=value;render();});
    const resultRows=matches.map(entry=>element('article','resource-row',[
        icon(entry.kind),element('div','row-info',[element('strong','',[entry.title]),element('small','',[entry.label + ' · ' + (kinds.includes(entry.kind) ? summary(entry.kind,entry.item) : [entry.item.key, entry.item.workflow_run_id, statusText(entry.item.status)].filter(Boolean).join(' · '))])]),
        button('Open','secondary',()=>{
            if(!kinds.includes(entry.kind)) openRun(entry.kind,entry.item.identity);
            else {navigate(entry.kind);openEditor(entry.kind,entry.item);}
        }),
    ]));
    return [heading('Search','Search definitions and agent runs loaded from your host or imported report.'),
        element('div','panel',[element('div','toolbar',[filter,element('span','results-count',[matches.length + (matches.length===1 ? ' result' : ' results')])]),
            element('div','resource-list',resultRows.length ? resultRows : [element('div','empty',[element('h2','',[query.trim() ? 'No matching concepts' : 'Search all concepts']),element('p','',[query.trim() ? 'Try another query or concept type.' : 'Enter a name, reference, status or other field in the global search.'])])])])];
}
$('global-search').addEventListener('input',()=>{
    if(current==='search') render(); else {searchKind='all';navigate('search');}
});
function render() {
    current = Object.hasOwn(info, location.hash.slice(1)) ? location.hash.slice(1) : 'overview';
    if (session && noticePage !== location.hash) $('notice').hidden = true;
    renderNav();
    secretsPage = current === 'secrets' ? secretsPage ?? secrets() : null;
    const nodes = secretsPage ?? (current === 'overview' ? overview() : current === 'report' ? followUp() : current === 'agent-run' || current === 'workflow-run' ? runsView(current) : current === 'search' ? searchView() : resourceView(current));
    $('workspace-view').replaceChildren(...nodes);
    if (selectedRun) {
        $('workspace-view').querySelector('details[open]')?.scrollIntoView({block:'nearest'});
        selectedRun=null;
    }
}
window.addEventListener('hashchange', render);

const field = (name, label, options = {}) => ({name, label, ...options});
const models = [
    field('input_model', 'Input model', {placeholder:'my_models:Input',help:'Trusted Pydantic class.'}),
    field('output_model', 'Output model', {placeholder:'my_models:Output',help:'Trusted Pydantic class.'}),
];
const timeout = (help, value) => field('timeout_ms', 'Timeout (ms)', {type:'number', value, help});
const schemas = {
    agent: [
        field('engine', 'Engine ID', {placeholder:'claude-code',help:'Identifier configured by the host.'}),
        field('model', 'Model ID', {placeholder:'model-id',suggest:'model',help:'A model defined here, or an identifier configured by the host.'}),
        field('prompt', 'Instructions (optional)', {type:'textarea',optional:true,wide:true}),
        ...models,
        timeout('Per attempt.', 600000),
        field('max_attempts', 'Max attempts', {type:'number', value:1, help:'First attempt included.'}),
        field('environment', 'Environment ID (optional)', {optional:true,placeholder:'coder/python'}),
        field('skills', 'Skills', {type:'refs',kind:'skill'}),
        field('mcp_servers', 'MCP servers', {type:'refs',kind:'mcp'}),
        field('allowed_secrets', 'Allowed secret IDs (optional)', {type:'names',optional:true,wide:true,help:'Comma-separated identifiers only. Never enter secret values.'}),
    ],
    workflow: [
        field('version','Version',{value:'1'}),
        ...models, field('handler','Python handler',{placeholder:'my_workflows:run',wide:true,help:'Trusted async function; code is not executed by the UI.'}),
        timeout('Whole run, sub-workflows included.', 3600000),
        field('max_tokens', 'Token budget (optional)', {type:'number', optional:true, help:'Input and output, all attempts.'}),
        field('max_cost_usd', 'Cost budget in USD (optional)', {type:'number', step:'any', optional:true, help:'Checked before each new agent attempt.'}),
    ],
    model: [
        field('provider','Model provider',{type:'ref',kind:'provider'}),
        field('name','Model name',{placeholder:'anthropic/claude-sonnet',help:'Name at the provider, without the model prefix.'}),
    ],
    provider: [
        field('engine','Engine type',{type:'choice',options:engineTypes.map(type=>[type,type]),help:'Kind of engine that reaches this provider.'}),
        field('prefix','Model prefix (OpenCode, ACP)',{optional:true,placeholder:'openrouter',help:'Required for OpenCode: provider part of provider/model.'}),
        field('secrets','Secret IDs (optional)',{type:'names',optional:true,wide:true,placeholder:'OPENROUTER_API_KEY',help:'Names only. Agents using this provider must allow them.'}),
    ],
    mcp: [
        field('command','Command',{placeholder:'github-mcp-server',wide:true,help:'stdio executable available inside the agent environment.'}),
        field('args','Arguments (JSON array)',{type:'json',value:'[]',wide:true,help:'Example: ["stdio"]. Do not include credentials.'}),
        field('secrets','Secret IDs (optional)',{type:'names',optional:true,wide:true,help:'Comma-separated names resolved by the host.'}),
    ],
    skill: [
        field('description','Description',{wide:true,placeholder:'Review code changes for correctness'}),
        field('instructions','Instructions (Markdown)',{type:'textarea',wide:true,placeholder:'Inspect the diff and report actionable findings.'}),
        field('source','Host folder',{wide:true,placeholder:'/srv/agentengine/skills/review',help:'Download SKILL.md after saving and place it in this folder on the host.'}),
    ],
    trigger: [
        field('source','Source',{type:'choice',options:[['schedule','Schedule'],['webhook','Webhook'],['polling','Polling'],['mcp-event','MCP event'],['other','Other']]}),
        field('workflow','Target workflow',{type:'ref',kind:'workflow'}),
        field('configuration','Source configuration (draft)',{type:'textarea',wide:true,placeholder:'Describe the schedule or event source. Do not include secrets.'}),
    ],
};
function makeField(spec, value, immutable = false) {
    if (spec.type === 'refs') {
        const inputs = workspace[spec.kind].map(resource => {
            const input = element('input');
            input.type = 'checkbox'; input.name = spec.name; input.value = resource.id;
            input.checked = (value ?? []).includes(resource.id);
            return element('label', '', [input, resource.id]);
        });
        return element('fieldset', '', [element('legend', '', [spec.label]), element('div', 'checkbox-list',
            inputs.length ? inputs : [element('span','help',['No ' + info[spec.kind].title.toLowerCase() + ' created yet.'])])]);
    }
    const choice = spec.type === 'choice' || spec.type === 'ref';
    const control = element(choice ? 'select' : ['textarea','json'].includes(spec.type) ? 'textarea' : 'input');
    control.name = spec.name; control.id = 'field-' + spec.name;
    if (choice) {
        const options = spec.type === 'ref' ? [['','Choose a ' + info[spec.kind].singular], ...workspace[spec.kind].map(item => [item.id,item.id])] : spec.options;
        for (const [id,label] of options) {
            const option = element('option', '', [label]); option.value = id; control.append(option);
        }
    } else if (spec.type === 'number') { control.type = 'number'; control.step = spec.step ?? '1'; control.min = spec.step ? '0' : '1'; }
    const extra = [];
    if (spec.suggest) {
        const list = element('datalist', '', workspace[spec.suggest].map(item => { const option = element('option'); option.value = item.id; return option; }));
        list.id = control.id + '-options'; control.setAttribute('list', list.id); extra.push(list);
    }
    if (spec.placeholder) control.placeholder = spec.placeholder;
    if (spec.type === 'names') value = value?.join(', ') ?? '';
    if (spec.type === 'json' && Array.isArray(value)) value = JSON.stringify(value);
    control.value = value ?? spec.value ?? (spec.type === 'choice' ? spec.options[0][0] : '');
    control.required = !spec.optional;
    if (immutable) control.disabled = true;
    const label = element('label','',[spec.label]); label.htmlFor = control.id;
    const container = element('div', 'field' + (spec.wide ? ' wide' : ''), [label,control,...extra]);
    if (spec.help) {
        const help = element('p','help',[spec.help]); help.id = control.id + '-help';
        control.setAttribute('aria-describedby', help.id); container.append(help);
    }
    return container;
}
function openEditor(kind, item = null) {
    if (!session) { notify('Workspace unavailable. Reload to retry.',true); return; }
    editing = {kind, id:item?.id ?? null};
    $('editor-category').textContent = info[kind].title;
    $('editor-title').textContent = item ? 'Edit ' + item.id : 'Create ' + info[kind].singular;
    $('save-definition').textContent = item ? 'Save changes' : 'Create ' + info[kind].singular;
    $('form-error').hidden = true;
    const fields = [makeField(field('id','ID',{placeholder:'my-' + kind,wide:true,help:'Stable identifier. Cannot be changed after creation.'}),item?.id,Boolean(item))];
    if (kind === 'trigger') fields.push(element('p','form-note',['This is a draft only. It will not start a workflow.']));
    if (kind === 'mcp') fields.push(element('p','form-note',['Transport: stdio. Remote MCP requires a future runtime contract.']));
    fields.push(...schemas[kind].map(spec => makeField(spec,item?.[spec.name])));
    $('fields').replaceChildren(...fields);
    formDirty = false;
    dialog.showModal();
}
const mayDiscard = () => !formDirty || confirm('Discard your changes?');
$('definition-form').addEventListener('input', () => { formDirty = true; });
for (const id of ['close-editor','cancel-editor']) $(id).addEventListener('click', () => { if (mayDiscard()) dialog.close(); });
$('definition-form').addEventListener('submit', async event => {
    event.preventDefault();
    if (!editing || formSaving) return;
    formSaving = true;
    for (const id of ['save-definition','close-editor','cancel-editor']) $(id).disabled=true;
    const {kind,id} = editing;
    const data = new FormData(event.currentTarget);
    try {
        const result = {id:id ?? String(data.get('id')).trim()};
        for (const spec of schemas[kind]) {
            const value = String(data.get(spec.name) ?? '');
            if (spec.type === 'refs') result[spec.name] = data.getAll(spec.name);
            else if (spec.type === 'names') result[spec.name] = value.split(',').map(name => name.trim()).filter(Boolean);
            else if (spec.type === 'number') result[spec.name] = value === '' ? null : Number(value);
            else if (spec.type === 'json') {
                try { result[spec.name] = JSON.parse(value); } catch { throw new Error('Arguments must be a valid JSON array.'); }
            } else result[spec.name] = spec.type === 'textarea' ? value : value.trim();
        }
        await persist(previous=>save(previous,kind,result,id));
        dialog.close(); navigate(kind); render(); notify((id ? 'Updated ' : 'Created ') + result.id + '.');
    } catch (error) {
        $('form-error').textContent = error.message; $('form-error').hidden = false;
    } finally {
        formSaving=false;
        for (const id of ['save-definition','close-editor','cancel-editor']) $(id).disabled=false;
    }
});
dialog.addEventListener('cancel', event=>{if(formSaving || !mayDiscard()) event.preventDefault();});
$('export-button').addEventListener('click', () => {
    download('agentengine-workspace.json',JSON.stringify(workspace,null,2),'application/json');
    setUnexported(false);
});
$('python-button').addEventListener('click', () => {
    try { download('agentengine_definitions.py',pythonExport(workspace),'text/x-python'); }
    catch (error) { notify(error.message,true); }
});
$('import-button').addEventListener('click', () => $('import-file').click());
$('import-file').addEventListener('change', async event => {
    const file = event.target.files[0]; event.target.value = '';
    if (!file) return;
    try {
        if (file.size > 5 * 1024 * 1024) throw new Error('Workspace file exceeds 5 MB.');
        const incoming = checkedWorkspace(JSON.parse(await file.text()));
        if (kinds.some(kind => workspace[kind].length) && !confirm('Replace the current workspace with this JSON file?')) return;
        await persist(()=>incoming); setUnexported(false); render(); notify('Workspace imported.');
    } catch (error) { notify('Import failed: ' + error.message,true); }
});
render();
async function initialReport() {
    if (typeof hostAdapter.loadRunsReport !== 'function') return;
    try { const data = await hostAdapter.loadRunsReport(); if (data !== null) { setReport(data, 'Host report'); render(); } }
    catch (error) { notify('Host report could not be loaded: ' + error.message, true); }
}
async function initialState() {
    try { await loadHostState(); if (instances.length || reports.length) render(); }
    catch (error) { notify('Instances could not be loaded: ' + error.message, true); }
}
await Promise.all([initialReport(), initialState()]);
