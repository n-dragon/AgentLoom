// Read-only UI projections of `agentengine runs-report` JSON: workflow runs with their
// steps, and agent runs (durable agent steps). No synthetic attempt IDs or times.
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const string = value => typeof value === 'string';
const nullable = check => value => value === null || check(value);
const count = value => Number.isSafeInteger(value) && value >= 0;
const amount = value => Number.isFinite(value) && value >= 0;
const requireReport = condition => { if (!condition) throw new Error('Invalid AgentEngine runs-report JSON.'); };

function diagnostic(attempt) {
    requireReport(object(attempt) && nullable(string)(attempt.model_id)
        && (attempt.model_fallback === null || typeof attempt.model_fallback === 'boolean')
        && nullable(Number.isSafeInteger)(attempt.technical_exit_code)
        && nullable(string)(attempt.failure_reason ?? null));
    // Reports from v6 have no failure_reason per attempt.
    const {model_id, model_fallback, technical_exit_code, failure_reason = null} = attempt;
    return {model_id, model_fallback, technical_exit_code, failure_reason};
}
function stepLine(step) {
    requireReport(object(step) && string(step.kind) && string(step.key) && step.key.length > 0
        && nullable(string)(step.agent_id) && string(step.status) && count(step.attempts)
        && count(step.failed_attempts) && step.failed_attempts <= step.attempts
        && nullable(string)(step.failure_reason)
        && Array.isArray(step.attempt_diagnostics) && step.attempt_diagnostics.length <= step.attempts);
    const {key, kind, status, agent_id, attempts, failed_attempts, failure_reason} = step;
    return {key, kind, status, agent_id, attempts, failed_attempts, failure_reason,
        diagnostics: step.attempt_diagnostics.map(diagnostic)};
}
function usageLine(usage) {
    if (usage === null) return null;
    requireReport(object(usage) && nullable(count)(usage.input_tokens) && nullable(count)(usage.output_tokens)
        && nullable(amount)(usage.cost_usd));
    const {input_tokens, output_tokens, cost_usd} = usage;
    return {input_tokens, output_tokens, cost_usd};
}
export function workflowRuns(report) {
    requireReport(object(report) && Array.isArray(report.runs) && Number.isInteger(report.limit)
        && report.limit >= 1 && report.limit <= 500 && report.runs.length <= report.limit);
    const runs = report.runs.map(run => {
        requireReport(object(run) && string(run.workflow_run_id) && run.workflow_run_id.length > 0
            && string(run.workflow_id) && string(run.status) && nullable(string)(run.version)
            && nullable(string)(run.submission_id) && string(run.created_at) && string(run.deadline_at)
            && nullable(string)(run.ended_at) && nullable(count)(run.duration_ms)
            && nullable(string)(run.failure_reason) && nullable(string)(run.instance ?? null) && Array.isArray(run.steps));
        const {workflow_run_id, workflow_id, status, version, submission_id, created_at, deadline_at,
            ended_at, duration_ms, failure_reason, instance = null} = run;
        const steps = run.steps.map(stepLine);
        requireReport(new Set(steps.map(step => step.key)).size === steps.length);
        // Reports older than v10 have no usage field.
        return {identity: workflow_run_id, workflow_run_id, workflow_id, status, version, submission_id, created_at,
            deadline_at, ended_at, duration_ms, failure_reason, instance, usage: usageLine(run.usage ?? null), steps};
    });
    requireReport(new Set(runs.map(run => run.identity)).size === runs.length);
    return runs;
}
// A host may merge several instances: each run then has an `instance`, and `errors` names the instances without a
// report. An instance whose runs cannot be read is reported as missing; it never hides the others.
export function hostRuns(report) {
    const groups = object(report) && Array.isArray(report.runs) && report.runs.every(run => object(run) && string(run.instance))
        ? Map.groupBy(report.runs, run => run.instance) : new Map([[null, report?.runs]]);
    const missing = Object.entries(object(report?.errors) ? report.errors : {}).map(([name, error]) => name + ' (' + error + ')');
    if (groups.has(null)) return {runs: workflowRuns(report), missing};
    const runs = [];
    for (const [name, listed] of groups) {
        try { runs.push(...workflowRuns({...report, runs: listed})); }
        catch { missing.push(name + ' (unreadable report)'); }
    }
    return {runs: runs.sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at)), missing};
}
// A step may have multiple attempts: one agent run is one logical agent step.
export const agentRuns = runs => runs.flatMap(run => run.steps.filter(step => step.kind === 'agent').map(step => ({
    ...step, identity: JSON.stringify([run.workflow_run_id, step.key]), workflow_run_id: run.workflow_run_id,
    workflow_id: run.workflow_id, workflow_status: run.status, version: run.version, instance: run.instance, created_at: run.created_at,
})));

const groups = {
    queued: 'active', running: 'active', waiting: 'active', completed: 'completed', cancelled: 'cancelled',
    failed: 'attention', timed_out: 'attention', indeterminate: 'attention',
};
export const statusGroup = status => Object.hasOwn(groups, status) ? groups[status] : 'other';

export const matchesFilter = (run, filter) => filter === 'all' || (filter === 'failed-step' ? run.steps.some(step => statusGroup(step.status) === 'attention')
    : filter === 'agent-step' ? run.steps.some(step => step.kind === 'agent') : statusGroup(run.status) === filter);

// null: no run reported this measure, which differs from zero.
const sum = values => values.reduce((total, value) => value === null ? total : (total ?? 0) + value, null);
const tokens = usage => usage === null ? null : sum([usage.input_tokens, usage.output_tokens]);
export const totalUsage = runs => ({
    tokens: sum(runs.map(run => tokens(run.usage))),
    cost_usd: sum(runs.map(run => run.usage?.cost_usd ?? null)),
});

export function formatDuration(ms) {
    const seconds = Math.round(ms / 1000);
    if (seconds < 1) return '< 1 s';
    const parts = [[Math.floor(seconds / 86400), 'd'], [Math.floor(seconds / 3600) % 24, 'h'],
        [Math.floor(seconds / 60) % 60, 'min'], [seconds % 60, 's']];
    const first = parts.findIndex(([value]) => value > 0);
    return parts.slice(first, first + 2).filter(([value]) => value > 0).map(part => part.join(' ')).join(' ');
}
export function formatAge(timestamp, now = Date.now()) {
    const elapsed = now - Date.parse(timestamp);
    if (Number.isNaN(elapsed)) return timestamp;
    if (elapsed < 60000) return 'just now';
    return formatDuration(elapsed).split(' ').slice(0, 2).join(' ') + ' ago';
}
