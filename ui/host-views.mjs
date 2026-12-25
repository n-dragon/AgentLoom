// Views of the optional host data: instance states (loadInstances), their own reports (loadReports) and one run in depth (loadRunDetail).
import {element} from './dom.mjs';
import {formatAge, formatDuration} from './runs.mjs';

const RESULT_LINES = 8;
const SECTION_ITEMS = 8;
const count = (items, noun) => items.length + ' ' + noun + (items.length === 1 ? '' : 's');
const json = value => JSON.stringify(value, null, 2);
const instanceGroups = {running: 'active', ok: 'active', paused: 'warning', stale: 'warning', waiting_for_secrets: 'warning',
    unreachable: 'attention', invalid: 'attention'};

const fold = (title, children) => element('details', 'fold', [element('summary', '', [title]), ...children]);
const block = text => element('pre', 'payload', [text]);
const payload = (title, value) => value === null || value === undefined ? [] : [fold(title, [block(json(value))])];

function externalLink(text, url) {
    const link = element('a', 'link', [text]);
    link.href = url; link.target = '_blank'; link.rel = 'noreferrer';
    return link;
}
function resultList(lines, limit = lines.length) {
    const items = lines.slice(0, limit).map(({text, url}) => {
        if (!url?.startsWith('https://')) return element('li', '', [text]);
        return element('li', '', [externalLink(text, url)]);
    });
    if (lines.length > limit) items.push(element('li', '', ['+' + (lines.length - limit) + ' more']));
    return element('ul', 'result-lines', items);
}
export function instancesPanel(instances, openInstance) {
    return element('div', 'panel', [element('div', 'resource-list', instances.map(item => {
        const activity = item.last_at ? 'last activity ' + formatAge(item.last_at) : 'no activity reported';
        const open = element('button', 'button secondary', ['View runs']);
        open.type = 'button';
        open.setAttribute('aria-label', 'View runs of ' + item.name);
        open.addEventListener('click', () => openInstance(item.name));
        return element('article', 'resource-row instance', [
            element('div', 'row-info', [
                element('strong', '', [item.name]),
                element('small', '', [[activity, item.last_outcome, ...item.details].filter(Boolean).join(' · ')]),
                ...(item.error ? [element('small', 'reason', [item.error])] : []),
                ...(item.result.length ? [element('small', '', ['Latest run that did something, ' + formatAge(item.result_at)]), resultList(item.result, RESULT_LINES)] : []),
            ]),
            element('span', 'run-status ' + (instanceGroups[item.state] ?? 'other'), [item.state.replaceAll('_', ' ')]),
            open,
        ]);
    }))]);
}

// Reports are written by the instances: sections in their order, text as is, https links only.
const tones = {ok: 'completed', warn: 'warning', bad: 'attention'};
function reportItem({text, detail, url, tone}) {
    const title = url?.startsWith('https://') ? externalLink(text, url) : element('span', '', [text]);
    return element('li', 'report-item ' + (tones[tone] ?? ''), [title, ...(detail ? [element('small', '', [detail])] : [])]);
}
const reportItems = items => element('ul', 'report-items', items.map(reportItem));
function report({instance, error, title, at, summary, sections}) {
    if (error) return element('p', 'callout', ['Report of ' + instance + ' could not be loaded: ' + error]);
    try {
        return element('article', 'report', [
            element('h2', '', [title]),
            element('p', 'help', [instance + ' · ' + formatAge(at)]),
            ...(summary ? [element('p', 'report-summary', [summary])] : []),
            ...sections.map(section => element('section', 'panel', [
                element('div', 'toolbar', [element('h3', '', [section.title]), element('span', 'results-count', [String(section.items.length)])]),
                ...(section.note ? [element('p', 'help report-note', [section.note])] : []),
                ...(section.items.length ? [reportItems(section.items.slice(0, SECTION_ITEMS))] : [element('p', 'help report-note', ['Nothing here.'])]),
                ...(section.items.length > SECTION_ITEMS ? [fold((section.items.length - SECTION_ITEMS) + ' more', [reportItems(section.items.slice(SECTION_ITEMS))])] : []),
            ])),
        ]);
    } catch {
        return element('p', 'callout', ['Report of ' + instance + ' is not in the expected format.']);
    }
}
export const reportsView = reports => reports.map(report);

const speakers = {assistant: 'Agent', tool: 'Tool call', result: 'Tool result', error: 'Error', stderr: 'stderr', stdout: 'stdout', note: 'Note'};
function conversation(transcript) {
    return element('ol', 'conversation', transcript.map(({role, text}) =>
        element('li', 'message ' + (Object.hasOwn(speakers, role) ? role : 'note'),
            [element('strong', '', [speakers[role] ?? role]), block(text)])));
}
function observed(observations) {
    const {transcript, tool_calls: tools, engine_model: model, engine_duration_ms: duration} = observations;
    const facts = [model, duration !== null && duration !== undefined && 'engine time ' + formatDuration(duration)].filter(Boolean);
    return [
        ...(facts.length ? [element('small', '', [facts.join(' · ')])] : []),
        ...(transcript?.length ? [fold('Interactions (' + count(transcript, 'message') + ')', [conversation(transcript)])]
            : [element('p', 'help', ['No interactions recorded: the engine transcript is off, or the attempt produced none.'])]),
        ...(tools?.length ? [fold(count(tools, 'tool call'), [element('ul', 'result-lines', tools.map(tool => element('li', '',
            [[tool.tool, tool.status, tool.duration_ms !== null && formatDuration(tool.duration_ms)].filter(Boolean).join(' · ')])))])] : []),
    ];
}
function attemptTime({startedAt, endedAt}) {
    const elapsed = Date.parse(endedAt) - Date.parse(startedAt);
    return Number.isNaN(elapsed) ? null : formatDuration(elapsed);
}
// What a host knows about one step: each attempt (time, error, interactions), then the output.
export function stepDetail({attempts, output}) {
    return [
        ...attempts.map((attempt, index) => element('div', 'attempt', [
            element('small', attempt.failure ? 'reason' : '', [['Attempt ' + (index + 1), attempt.status, attempt.model, attempt.fallback === true && 'fallback model', attemptTime(attempt),
                Number.isInteger(attempt.code) && 'exit code ' + attempt.code, attempt.failure].filter(Boolean).join(' · ')]),
            ...(attempt.observations ? observed(attempt.observations) : []),
            ...(attempt.observationsError ? [element('small', 'reason', [attempt.observationsError])] : []),
        ])),
        ...payload('Output', output),
    ];
}
function logSection({title, lines, truncated, error}) {
    if (error) return element('p', 'reason', [title + ': ' + error]);
    return fold(title + ' (' + count(lines, 'line') + (truncated ? ', truncated' : '') + ')',
        [lines.length ? block(lines.join('\n')) : element('p', 'help', ['No line found.'])]);
}
export function runDetail({input, result, result_lines: lines, source, logs}) {
    return [
        ...(lines.length ? [element('div', '', [element('strong', '', ['Result']), resultList(lines)])] : []),
        element('div', 'folds', [
            ...payload('Workflow input', input),
            ...payload('Workflow result (JSON)', result),
            ...(source ? [fold('Workflow code: ' + source.file, [
                element('p', 'help', ['Code deployed now. This run may have used an earlier version.']), block(source.text)])] : []),
            ...logs.map(logSection),
        ]),
    ];
}
