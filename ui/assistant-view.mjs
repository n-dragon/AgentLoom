// Conversation with the assistant of the host (assistantReady, askAssistant). It proposes; only Apply changes the workspace.
import {element} from './dom.mjs';
import {applyProposal, proposedChanges} from './workspace.mjs';

const examples = ['What ran since yesterday, and what needs my attention?', 'What does each instance do?', 'Why did the last failed run fail?', 'Create an agent that reviews a pull request.'];
const actions = {create: ['New', 'completed'], update: ['Change', 'active'], delete: ['Delete', 'attention']};
const secretValue = /-----BEGIN [A-Z ]*PRIVATE KEY|\b(?:sk-|gh[opsu]_|github_pat_|glpat-|xox[abprs]-|AKIA|AIza|eyJ)[A-Za-z0-9_-]{16,}/;
export const holdsSecret = text => secretValue.test(text);

// The questions written by the console are in English; the answer is in the language of the browser.
function explain(what) {
    const code = navigator.language.split('-')[0];
    return 'Explain ' + what + '.' + (code === 'en' ? '' : ' Answer in ' + new Intl.DisplayNames(['en'], {type: 'language'}).of(code) + '.');
}

function button(label, classes, action) {
    const node = element('button', 'button ' + classes, [label]);
    node.type = 'button';
    node.addEventListener('click', action);
    return node;
}
const isEmpty = value => value === null || value.length === 0;
const show = value => isEmpty(value) ? '(none)' : Array.isArray(value) ? value.join('\n') : String(value);
function changeRow(change, title) {
    const [label, tone] = actions[change.action];
    const details = change.fields.filter(({after}) => change.action === 'update' || !isEmpty(after)).map(({name, before, after}) => element('div', 'change-field', [
        element('strong', '', [name.replaceAll('_', ' ')]),
        ...(change.action === 'update' ? [element('del', '', [show(before)])] : []),
        element('span', '', [show(after)]),
    ]));
    return element('li', 'change', [element('span', 'run-status ' + tone, [label]),
        details.length ? element('details', 'fold', [element('summary', '', [title(change.kind) + ' ' + change.id]), ...details])
            : element('span', '', [title(change.kind) + ' ' + change.id])]);
}

/** `{nodes, explain}`: the panel, and a question asked from elsewhere on the console. */
export function assistantView(host, {workspace, page, title, apply, download, openRun}) {
    const messages = []; // {role, text, proposal, applied}, as the assistant receives them
    let waiting = false;
    const log = element('div', 'chat-log');
    log.setAttribute('role', 'log');
    const input = element('textarea');
    input.id = 'assistant-input'; input.required = true;
    input.placeholder = 'Ask what a run did, why it failed, or describe what you want to configure';
    const label = element('label', '', ['Message']);
    label.htmlFor = input.id;
    const send = element('button', 'button primary', ['Send']);
    const restart = button('New conversation', 'secondary', () => {
        if (!confirm('Clear this conversation?')) return;
        messages.length = 0; welcome();
    });
    const alert = element('p', 'reason');
    alert.setAttribute('role', 'alert');
    const warn = text => { alert.textContent = text; alert.hidden = !text; };
    warn('');
    const form = element('form', 'panel chat-form', [label, input, alert,
        element('div', 'actions', [send, button('Explain this page', 'secondary', () => ask(explain('this page'))), restart, element('span', 'help', ['Enter to send, Shift+Enter for a new line. Sent to the model: your definitions, the names of your secrets, and the runs and workflow code it reads.'])])]);

    function welcome() {
        restart.hidden = true;
        log.replaceChildren(element('div', 'chat-examples', examples.map(text => button(text, 'secondary', () => { input.value = text; input.focus(); }))));
    }
    const bubble = (role, children) => element('article', 'chat-message ' + role, [element('strong', '', [role === 'user' ? 'You' : 'Assistant']), ...children]);

    const sourceList = sources => element('p', 'help', ['Read: ', ...sources.flatMap(({instance, submission, code}, index) => [index ? ', ' : '',
        submission ? button(instance + ' run ' + submission.slice(0, 8) + (code == null ? '' : ' (code' + (code && ' ' + code) + ')'), 'link-button', () => openRun(instance, submission)) : instance])]);

    function proposalCard(message) {
        const card = element('div', 'panel proposal');
        const {proposal} = message;
        let reviewed = '';
        function draw() {
            const changes = proposedChanges(workspace(), proposal);
            reviewed = JSON.stringify(changes);
            let problem = null;
            try { applyProposal(workspace(), proposal); } catch (error) { problem = error.message; }
            const files = proposal.files.map(file => element('li', 'change', [element('span', 'run-status', ['File']),
                element('details', 'fold', [element('summary', '', [file.name]), element('pre', 'payload', [file.content])]),
                button('Download', 'secondary', () => download(file.name, file.content, 'text/x-python'))]));
            const footer = [];
            if (message.applied) footer.push(element('strong', 'applied', ['Applied to your definitions']));
            else if (problem) {
                footer.push(element('p', 'reason', ['Cannot be applied: ' + problem]),
                    button('Ask for a correction', 'secondary', () => ask('This proposal cannot be applied. Correct it.\n' + problem)));
            } else if (changes.length) footer.push(button('Apply', 'primary', accept));
            else if (!files.length) footer.push(element('span', 'help', ['Already in your definitions.']));
            card.replaceChildren(element('ul', 'changes', [...(message.applied ? message.changes : changes).map(change => changeRow(change, title)), ...files]),
                ...(footer.length ? [element('div', 'actions', footer)] : []));
        }
        async function accept(event) {
            const changes = proposedChanges(workspace(), proposal);
            if (JSON.stringify(changes) !== reviewed) { // edited since: never overwrite unseen
                draw(); warn('Your definitions changed since this proposal. Review it again.'); return;
            }
            event.target.disabled = true;
            try { await apply(proposal); message.applied = true; message.changes = changes; warn(''); }
            catch (error) { warn(error.message); }
            draw();
        }
        draw();
        return card;
    }
    async function secretNames() {
        // The answer is still useful without them.
        try { return [...new Set((await host.loadSecrets?.() ?? []).flatMap(group => group.names))]; } catch { return []; }
    }
    async function ask(text) {
        if (waiting) {
            if (!input.value) input.value = text;
            warn('An answer is on its way. Send this one next.'); return;
        }
        if (holdsSecret(text)) { warn('This message looks like it contains a secret value. Remove it: the assistant only needs names.'); return; }
        if (holdsSecret(JSON.stringify(workspace()))) { warn('A definition looks like it contains a secret value. Replace it with a secret name before asking.'); return; }
        warn('');
        waiting = send.disabled = restart.disabled = true;
        if (!messages.length) log.replaceChildren();
        const question = {role: 'user', text, proposal: null, applied: false};
        messages.push(question);
        const mine = bubble('user', [element('p', 'chat-text', [text])]);
        const pending = element('p', 'help chat-pending', ['Working… it may read several runs, which can take a few minutes. You can visit other pages meanwhile.']);
        log.append(mine, pending);
        pending.scrollIntoView({block: 'nearest'});
        const fromInput = input.value.trim() === text;
        if (fromInput) input.value = '';
        try {
            const answer = await host.askAssistant({
                messages: messages.map(({role, text: said, proposal, applied}) => ({role, text: said, proposal, applied})),
                workspace: workspace(), secrets: await secretNames(), page: page(), time_zone: Intl.DateTimeFormat().resolvedOptions().timeZone});
            const message = {role: 'assistant', text: answer.reply, proposal: answer.proposal, applied: false};
            const reply = bubble('assistant', [
                ...(answer.forgotten ? [element('p', 'help', ['The conversation is long: the ' + answer.forgotten + ' oldest messages were not read.'])] : []),
                element('p', 'chat-text', [answer.reply]), ...(answer.sources?.length ? [sourceList(answer.sources)] : []), ...(answer.proposal ? [proposalCard(message)] : [])]);
            messages.push(message);
            log.append(reply);
            reply.scrollIntoView({block: 'nearest'});
        } catch (error) {
            messages.splice(messages.indexOf(question), 1);
            mine.remove();
            if (!input.value) input.value = text; // nothing typed is lost
            if (!messages.length) welcome();
            warn('No answer: ' + error.message);
        } finally {
            pending.remove();
            waiting = send.disabled = restart.disabled = false;
            restart.hidden = !messages.length;
        }
    }
    form.addEventListener('submit', event => { event.preventDefault(); if (input.value.trim()) ask(input.value.trim()); });
    input.addEventListener('keydown', event => {
        if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) { event.preventDefault(); form.requestSubmit(); }
    });
    welcome();
    const body = element('div', 'chat', [log, form]);
    host.assistantReady().then(ready => {
        if (!ready) body.replaceChildren(element('div', 'panel', [element('div', 'empty', [element('h2', '', ['No assistant configured']),
            element('p', '', ['Start ui.assistant and set CONSOLE_ASSISTANT on the console server.'])])]));
    }).catch(error => warn('The assistant could not be reached: ' + error.message));
    return {nodes: [body], explain: what => ask(explain(what))};
}
