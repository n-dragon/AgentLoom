// Secrets page of a host with a store (loadSecrets, saveSecret, deleteSecret). Values are write-only.
import {element} from './dom.mjs';

const input = (id, props) => Object.assign(element('input'), {id, required: true, autocomplete: 'off', spellcheck: false, ...props});
function field(label, control, help) {
    const title = element('label', '', [label]);
    title.htmlFor = control.id;
    return element('div', 'field', [title, control, ...(help ? [element('p', 'help', [help])] : [])]);
}
function action(label, name, classes, run) {
    const node = element('button', 'button secondary ' + classes, [label]);
    node.type = 'button';
    node.setAttribute('aria-label', label + ' ' + name);
    node.addEventListener('click', run);
    return node;
}
// `suggested`: secret names the definitions refer to.
export function secretsView(host, suggested, notify) {
    const target = element('select');
    target.id = 'secret-target'; target.required = true;
    const known = element('datalist');
    known.id = 'secret-names';
    const name = input('secret-name', {placeholder: 'OPENROUTER_API_KEY', pattern: '[A-Za-z_][A-Za-z0-9_]*', maxLength: 128,
        title: 'Letters, digits and underscores, not starting with a digit'});
    name.setAttribute('list', known.id);
    const value = input('secret-value', {type: 'password', autocomplete: 'new-password'});
    const save = element('button', 'button primary', ['Save secret']);
    const form = element('form', 'panel secret-form', [
        element('div', 'secret-fields', [field('Used by', target), field('Name', name), field('Value', value, 'Never shown again after saving.'), known]), save]);
    const list = element('div', 'panel');

    function row(group, secret) {
        return element('article', 'resource-row', [
            element('div', 'row-info', [element('strong', '', [secret]), element('small', '', [group])]),
            element('div', 'actions', [
                action('Replace', secret + ' of ' + group, '', () => { target.value = group; name.value = secret; value.value = ''; value.focus(); }),
                action('Delete', secret + ' of ' + group, 'danger', async () => {
                    if (!confirm('Delete ' + secret + ' of ' + group + '?')) return;
                    await change(() => host.deleteSecret(group, secret), 'Deleted ' + secret + ' of ' + group + '.');
                }),
            ]),
        ]);
    }
    async function load() {
        const groups = await host.loadSecrets();
        form.hidden = groups === null;
        if (groups === null) { list.replaceChildren(element('div', 'empty', [element('h2', '', ['No secret store configured']), element('p', '', ['Set CONSOLE_SECRETS on the console server.'])])); return; }
        const chosen = target.value;
        target.replaceChildren(...groups.map(group => Object.assign(element('option', '', [group.target]), {value: group.target})));
        if (chosen) target.value = chosen;
        known.replaceChildren(...[...new Set([...suggested, ...groups.flatMap(group => group.names)])].sort()
            .map(item => Object.assign(element('option'), {value: item})));
        const rows = groups.flatMap(group => group.error ? [element('p', 'callout', ['Secrets of ' + group.target + ' could not be read: ' + group.error])]
            : group.names.map(secret => row(group.target, secret)));
        list.replaceChildren(...(rows.length ? [element('div', 'resource-list', rows)]
            : [element('div', 'empty', [element('h2', '', ['No secrets yet']), element('p', '', ['Secrets set at deployment are not listed here.'])])]));
    }
    async function change(run, done) {
        save.disabled = true;
        try { await run(); }
        catch (error) { notify(error.message, true); return false; }
        finally { save.disabled = false; }
        notify(done);
        await load().catch(error => notify(done + ' The list could not be refreshed: ' + error.message, true));
        return true;
    }
    form.addEventListener('submit', async event => {
        event.preventDefault();
        if (save.disabled) return;
        const [group, secret] = [target.value, name.value.trim()];
        if (await change(() => host.saveSecret(group, secret, value.value), 'Saved ' + secret + ' for ' + group + '.')) { name.value = ''; value.value = ''; }
    });
    load().catch(error => { list.replaceChildren(element('p', 'callout', ['Secrets could not be loaded: ' + error.message])); });
    return [...(host.secretsNote ? [element('p', 'callout', [host.secretsNote])] : []), form, list];
}
