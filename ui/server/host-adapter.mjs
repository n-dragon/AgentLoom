// Adapter of the console host in ui/server: runs of every instance, no storage for definitions, write-only secrets.
import { emptyWorkspace } from './workspace.mjs';

async function read(path, options) {
    const response = await fetch(path, options);
    if (response.status === 401) throw new Error('Session expired. Reload the page to sign in.');
    const body = await response.json();
    if (!response.ok) throw new Error(body.error);
    return body;
}
const secretPath = (target, name) => '/api/secrets/' + encodeURIComponent(target) + '/' + encodeURIComponent(name);
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
// One run per question. It keeps going on the instance: a missed poll is not a failure until five in a row.
async function askAssistant(question) {
    const {id} = await read('/api/assistant', {method: 'POST', body: JSON.stringify(question)});
    for (let missed = 0; ;) {
        await wait(2000);
        try {
            const {done, error, answer} = await read('/api/assistant/' + id);
            if (error) throw Object.assign(new Error(error), {final: true});
            if (done) return answer;
            missed = 0;
        } catch (error) { if (error.final || ++missed === 5) throw error; }
    }
}
export const hostAdapter = {
    label: 'Connected instances',
    description: 'Definitions are not saved: export them before leaving.',
    ephemeral: true,
    signOutUrl: '/logout',
    async loadWorkspace() { return emptyWorkspace(); },
    async saveWorkspace(_workspace) { /* This host stores nothing. */ },
    loadRunsReport: () => read('/api/runs-report'),
    loadInstances: () => read('/api/instances'),
    loadReports: () => read('/api/reports'),
    secretsNote: 'A secret saved here replaces the one set at deployment; deleting it restores that one. Instances read the change within about two minutes, for their next attempts.',
    loadSecrets: () => read('/api/secrets'),
    saveSecret: (target, name, value) => read(secretPath(target, name), {method: 'PUT', body: JSON.stringify({value})}),
    deleteSecret: (target, name) => read(secretPath(target, name), {method: 'DELETE'}),
    assistantReady: async () => (await read('/api/assistant')).ready,
    askAssistant,
    loadRunDetail: run => read('/api/runs/' + encodeURIComponent(run.instance) + '/' + encodeURIComponent(run.submission_id)
        + (run.ended_at ? '?ended_at=' + encodeURIComponent(run.ended_at) : '')),
};
