import { checkedWorkspace } from './workspace.mjs';

// Host storage port: the UI validates and presents snapshots, but the host
// controls storage, authorization, concurrency across clients and failure policy.
export async function openWorkspace(adapter) {
    let current = structuredClone(checkedWorkspace(await adapter.loadWorkspace()));
    let saving = false;
    return {
        get snapshot() { return structuredClone(current); },
        async save(update) {
            if (saving) throw new Error('Another save is in progress. Try again.');
            saving = true;
            try {
                const next = structuredClone(checkedWorkspace(update(structuredClone(current))));
                await adapter.saveWorkspace(structuredClone(next));
                current = next;
                return structuredClone(current);
            } finally { saving = false; }
        },
    };
}
