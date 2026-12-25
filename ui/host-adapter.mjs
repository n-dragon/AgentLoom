// The deployment host can replace this same-origin module with its own adapter.
// No browser storage, endpoint or database is mandated by the UI.
import { emptyWorkspace } from './workspace.mjs';

export const hostAdapter = {
    label: 'In-memory workspace',
    description: 'Export your configuration before leaving.',
    ephemeral: true, // Warn before leaving with changes that were not exported.
    async loadWorkspace() { return emptyWorkspace(); },
    async saveWorkspace(_workspace) { /* Default: ephemeral session only. */ },
    // Optional: async loadRunsReport() { return an authorized runs-report JSON snapshot; }
};
