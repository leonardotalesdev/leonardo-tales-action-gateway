import { createTaskAllowance, operationId } from './action-allowance.js';
import { classifyAuditSlots } from './audit-slot-classifier.js';
import { readClosedExecution } from './execution-gateway.js';
import { actionAllowanceKind, isProtectedTaskStore, localId, LocalStoreError, taskManifestId } from './local-store.js';
import { isReconciliationRecordId, parseReconciliationDecision } from './reconciliation-record.js';
import { projectManifest, taskStoreIdentity } from './store-manifest.js';
/** A detached observation. Any later pricing must acquire and verify a fresh view. */
export async function readProtectedAccounting(store, verifyCutover, operationKey) {
    if (!isProtectedTaskStore(store))
        throw new LocalStoreError('invalid-record');
    if (operationKey !== undefined && !localId(operationKey))
        throw new LocalStoreError('invalid-id');
    return store.exclusive(verifyCutover, (scope) => scope.observe(async (view) => {
        const { projectId: _projectId, taskId: _taskId, approverId: _approverId, ...accounting } = await projectProtectedAccounting(view, store.projectId, operationKey);
        return Object.freeze(accounting);
    }));
}
/** Calculate allowance and capacity from the same live protected view. */
export async function projectProtectedAccounting(view, projectId, operationKey) {
    const { state, inheritedHeld, inheritedJournalLength } = view;
    const journal = view.journal();
    const manifest = await state.read(actionAllowanceKind, taskManifestId);
    if (!manifest)
        throw new LocalStoreError('corrupt-record');
    const { configuration, storeGeneration } = projectManifest(manifest, projectId, state.checksumFor);
    if (storeGeneration === null)
        throw new LocalStoreError('corrupt-record');
    const { operations, outstandingBytes } = await classifyAuditSlots({
        state, journal, projectId, storeGeneration, inheritedHeld, inheritedJournalLength,
    });
    const { taskId } = taskStoreIdentity(configuration.task.id);
    const allowance = createTaskAllowance(projectId, taskId, configuration.task.cap, configuration);
    const rows = [];
    const decisions = new Map();
    const nativeExecutions = new Set();
    for (const row of await state.list(actionAllowanceKind)) {
        if (row.id === taskManifestId) {
            rows.push(row);
            continue;
        }
        if (isReconciliationRecordId(row.id)) {
            // The classifier verified decision identity, the historical proof and any required event.
            const payload = parseReconciliationDecision(row);
            decisions.set(payload.qualification.operationKey, { ...row, payload });
            rows.push(row);
            continue;
        }
        const slots = operations.get(row.id);
        let accountingRow = row;
        if (slots) {
            // Preserve the actual marked evidence used by the classifier. The
            // released allowance parser accepts the historical operation fields.
            const { auditCapacityPlan: _, ...payload } = row.payload;
            accountingRow = { ...row, payload };
        }
        const operation = allowance.parseOperation(accountingRow);
        if (slots?.terminal === 'native') {
            nativeExecutions.add(operation.binding.executionId);
        }
        else if (inheritedHeld.has(row.id) && operation.binding) {
            const closed = await readClosedExecution(state, operation.binding, operation.digestVersion);
            // Inherited holds carry no I1 slot proof of native closure. A future
            // cutover verifier must establish the historical terminal disposition
            // before this path can surface settlement or a confirmed release.
            if (closed?.status === 'confirmed-success' || (closed?.status === 'confirmed-failure' && closed.effect === 'not-performed')) {
                throw new LocalStoreError('corrupt-record');
            }
        }
        rows.push(accountingRow);
    }
    const accountingState = {
        ...state,
        read(kind, id) {
            if (kind === 'gateway-attempts' && !nativeExecutions.has(id))
                return Promise.resolve(null);
            return state.read(kind, id);
        },
    };
    const { totals, selected } = await allowance.snapshot(accountingState, operationKey, decisions, rows);
    return Object.freeze({
        projectId, taskId, approverId: configuration.approverId,
        journalBytes: journal.byteLength,
        outstandingBytes,
        totals: Object.freeze(totals),
        selected: selected && Object.freeze({
            value: Object.freeze(selected.value),
            result: selected.result && Object.freeze(selected.result),
        }),
        slots: operationKey === undefined ? null : operations.get(operationId(operationKey)) ?? null,
    });
}
