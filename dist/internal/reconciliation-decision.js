import { createTaskAllowance } from './action-allowance.js';
import { auditCapacitySlots, canAppendAuditCapacity, validateAuditCapacityEvent } from './audit-capacity.js';
import { operationReader, proposalObservationIds } from './audit-slot-classifier.js';
import { computeSnapshotChecksum as digest, currentDigestVersion } from './digest.js';
import { createExecutionAuditStore, planExecutionAuditAppend, readExecutionAudit, validateExecutionAuditEvent } from './execution-audit.js';
import { actionAllowanceKind, isPairedReconciliationStore, isProtectedTaskStore, localTimestamp, taskManifestId, LocalStoreError } from './local-store.js';
import { projectProtectedAccounting } from './protected-accounting.js';
import { reconstructReconciliationSubject } from './reconciliation.js';
import { isReconciliationRecordId, normalizeQualification, parseReconciliationDecision, qualificationDigest, reconciliationDecisionId, reconciliationEventId, sameQualification } from './reconciliation-record.js';
import { projectManifest, taskStoreIdentity } from './store-manifest.js';
export class ReconciliationDecisionError extends Error {
    code;
    constructor(code) {
        super(code);
        this.code = code;
    }
}
function refuse(code) { throw new ReconciliationDecisionError(code); }
function auditReferencesDecision(event) {
    return event.type === 'reconciliation-decision-qualified'
        || (event.subjectRef?.kind === 'artifact' && typeof event.subjectRef.id === 'string'
            && isReconciliationRecordId(event.subjectRef.id));
}
export function hasReconciliationData(rows, auditText) {
    if (rows.some((row) => isReconciliationRecordId(row.id)))
        return true;
    // Keep legacy receipt behavior on unrelated malformed audit data. A recognizable R3
    // observation still requires chain verification, even if its decision row is absent.
    if (!auditText.includes('reconciliation-') && !auditText.includes('\\'))
        return false;
    return auditText.split('\n').some((line) => {
        try {
            const event = JSON.parse(line)?.event;
            return event != null && auditReferencesDecision(event);
        }
        catch {
            return /"type"\s*:\s*"reconciliation-decision-qualified"/.test(line);
        }
    });
}
function projectStoredManifest(state, projectId, row) {
    try {
        return projectManifest(row, projectId, (version) => state.checksumFor(version));
    }
    catch (error) {
        if (error instanceof LocalStoreError)
            throw error;
        refuse('corrupt-record');
    }
}
async function readManifest(state, projectId) {
    const row = await state.read(actionAllowanceKind, taskManifestId);
    if (!row)
        refuse('corrupt-record');
    return projectStoredManifest(state, projectId, row);
}
export function qualificationEvent(record, runId) {
    const { qualification: q, qualificationDigest: checksum } = record.payload;
    return validateExecutionAuditEvent({
        schemaVersion: 'execution-audit-event/v0.1', id: reconciliationEventId(record.id),
        projectId: q.projectId, taskId: q.taskId, runId, actorId: q.actorId, occurredAt: q.qualifiedAt,
        type: 'reconciliation-decision-qualified', observationCode: `${q.outcome}:${checksum}`,
        subjectRef: { kind: 'artifact', id: record.id, revision: 1 },
    });
}
function verifyQualificationEvents(history, expected) {
    const byId = new Map([...expected.values()].map((entry) => [entry.event.id, entry]));
    const seen = new Set();
    for (const { event } of history) {
        const association = byId.get(event.id);
        if (!association && !auditReferencesDecision(event))
            continue;
        if (!association || JSON.stringify(association.event) !== JSON.stringify(event) || seen.has(event.subjectRef.id))
            refuse('corrupt-record');
        seen.add(event.subjectRef.id);
    }
    for (const [id, { required }] of expected) {
        if (required && !seen.has(id))
            refuse('corrupt-record');
    }
}
function matchesSubject(q, proof) {
    const { subject, subjectDigest } = proof.result;
    return q.projectId === subject.projectId && q.taskId === subject.taskId && q.operationKey === subject.operationKey
        && q.attemptId === subject.attemptId && q.attemptId === subject.binding.executionId
        && q.executionIdentity === subject.binding.executionIdentity && q.subjectDigest === subjectDigest;
}
async function reconstructObservedSubject(state, audit, projectId, operationKey, runRevision, parseOperation) {
    // R1 deliberately collapses history failures. The host boundary still needs to
    // distinguish strict store-read failures from structurally invalid history.
    let readFailure;
    function remember(error) {
        readFailure = error;
        throw error;
    }
    const proof = await reconstructReconciliationSubject({
        read: (kind, id) => state.read(kind, id).catch(remember),
        checksumFor(version) {
            try {
                return state.checksumFor(version);
            }
            catch (error) {
                return remember(error);
            }
        },
    }, audit, projectId, operationKey, runRevision, parseOperation);
    if (readFailure !== undefined)
        throw readFailure;
    return proof;
}
function* decisionRecords(rows, projectId, taskId, storeGeneration) {
    const operations = new Set();
    const requests = new Set();
    const attempts = new Set();
    for (const row of rows) {
        if (!isReconciliationRecordId(row.id))
            continue;
        let payload;
        try {
            payload = parseReconciliationDecision(row);
        }
        catch {
            refuse('corrupt-record');
        }
        const q = payload.qualification;
        if (q.projectId !== projectId || q.taskId !== taskId || q.storeGeneration !== storeGeneration
            || operations.has(q.operationKey) || attempts.has(q.attemptId) || requests.has(q.requestId))
            refuse('corrupt-record');
        operations.add(q.operationKey);
        attempts.add(q.attemptId);
        requests.add(q.requestId);
        yield Object.freeze({ ...row, payload });
    }
}
async function readDecisions(state, history, projectId, rows, journal) {
    const decisions = new Map();
    const events = new Map();
    const hasData = journal
        ? rows.some((row) => isReconciliationRecordId(row.id)) || journal.some(({ event }) => auditReferencesDecision(event))
        : hasReconciliationData(rows, history);
    if (!hasData)
        return { decisions, events };
    const manifest = await readManifest(state, projectId);
    if (manifest.storeGeneration === null)
        refuse('corrupt-record');
    const { taskId } = taskStoreIdentity(manifest.configuration.task.id);
    const audit = { read: async () => history };
    const verifiedJournal = journal ?? readExecutionAudit(history, projectId);
    const reconstruct = journal ? reconstructObservedSubject : reconstructReconciliationSubject;
    for (const record of decisionRecords(rows, projectId, taskId, manifest.storeGeneration)) {
        const { qualification: q, runRevisionAtQualification, phase } = record.payload;
        // Verify the recorded historical prefix. A prospective finalization separately
        // compares the live token, so a qualification cannot apply to an advanced Run.
        const proof = await reconstruct(state, audit, projectId, q.operationKey, runRevisionAtQualification);
        if (proof.status !== 'eligible' || proof.result.observedPrefix !== 'reconciliation-required'
            || !matchesSubject(q, proof) || proof.result.expectedState !== q.expectedState
            || proof.historicalFloor > q.qualifiedAt)
            refuse('corrupt-record');
        events.set(record.id, { event: qualificationEvent(record, proof.result.subject.binding.runId), required: phase === 'applied' });
        decisions.set(q.operationKey, record);
    }
    verifyQualificationEvents(verifiedJournal, events);
    return { decisions, events };
}
/** Callers consuming an existing decision must provide a fenced, durable state observation. */
export async function readReconciliationDecisions(state, audit, projectId, rows) {
    return (await readDecisions(state, await audit.read(), projectId, rows ?? await state.list(actionAllowanceKind))).decisions;
}
function matchesRequest(q, request) {
    return q.requestId === request.requestId && q.actorId === request.actorId && q.operationKey === request.operationKey
        && q.evidenceRef.id === request.evidenceRef.id && q.evidenceRef.revision === request.evidenceRef.revision;
}
function checkedQualification(value) {
    try {
        return normalizeQualification(value);
    }
    catch {
        refuse('invalid-qualification');
    }
}
function sampleClock(now) {
    let sampled;
    try {
        sampled = now();
    }
    catch {
        refuse('invalid-clock');
    }
    if (!localTimestamp(sampled))
        refuse('invalid-clock');
    return sampled;
}
function qualifiedRecord(q, runRevision) {
    return Object.freeze({
        kind: actionAllowanceKind, id: reconciliationDecisionId(q), projectId: q.projectId, revision: 1,
        digestVersion: currentDigestVersion,
        payload: Object.freeze({
            schemaVersion: 'reconciliation-decision/v1', phase: 'qualified', appliedAt: null,
            qualification: q, qualificationDigest: qualificationDigest(q), runRevisionAtQualification: runRevision,
        }),
    });
}
function appliedRecord(qualified, start, now) {
    const final = sampleClock(now);
    if (final < start || final < qualified.payload.qualification.qualifiedAt)
        refuse('invalid-clock');
    return Object.freeze({ ...qualified, revision: 2,
        payload: Object.freeze({ ...qualified.payload, phase: 'applied', appliedAt: final }),
    });
}
function findPrior(decisions, requestId, matches) {
    const prior = [...decisions.values()].find((row) => row.payload.qualification.requestId === requestId);
    if (prior && !matches(prior.payload.qualification))
        refuse('request-conflict');
    return prior;
}
function requireUnoccupied(decisions, operationKey, attemptId, decisionId) {
    if (decisions.has(operationKey) || (attemptId !== undefined && [...decisions.values()].some((row) => row.id === decisionId || row.payload.qualification.attemptId === attemptId)))
        refuse('attempt-conflict');
}
async function verifyAllowance(port, allowance, decisions, rows) {
    try {
        await allowance.snapshot(port, undefined, decisions, rows);
    }
    catch (error) {
        if (error instanceof LocalStoreError)
            throw error;
        refuse('corrupt-record');
    }
}
export function createReconciliationDecisionKernel({ store, now, checkMode }) {
    if (!isPairedReconciliationStore(store) || typeof now !== 'function')
        refuse('invalid-qualification');
    const { projectId, state, audit } = store;
    const qualifications = new WeakMap();
    function issue(value) {
        const q = checkedQualification(value);
        const handle = Object.freeze(Object.create(null));
        qualifications.set(handle, q);
        return handle;
    }
    async function readFencedDecisions(port, verifyJournal = false) {
        const stateRows = await port.list(actionAllowanceKind);
        const hasDecisions = stateRows.some((row) => isReconciliationRecordId(row.id));
        if (hasDecisions)
            await port.syncDecisionDirectory();
        const history = await audit.read();
        const rows = hasDecisions ? await port.list(actionAllowanceKind) : stateRows;
        const journal = verifyJournal ? readExecutionAudit(history, projectId) : undefined;
        return { history, rows, ...await readDecisions(port, history, projectId, rows, journal) };
    }
    async function validateStore(originalTaskId) {
        return state.exclusive(async (port) => {
            await checkMode?.();
            const row = await port.read(actionAllowanceKind, taskManifestId);
            if (!row) {
                for (const kind of [actionAllowanceKind, 'tasks', 'runs', 'execution', 'proposals',
                    'approval-requests', 'approval-decisions', 'gateway-attempts']) {
                    if ((await port.list(kind)).length)
                        refuse('corrupt-record');
                }
                if (await audit.read())
                    refuse('corrupt-record');
                refuse('store-not-found');
            }
            const manifest = projectStoredManifest(port, projectId, row);
            if (manifest.configuration.task.id !== originalTaskId)
                refuse('corrupt-record');
            if (manifest.storeGeneration === null)
                refuse('promotion-required');
            return manifest.storeGeneration;
        });
    }
    async function observe(request) {
        return state.exclusive(async (port) => {
            await checkMode?.();
            const manifest = await readManifest(port, projectId);
            if (manifest.storeGeneration === null)
                refuse('promotion-required');
            if (manifest.storeGeneration !== request.storeGeneration)
                refuse('stale-state');
            const { configuration } = manifest;
            const { taskId } = taskStoreIdentity(configuration.task.id);
            const allowance = createTaskAllowance(projectId, taskId, configuration.task.cap, configuration);
            const { history, rows, decisions } = await readFencedDecisions(port, true);
            await verifyAllowance(port, allowance, decisions, rows);
            const prior = findPrior(decisions, request.requestId, (q) => matchesRequest(q, request));
            if (prior?.payload.phase === 'applied')
                return Object.freeze({ status: 'replayed', record: prior });
            if (!prior)
                requireUnoccupied(decisions, request.operationKey);
            const proof = await reconstructObservedSubject(port, { read: async () => history }, projectId, request.operationKey);
            if (proof.status !== 'eligible') {
                if (proof.reason === 'invalid-history')
                    refuse('corrupt-record');
                refuse(prior && proof.reason === 'unsupported-prefix' ? 'stale-state' : 'ineligible');
            }
            if (proof.result.observedPrefix !== 'reconciliation-required')
                refuse('ineligible');
            if (prior) {
                const q = prior.payload.qualification;
                if (!matchesSubject(q, proof) || q.expectedState !== proof.result.expectedState)
                    refuse('stale-state');
            }
            else {
                requireUnoccupied(decisions, request.operationKey, proof.result.subject.attemptId);
            }
            return Object.freeze({ status: 'eligible', result: proof.result });
        });
    }
    async function applyDecision(handle, diagnoseHistory) {
        const q = handle !== null && typeof handle === 'object' ? qualifications.get(handle) : undefined;
        if (!q)
            refuse('invalid-qualification');
        return state.exclusive(async (port) => {
            await checkMode?.();
            const manifest = await readManifest(port, projectId);
            if (manifest.storeGeneration === null)
                refuse('promotion-required');
            const { configuration } = manifest;
            const { taskId } = taskStoreIdentity(configuration.task.id);
            const allowance = createTaskAllowance(projectId, taskId, configuration.task.cap, configuration);
            const id = reconciliationDecisionId(q);
            const stored = await readFencedDecisions(port, diagnoseHistory);
            const prior = findPrior(stored.decisions, q.requestId, (storedQ) => sameQualification(storedQ, q));
            if (prior?.payload.phase === 'applied') {
                await verifyAllowance(port, allowance, stored.decisions);
                return Object.freeze({ status: 'replayed', record: prior });
            }
            if (!prior)
                requireUnoccupied(stored.decisions, q.operationKey, q.attemptId, id);
            if (q.projectId !== projectId || q.taskId !== taskId)
                refuse('binding-mismatch');
            if (q.storeGeneration !== manifest.storeGeneration)
                refuse('stale-state');
            const compareCurrent = async (history) => {
                const current = await readManifest(port, projectId);
                if (current.storeGeneration !== q.storeGeneration)
                    refuse('stale-state');
                const reconstruct = diagnoseHistory ? reconstructObservedSubject : reconstructReconciliationSubject;
                const proof = await reconstruct(port, { read: async () => history }, projectId, q.operationKey);
                if (proof.status !== 'eligible' || proof.result.observedPrefix !== 'reconciliation-required') {
                    if (diagnoseHistory && proof.status === 'ineligible' && proof.reason === 'invalid-history')
                        refuse('corrupt-record');
                    refuse(prior && proof.status === 'ineligible' && proof.reason === 'unsupported-prefix' ? 'stale-state' : 'ineligible');
                }
                if (!matchesSubject(q, proof))
                    refuse('binding-mismatch');
                if (proof.result.expectedState !== q.expectedState)
                    refuse('stale-state');
                return proof;
            };
            if (!diagnoseHistory)
                readExecutionAudit(stored.history, projectId);
            const proof = await compareCurrent(stored.history);
            const start = sampleClock(now);
            if (q.qualifiedAt < proof.historicalFloor || q.qualifiedAt > start)
                refuse('invalid-clock');
            await verifyAllowance(port, allowance, stored.decisions);
            const qualified = prior ?? qualifiedRecord(q, proof.runRevision);
            if (!prior)
                await port.createDecision(qualified);
            stored.decisions.set(q.operationKey, qualified);
            const event = qualificationEvent(qualified, proof.result.subject.binding.runId);
            stored.events.set(id, { event, required: false });
            await createExecutionAuditStore(audit, projectId).append(event, (journal) => verifyQualificationEvents(journal, stored.events));
            stored.events.set(id, { event, required: true });
            const finalHistory = await audit.read();
            verifyQualificationEvents(readExecutionAudit(finalHistory, projectId), stored.events);
            const verified = await compareCurrent(finalHistory);
            if (verified.runRevision !== qualified.payload.runRevisionAtQualification)
                refuse('stale-state');
            const current = await port.read(actionAllowanceKind, id);
            if (!current || digest(current) !== digest(qualified))
                refuse('corrupt-record');
            await verifyAllowance(port, allowance, stored.decisions);
            const applied = appliedRecord(qualified, start, now);
            await port.applyDecision(applied);
            return Object.freeze({ status: 'applied', record: applied });
        });
    }
    async function apply(handle) {
        return (await applyDecision(handle, false)).record;
    }
    function applyWithDisposition(handle) {
        return applyDecision(handle, true);
    }
    return Object.freeze({ validateStore, observe, issuer: Object.freeze({ issue }),
        adjudicator: Object.freeze({ apply, applyWithDisposition }),
    });
}
function verifyVisibleExtension(journal, witnessed, proof, q, prior) {
    if (!journal.subarray(0, witnessed.byteLength).equals(witnessed))
        refuse('stale-state');
    if (journal.byteLength === witnessed.byteLength)
        return;
    const { binding } = proof.result.subject;
    const proposalIds = new Set(proposalObservationIds(binding.proposalRef.id));
    const decisionId = reconciliationDecisionId(q);
    const eventId = reconciliationEventId(decisionId);
    // Storage verified the chain. A visible suffix can invalidate the earlier
    // witness, but none of its events can supply new authority under S alone.
    for (const line of journal.subarray(witnessed.byteLength).toString('utf8').trimEnd().split('\n')) {
        const { event } = JSON.parse(line);
        const { kind, id } = event.subjectRef;
        if ((kind === 'proposal' && id === binding.proposalRef.id) || proposalIds.has(event.id))
            refuse('stale-state');
        if (event.id === eventId || (kind === 'artifact' && id === decisionId)) {
            if (!prior || digest(event) !== digest(qualificationEvent(prior, binding.runId)))
                refuse('corrupt-record');
        }
    }
}
/** Price the event from the durable revision 1 and its owner's current paired view. */
async function planQualificationAppend(view, row, witness) {
    const payload = parseReconciliationDecision(row);
    const q = payload.qualification;
    const record = { ...row, payload };
    const bytes = view.journal();
    const journal = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    verifyVisibleExtension(journal, witness.journal, witness.proof, q, record);
    const { slots, selected, outstandingBytes } = await projectProtectedAccounting(view, row.projectId, q.operationKey);
    const binding = selected?.value.binding;
    if (payload.phase !== 'qualified' || selected?.value.phase !== 'held' || selected.result !== null || !binding
        || binding.executionId !== q.attemptId || binding.executionIdentity !== q.executionIdentity)
        refuse('corrupt-record');
    // The classifier verified the decision's historical subject and its exact R3 bindings.
    // Requiring that same Run revision makes that proof current for a new append or application.
    const run = await view.state.read('runs', binding.runId);
    if (run?.revision !== payload.runRevisionAtQualification)
        refuse('stale-state');
    const event = validateAuditCapacityEvent(qualificationEvent(record, binding.runId));
    const plan = planExecutionAuditAppend(journal, row.projectId, event);
    let slotBytes = 0;
    if (slots) {
        if (slots.terminal || slots.result !== 'spent'
            || slots.qualification !== (plan.appendBytes === null ? 'spent' : 'outstanding'))
            refuse('corrupt-record');
        if (plan.appendBytes !== null)
            slotBytes = auditCapacitySlots.qualification;
    }
    else if (!view.inheritedHeld.has(binding.proposalRef.id)) {
        refuse('corrupt-record');
    }
    return canAppendAuditCapacity(journal.byteLength, outstandingBytes, plan.byteLength, slotBytes) ? plan : null;
}
function verifiedReplay(record, projection) {
    const { qualification: q, phase } = record.payload;
    const { slots, selected } = projection;
    const outcome = q.outcome === 'confirmed-effect' ? 'reconciled-effect' : 'reconciled-no-effect';
    if (phase !== 'applied' || selected?.value.phase !== 'held' || selected.value.key !== q.operationKey
        || selected.result?.status !== outcome || digest(selected.result.evidenceRef) !== digest(q.evidenceRef)
        || (slots && (slots.terminal !== 'reconciliation' || slots.qualification !== 'spent')))
        refuse('corrupt-record');
    return Object.freeze({ status: 'replayed', record });
}
/** A paired observation grants exactly one attempt to qualify the original operation. */
export function createProtectedQualificationKernel(store, verifyCutover, now) {
    if (!isProtectedTaskStore(store) || typeof verifyCutover !== 'function' || typeof now !== 'function')
        refuse('invalid-qualification');
    const { projectId } = store;
    async function observe(originalTaskId, input, mode = 'qualify') {
        if (mode !== 'qualify' && mode !== 'apply')
            refuse('invalid-qualification');
        const request = Object.freeze({ ...input, evidenceRef: Object.freeze({ ...input.evidenceRef }) });
        const { taskId } = taskStoreIdentity(originalTaskId);
        async function occupancy(state, generation) {
            const rows = await state.list(actionAllowanceKind);
            const decisions = new Map();
            for (const row of decisionRecords(rows, projectId, taskId, generation))
                decisions.set(row.payload.qualification.operationKey, row);
            return decisions;
        }
        async function readRequest(view) {
            const { state } = view;
            const { configuration, storeGeneration } = await readManifest(state, projectId);
            if (configuration.task.id !== originalTaskId || !storeGeneration)
                refuse('binding-mismatch');
            const projection = await projectProtectedAccounting(view, projectId, request.operationKey);
            const decisions = await occupancy(state, storeGeneration);
            const prior = findPrior(decisions, request.requestId, (q) => matchesRequest(q, request));
            return { configuration, storeGeneration, projection, decisions, prior };
        }
        const observation = await store.exclusive(verifyCutover, (scope) => scope.observe(async (view) => {
            const { state } = view;
            const { configuration, storeGeneration, projection, decisions, prior } = await readRequest(view);
            if (prior?.payload.phase === 'applied') {
                if (mode === 'qualify')
                    refuse('ineligible');
                return verifiedReplay(prior, projection);
            }
            if (!prior)
                requireUnoccupied(decisions, request.operationKey);
            const parse = operationReader(projectId, taskId, configuration);
            const parseOperation = (row) => parse(row).operation;
            const journal = Buffer.from(view.journal());
            const audit = { read: async () => journal.toString('utf8') };
            const proof = await reconstructObservedSubject(state, audit, projectId, request.operationKey, undefined, parseOperation);
            if (proof.status !== 'eligible') {
                if (proof.reason === 'invalid-history')
                    refuse('corrupt-record');
                refuse(prior ? 'stale-state' : 'ineligible');
            }
            if (proof.result.observedPrefix !== 'reconciliation-required')
                refuse('ineligible');
            if (prior) {
                const q = prior.payload.qualification;
                if (!matchesSubject(q, proof) || q.expectedState !== proof.result.expectedState)
                    refuse('stale-state');
            }
            else {
                requireUnoccupied(decisions, request.operationKey, proof.result.subject.attemptId);
            }
            return { status: 'eligible', proof, prior, journal, parseOperation, storeGeneration, cutoverDigest: view.cutoverDigest };
        }));
        if (observation.status === 'replayed')
            return observation;
        const witness = observation;
        let used = false;
        async function qualify(value) {
            if (used)
                refuse('invalid-qualification');
            used = true;
            const q = checkedQualification(value);
            if (!matchesRequest(q, request) || !matchesSubject(q, witness.proof))
                refuse('binding-mismatch');
            if (q.expectedState !== witness.proof.result.expectedState || q.storeGeneration !== witness.storeGeneration)
                refuse('stale-state');
            if (witness.prior && !sameQualification(q, witness.prior.payload.qualification))
                refuse('request-conflict');
            let start;
            const verifyWinner = new ReconciliationDecisionError('stale-state');
            let winner;
            async function revalidate(state, visibleJournal) {
                const current = await readManifest(state, projectId);
                if (current.configuration.task.id !== originalTaskId || current.storeGeneration !== q.storeGeneration)
                    refuse('stale-state');
                const journal = Buffer.from(visibleJournal.buffer, visibleJournal.byteOffset, visibleJournal.byteLength);
                const decisions = await occupancy(state, q.storeGeneration);
                const prior = findPrior(decisions, q.requestId, (candidate) => sameQualification(candidate, q));
                if (prior?.payload.phase === 'applied') {
                    if (mode !== 'apply')
                        refuse('stale-state');
                    // Leave S before another paired acquisition. A writer-exit failure supersedes this signal.
                    winner = prior;
                    throw verifyWinner;
                }
                if (witness.prior && !prior)
                    refuse('stale-state');
                if (!prior)
                    requireUnoccupied(decisions, q.operationKey, q.attemptId, reconciliationDecisionId(q));
                verifyVisibleExtension(journal, witness.journal, witness.proof, q, prior);
                const audit = { read: async () => witness.journal.toString('utf8') };
                const live = await reconstructObservedSubject(state, audit, projectId, q.operationKey, undefined, witness.parseOperation);
                if (live.status === 'ineligible' && live.reason === 'invalid-history')
                    refuse('corrupt-record');
                if (live.status !== 'eligible' || live.result.observedPrefix !== 'reconciliation-required' || !matchesSubject(q, live)
                    || live.result.expectedState !== witness.proof.result.expectedState || live.runRevision !== witness.proof.runRevision)
                    refuse('stale-state');
                if (prior && prior.payload.runRevisionAtQualification !== live.runRevision)
                    refuse('corrupt-record');
                if (q.qualifiedAt < live.historicalFloor)
                    refuse('invalid-clock');
                start = sampleClock(now);
                if (q.qualifiedAt > start)
                    refuse('invalid-clock');
                return prior ?? qualifiedRecord(q, live.runRevision);
            }
            async function finalize(view, durable) {
                const qualified = { ...durable, payload: parseReconciliationDecision(durable) };
                if (start === undefined || view.cutoverDigest !== witness.cutoverDigest)
                    refuse('stale-state');
                if (qualified.payload.phase !== 'qualified' || !sameQualification(qualified.payload.qualification, q)
                    || qualified.payload.runRevisionAtQualification !== witness.proof.runRevision)
                    refuse('corrupt-record');
                const row = await view.state.read(actionAllowanceKind, qualified.id);
                if (!row || digest(row) !== digest(qualified))
                    refuse('corrupt-record');
                // Re-read the persisted event and its owner under the paired durability fence. Even a
                // lawful positive-length plan means the required T9 event is absent at this boundary.
                const plan = await planQualificationAppend(view, qualified, witness);
                if (!plan || plan.appendBytes !== null)
                    refuse('corrupt-record');
                return appliedRecord(qualified, start, now);
            }
            try {
                const result = await store.qualifyBeforeAudit(verifyCutover, witness.cutoverDigest, revalidate, (view, row) => planQualificationAppend(view, row, witness), mode === 'apply' ? finalize : undefined);
                if (typeof result === 'string')
                    return result;
                const payload = parseReconciliationDecision(result);
                if (payload.phase !== 'applied' || !sameQualification(payload.qualification, q))
                    refuse('corrupt-record');
                return Object.freeze({ status: 'applied', record: { ...result, payload } });
            }
            catch (error) {
                if (error !== verifyWinner || !winner)
                    throw error;
                const candidate = winner;
                return store.exclusive(verifyCutover, (scope) => scope.observe(async (view) => {
                    if (view.cutoverDigest !== witness.cutoverDigest)
                        refuse('stale-state');
                    const { prior, projection } = await readRequest(view);
                    if (!prior || digest(prior) !== digest(candidate))
                        refuse('stale-state');
                    const bytes = view.journal();
                    verifyVisibleExtension(Buffer.from(bytes), witness.journal, witness.proof, q, prior);
                    return verifiedReplay(prior, projection);
                }));
            }
        }
        return Object.freeze({ status: 'eligible', result: witness.proof.result, storeGeneration: witness.storeGeneration, qualify });
    }
    return Object.freeze({ observe });
}
