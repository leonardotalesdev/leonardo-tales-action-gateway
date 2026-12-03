import { performance } from 'node:perf_hooks';
import { types } from 'node:util';
import { validateExplicitLegacyLocale } from './digest.js';
import { ExecutionAuditError } from './execution-audit.js';
import { canonicalGatewayPath, createExplicitStoreChecksum, localId, localObject, localRevision, localTimestamp, LocalStoreError, openProtectedTaskStore, openReconciliationStore, readGatewayModeEvidence } from './local-store.js';
import { createProtectedQualificationKernel, createReconciliationDecisionKernel, ReconciliationDecisionError } from './reconciliation-decision.js';
import { taskStoreIdentity } from './store-manifest.js';
import { createTaskCutoverVerifier, readTaskStoreMode, recheckTaskStoreMode } from './store-promotion.js';
class HostRefusal extends Error {
    code;
    constructor(code) {
        super(code);
        this.code = code;
    }
}
function refuse(code) { throw new HostRefusal(code); }
function config(value) {
    try {
        const keys = ['directory', 'taskId', 'host'];
        if (!types.isProxy(value) && value && typeof value === 'object') {
            if (Object.hasOwn(value, 'legacyDigestLocale'))
                keys.push('legacyDigestLocale');
            if (Object.hasOwn(value, 'requireL1'))
                keys.push('requireL1');
        }
        const { directory, taskId, legacyDigestLocale, requireL1, host } = localObject(value, keys);
        const { actorId, now, resolveEvidence } = localObject(host, ['actorId', 'now', 'resolveEvidence']);
        if (typeof directory !== 'string' || !localId(taskId) || !localId(actorId)
            || typeof now !== 'function' || types.isProxy(now) || types.isAsyncFunction(now)
            || typeof resolveEvidence !== 'function' || types.isProxy(resolveEvidence)
            || (requireL1 !== undefined && typeof requireL1 !== 'boolean'))
            refuse('invalid-host-config');
        if (legacyDigestLocale !== undefined) {
            if (typeof legacyDigestLocale !== 'string')
                refuse('invalid-host-config');
            validateExplicitLegacyLocale(legacyDigestLocale);
        }
        return { directory, taskId, legacyDigestLocale, requireL1, host: {
                actorId, now: now,
                resolveEvidence: resolveEvidence,
            } };
    }
    catch {
        refuse('invalid-host-config');
    }
}
function evidenceRef(value) {
    const { id, revision } = localObject(value, ['id', 'revision']);
    if (!localId(id) || !localRevision(revision))
        throw new LocalStoreError('invalid-record');
    return Object.freeze({ id, revision });
}
function request(value) {
    try {
        const raw = localObject(value, ['requestId', 'operationKey', 'evidenceRef']);
        if (!localId(raw.requestId) || !localId(raw.operationKey))
            refuse('invalid-request');
        return Object.freeze({ requestId: raw.requestId, operationKey: raw.operationKey, evidenceRef: evidenceRef(raw.evidenceRef) });
    }
    catch {
        refuse('invalid-request');
    }
}
function isDigest(value) {
    return typeof value === 'string' && value.length === 64 && /^[a-f0-9]{64}$/.test(value);
}
function assessment(value) {
    try {
        if (!value || typeof value !== 'object' || types.isProxy(value))
            refuse('invalid-assessment');
        const status = Object.getOwnPropertyDescriptor(value, 'status')?.value;
        if (status === 'unresolved') {
            localObject(value, ['status']);
            return Object.freeze({ status });
        }
        if (status !== 'confirmed-effect' && status !== 'confirmed-no-effect')
            refuse('invalid-assessment');
        const keys = ['status', 'binding', 'evidenceDigest', 'qualifiedAt'];
        const raw = localObject(value, status === 'confirmed-effect' ? [...keys, 'effectOccurredDigest']
            : [...keys, 'effectAbsentDigest', 'attemptFinalityDigest']);
        const bound = localObject(raw.binding, ['requestId', 'actorId', 'evidenceRef', 'subjectDigest', 'expectedState']);
        const { requestId, actorId, subjectDigest, expectedState } = bound;
        if (!localId(requestId) || !localId(actorId) || !isDigest(subjectDigest) || !isDigest(expectedState)
            || !isDigest(raw.evidenceDigest))
            refuse('invalid-assessment');
        const binding = Object.freeze({ requestId, actorId, evidenceRef: evidenceRef(bound.evidenceRef), subjectDigest, expectedState });
        if (!localTimestamp(raw.qualifiedAt))
            refuse('invalid-clock');
        const basis = { binding, evidenceDigest: raw.evidenceDigest, qualifiedAt: raw.qualifiedAt };
        if (status === 'confirmed-effect') {
            if (!isDigest(raw.effectOccurredDigest))
                refuse('invalid-assessment');
            return Object.freeze({ status, ...basis, effectOccurredDigest: raw.effectOccurredDigest });
        }
        if (!isDigest(raw.effectAbsentDigest) || !isDigest(raw.attemptFinalityDigest))
            refuse('invalid-assessment');
        return Object.freeze({ status, ...basis, effectAbsentDigest: raw.effectAbsentDigest, attemptFinalityDigest: raw.attemptFinalityDigest });
    }
    catch (error) {
        if (error instanceof HostRefusal)
            throw error;
        refuse('invalid-assessment');
    }
}
const resolverDeadlineMs = 30_000;
const nativeThen = Promise.prototype.then;
function resolveAssessment(resolveEvidence, context) {
    return new Promise((resolve, reject) => {
        const abort = new AbortController();
        const deadline = performance.now() + resolverDeadlineMs;
        let pending = true;
        const timer = setTimeout(expire, resolverDeadlineMs);
        function finish() {
            if (!pending)
                return false;
            pending = false;
            clearTimeout(timer);
            return true;
        }
        function expire() {
            if (!finish())
                return;
            reject(new HostRefusal('resolver-timeout'));
            abort.abort();
        }
        function failed() {
            if (performance.now() >= deadline)
                expire();
            else if (finish())
                reject(new HostRefusal('resolver-failed'));
        }
        let result;
        try {
            result = resolveEvidence(context, abort.signal);
        }
        catch {
            failed();
            return;
        }
        // The native then would consult the constructor for its species. Require an
        // ordinary Promise and exclude own overrides before installing either reaction.
        if (types.isProxy(result) || !types.isPromise(result) || Object.getPrototypeOf(result) !== Promise.prototype
            || Object.hasOwn(result, 'constructor') || Object.hasOwn(result, 'then')) {
            if (performance.now() >= deadline)
                expire();
            else if (finish())
                reject(new HostRefusal('invalid-assessment'));
            return;
        }
        nativeThen.call(result, (value) => {
            if (performance.now() >= deadline)
                expire();
            if (!pending)
                return;
            try {
                const normalized = assessment(value);
                if (performance.now() >= deadline)
                    expire();
                if (finish())
                    resolve(normalized);
            }
            catch (error) {
                if (finish())
                    reject(error);
            }
        }, failed);
    });
}
function resolverContext(input, actorId, storeGeneration, observed) {
    const { subject, subjectDigest, expectedState } = observed;
    const { binding, projectId, taskId, originalTaskId, originalRunId, operationKey, amount, unit, digestVersion, inputDigest, proposalDigest, approvalRequestId, approvalRequestDigest, approvalDecisionId, attemptId } = subject;
    return Object.freeze({ requestId: input.requestId, actorId, evidenceRef: input.evidenceRef, subject: Object.freeze({
            projectId, taskId, originalTaskId, runId: binding.runId, originalRunId, operationKey,
            actionRef: Object.freeze({ id: binding.actionRef.id, revision: binding.actionRef.revision }),
            target: Object.freeze({ kind: 'logical-operation', resource: subject.target.resource }),
            amount, unit, digestVersion, inputDigest, proposalDigest, approvalRequestId, approvalRequestDigest, approvalDecisionId,
            attemptId, executionIdentity: binding.executionIdentity, subjectDigest, expectedState, storeGeneration,
            observedPrefix: 'reconciliation-required',
        }) });
}
function qualification(context, resolved) {
    const { requestId, actorId, evidenceRef, subject } = context;
    const { binding, evidenceDigest, qualifiedAt, status: outcome } = resolved;
    const { projectId, taskId, operationKey, attemptId, executionIdentity, storeGeneration, subjectDigest, expectedState } = subject;
    if (binding.requestId !== requestId || binding.actorId !== actorId || binding.evidenceRef.id !== evidenceRef.id
        || binding.evidenceRef.revision !== evidenceRef.revision || binding.subjectDigest !== subjectDigest
        || binding.expectedState !== expectedState)
        refuse('evidence-mismatch');
    const basis = { requestId, actorId, evidenceRef, projectId, taskId, operationKey, attemptId, executionIdentity,
        storeGeneration, subjectDigest, expectedState, evidenceDigest, qualifiedAt };
    return outcome === 'confirmed-effect'
        ? { ...basis, outcome, proof: { effectOccurredDigest: resolved.effectOccurredDigest } }
        : { ...basis, outcome, proof: { effectAbsentDigest: resolved.effectAbsentDigest, attemptFinalityDigest: resolved.attemptFinalityDigest } };
}
function finalReceipt(status, record) {
    const { requestId, operationKey, evidenceRef: ref, outcome } = record.payload.qualification;
    return Object.freeze({ status, requestId, operationKey, evidenceRef: Object.freeze({ id: ref.id, revision: ref.revision }),
        outcome: outcome === 'confirmed-effect' ? 'reconciled-effect' : 'reconciled-no-effect' });
}
async function assessObserved(input, host, storeGeneration, observed) {
    const context = resolverContext(input, host.actorId, storeGeneration, observed);
    const resolved = await resolveAssessment(host.resolveEvidence, context);
    return resolved.status === 'unresolved' ? null : qualification(context, resolved);
}
function refusalCode(error, stage) {
    if (error instanceof HostRefusal)
        return error.code;
    if (error instanceof ReconciliationDecisionError) {
        switch (error.code) {
            case 'binding-mismatch': return 'stale-state';
            case 'corrupt-record': return 'corrupt-storage';
            case 'invalid-qualification': return 'internal-failure';
            default: return error.code;
        }
    }
    if (error instanceof LocalStoreError) {
        switch (error.code) {
            case 'legacy-digest-locale-required': return 'legacy-locale-required';
            case 'locked': return 'store-busy';
            case 'unsafe-path': return 'unsafe-store';
            case 'write-uncertain': return 'write-uncertain';
            case 'corrupt-record': return 'corrupt-storage';
            case 'stale-revision': return 'stale-state';
            case 'invalid-record': return stage === 'applying' ? 'storage-failure' : 'corrupt-storage';
            case 'already-exists':
            case 'io-error': return 'storage-failure';
            case 'invalid-id': return 'internal-failure';
        }
    }
    if (error instanceof ExecutionAuditError)
        return error.code === 'invalid-event' ? 'internal-failure' : 'corrupt-storage';
    if (error instanceof Error && typeof error.errno === 'number') {
        const { code } = error;
        if (code === 'ENOENT')
            return stage === 'opening' ? 'store-not-found' : 'corrupt-storage';
        if (code === 'ENOTDIR' || code === 'ELOOP' || code === 'ENAMETOOLONG')
            return 'unsafe-store';
        return 'storage-failure';
    }
    return 'internal-failure';
}
// The configuration is already validated. Format and locale errors here concern persisted evidence.
async function verifyInstalledManifest(verify) {
    try {
        return await verify();
    }
    catch (error) {
        if (error instanceof RangeError || (error instanceof Error &&
            (error.message === 'invalid-store-manifest' || error.message === 'unsupported-legacy-digest-locale'))
            || (error instanceof LocalStoreError && (error.code === 'invalid-record' || error.code === 'invalid-id'))) {
            refuse('corrupt-storage');
        }
        throw error;
    }
}
/** Trusted local host only. Keep the controller outside model-facing tool registries. */
export async function createTrustedReconciliationHost(options) {
    const settings = config(options);
    const { directory, taskId, legacyDigestLocale, requireL1, host } = settings;
    if (!canonicalGatewayPath(directory) || directory.includes('\0'))
        refuse('unsafe-store');
    const { projectId } = taskStoreIdentity(taskId);
    let kernel;
    let storeGeneration;
    let opening = true;
    try {
        const checksumFor = createExplicitStoreChecksum(legacyDigestLocale, true);
        const readEvidence = () => readGatewayModeEvidence(directory, taskId, legacyDigestLocale, checksumFor);
        const { opened, protectedLocale } = await verifyInstalledManifest(async () => {
            const initial = await readEvidence();
            return { opened: await readTaskStoreMode(taskId, initial.evidence, { requireL1 }), protectedLocale: initial.legacyDigestLocale };
        });
        if (opened.mode === 'absent')
            refuse('store-not-found');
        const checkMode = () => verifyInstalledManifest(async () => recheckTaskStoreMode(taskId, opened, (await readEvidence()).evidence));
        if (opened.mode === 'protected') {
            const verifyCutover = createTaskCutoverVerifier(taskId, opened);
            const run = await openProtectedReconciliation({ ...settings, legacyDigestLocale: protectedLocale }, (evidence) => verifyInstalledManifest(() => verifyCutover(evidence)), checkMode);
            return Object.freeze({ reconcile: (value) => run(value, 'apply') });
        }
        const store = await openReconciliationStore(directory, projectId, { legacyDigestLocale });
        opening = false;
        kernel = createReconciliationDecisionKernel({ store, now: host.now, checkMode });
        storeGeneration = await kernel.validateStore(taskId);
    }
    catch (error) {
        if (error instanceof LocalStoreError && error.code === 'l1-activation-required')
            throw error;
        refuse(refusalCode(error, opening ? 'opening' : 'observing'));
    }
    return Object.freeze({
        async reconcile(value) {
            let applying = false;
            try {
                const input = request(value);
                const observed = await kernel.observe({ ...input, actorId: host.actorId, storeGeneration });
                if (observed.status === 'replayed')
                    return finalReceipt('replayed', observed.record);
                const q = await assessObserved(input, host, storeGeneration, observed.result);
                if (!q)
                    return Object.freeze({ status: 'unresolved', ...input });
                applying = true;
                const handle = kernel.issuer.issue(q);
                const { status, record } = await kernel.adjudicator.applyWithDisposition(handle);
                return finalReceipt(status, record);
            }
            catch (error) {
                return Object.freeze({ status: 'refused', code: refusalCode(error, applying ? 'applying' : 'observing') });
            }
        },
    });
}
async function openProtectedReconciliation(options, verifyCutover, checkMode) {
    const { directory, taskId, legacyDigestLocale, host } = options;
    if (!canonicalGatewayPath(directory) || directory.includes('\0'))
        refuse('unsafe-store');
    const { projectId } = taskStoreIdentity(taskId);
    let kernel;
    try {
        const store = await openProtectedTaskStore(directory, projectId, { legacyDigestLocale, checkMode });
        kernel = createProtectedQualificationKernel(store, verifyCutover, host.now);
    }
    catch (error) {
        refuse(refusalCode(error, 'opening'));
    }
    async function run(value, mode) {
        let applying = false;
        try {
            const input = request(value);
            const observed = await kernel.observe(taskId, { ...input, actorId: host.actorId }, mode);
            if (observed.status === 'replayed')
                return finalReceipt('replayed', observed.record);
            const q = await assessObserved(input, host, observed.storeGeneration, observed.result);
            if (!q)
                return Object.freeze({ status: 'unresolved', ...input });
            applying = true;
            const result = await observed.qualify(q);
            if (result === 'audit-capacity-exhausted')
                return Object.freeze({ status: 'refused', code: result });
            if (result === 'qualified')
                return Object.freeze({ status: result });
            return finalReceipt(result.status, result.record);
        }
        catch (error) {
            return Object.freeze({ status: 'refused', code: refusalCode(error, applying ? 'applying' : 'observing') });
        }
    }
    return run;
}
/** Internal T9 entry point for a durable qualification with the original hold. */
export async function createProtectedReconciliationQualifier(options, verifyCutover) {
    const run = await openProtectedReconciliation(config(options), verifyCutover);
    return Object.freeze({
        qualify: (value) => run(value, 'qualify'),
    });
}
/** Internal T9/T10 entry point for a verified protected store. */
export async function createProtectedReconciliationHost(options, verifyCutover) {
    const run = await openProtectedReconciliation(config(options), verifyCutover);
    return Object.freeze({
        reconcile: (value) => run(value, 'apply'),
    });
}
