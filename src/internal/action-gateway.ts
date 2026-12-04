import { lstat } from 'node:fs/promises'
import { join } from 'node:path'
import { createTaskRunStore, restoreRun, restoreTask } from './task-run-store.js'
import { createTask, createRun, getRunNextAction, transitionRun, type Run, type Task } from './task-run.js'
import { validateActionProposal, type ActionDefinition, type ActionInput } from './action-contract.js'
import { createTaskAllowance, nativeRunId, operationId, positiveInteger, type Operation, type RefusalBalance } from './action-allowance.js'
import { createProtectedExecutionGateway, createTrustedExecutionGateway, parseStoredProposal } from './execution-gateway.js'
import { approvalDecisionId, parseApprovalDecision, parseApprovalRequest, verifyOrderedApprovalHistory } from './gateway-approval.js'
import { ExecutionGatewayError, type ExactApprovalRequest, type ExecutionGatewayOptions, type GatewayAction } from './gateway-contract.js'
import { computeSnapshotChecksum as digest, currentDigestVersion } from './digest.js'
import { actionAllowanceKind, copyLocalJson, localId, localObject, localTimestamp, openLocalAuditPort, openLocalRecordStore,
  canonicalGatewayPath, openProtectedTaskStore, readGatewayModeEvidence, LocalStoreError, type LocalLockedRecordPort, type LocalRecord, type LocalRecordPort,
  type ProtectedTaskEvidence, type VerifyTaskCutover } from './local-store.js'
import { projectProtectedAccounting } from './protected-accounting.js'
import { protectOrdinaryStorage } from './protected-ordinary-storage.js'
import { readExecutionAuditBytes } from './execution-audit.js'

import { taskStoreIdentity, type HistoricalManifest, type TaskSettings } from './store-manifest.js'
import { bindInitialR1, createTaskCutoverVerifier, readTaskStoreMode, recheckTaskStoreMode } from './store-promotion.js'
import { hasReconciliationData, readReconciliationDecisions } from './reconciliation-decision.js'
import type { ReconciliationRecord } from './reconciliation-record.js'
type Decision = 'APPROVED' | 'DENIED' | 'PENDING'
export type ActionReview = Readonly<{
  taskId: string; runId: string; operationKey: string; action: string; input: ActionInput
  amount: number; unit: string; cap: number; requestId: string; requestDigest: string; expiresAt: string
}>
export type ActionOutcome = Readonly<{ outcome: 'executed' | 'no-effect'; evidenceId: string } | { outcome: 'unknown' }>
export type ActionReceipt = Readonly<{
  taskId: string; runId: string; operationKey: string; action: string; inputDigest: string; proposalDigest: string
  unit: string; requested: number; cap: number; settled: number; held: number; remaining: number
  refusalBasis: Readonly<RefusalBalance & { requested: number }> | null
  decision: 'APPROVAL_REQUIRED' | 'EXECUTED' | 'BLOCKED' | 'UNKNOWN' | 'CONFLICT'
  reason: string; approvalRequestId: string | null; evidenceId: string | null; replayed: boolean
}>
export type ActionGatewayOptions = Readonly<{
  directory: string
  task: TaskSettings
  tool: Readonly<{
    id: string; revision: number
    amount(input: ActionInput): number
    execute(input: ActionInput, signal: AbortSignal): Promise<ActionOutcome>
  }>
  approverId: string
  review(request: ActionReview): Promise<Decision>
  /** Require an already activated Task store before ordinary initialization or business work. */
  requireL1?: boolean
  /** Original Node/ICU collation for v0.1.0 records, if different from the current default. */
  legacyDigestLocale?: string
  now?(): string
  timeoutMs?: number
}>

// Writer cleanup errors supersede this decision before it reaches the caller.
class CapacityRefusal extends Error {
  constructor(readonly receipt: ActionReceipt) { super(receipt.reason) }
}

function runAction<T>(result: { ok: true; value: T } | { ok: false; error: string }): T {
  if (!result.ok) throw new Error(result.error)
  return result.value
}

/** Trusted local host only. Expose a narrower input-only tool wrapper to an agent. */
export async function createActionGateway(options: ActionGatewayOptions) {
  return createOrdinaryGateway(options)
}

/** Internal I3 composition. The cutover verifier and protected store are mandatory. */
export async function createProtectedActionGateway(options: ActionGatewayOptions, verifyCutover: VerifyTaskCutover) {
  if (typeof verifyCutover !== 'function') throw new LocalStoreError('invalid-record')
  return createOrdinaryGateway(options, verifyCutover)
}

async function createOrdinaryGateway(options: ActionGatewayOptions, verifyCutover?: VerifyTaskCutover) {
  const { directory, approverId, review, legacyDigestLocale, requireL1 = false, timeoutMs = 10_000, now = () => new Date().toISOString() } = options
  const task = copyLocalJson(options.task) as TaskSettings
  const { id: action, revision, amount: measure, execute: handler } = options.tool
  if (!canonicalGatewayPath(directory) || typeof requireL1 !== 'boolean'
    || !localId(task.id) || !localId(task.unit) || !positiveInteger(task.cap) || !localTimestamp(task.expiresAt)
    || !localId(approverId) || !localId(action) || !/^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$/.test(action)
    || !positiveInteger(revision) || !positiveInteger(timeoutMs) || timeoutMs > 30_000
    || typeof measure !== 'function' || typeof handler !== 'function' || typeof review !== 'function') throw new Error('invalid-action-gateway-config')
  localObject(task, ['id', 'cap', 'unit', 'expiresAt'])
  const stat = await lstat(directory).catch((error) => {
    if (requireL1 && error.code === 'ENOENT') return null
    throw error
  })
  if (stat && (!stat.isDirectory() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) !== 0)) throw new Error('unsafe-action-gateway-directory')
  const { projectId, taskId } = taskStoreIdentity(task.id)
  const manifest: HistoricalManifest = { schemaVersion: 'action-allowance/v0.1', task, action, revision, approverId, timeoutMs }
  const readModeEvidence = () => readGatewayModeEvidence(directory, task.id, legacyDigestLocale)
  const initial = verifyCutover ? undefined : await readModeEvidence()
  let opened = initial && await readTaskStoreMode(task.id, initial.evidence, { requireL1 })
  const verifyInstalled = verifyCutover ?? (opened?.mode === 'protected' ? createTaskCutoverVerifier(task.id, opened) : undefined)
  const protectedLocale = verifyCutover ? legacyDigestLocale : initial?.legacyDigestLocale

  async function checkMode(underStateWriter = false) {
    if (!opened) return
    const { evidence } = await readModeEvidence()
    if (opened.mode === 'absent' && evidence?.manifest.revision === 1) {
      opened = await bindInitialR1(directory, manifest, released!.state.checksumFor, underStateWriter)
    } else {
      await recheckTaskStoreMode(task.id, opened, evidence)
    }
  }

  async function openReleasedStorage() {
    const state = await openLocalRecordStore(join(directory, 'state'), projectId, { legacyDigestLocale })
    const audit = await openLocalAuditPort(join(directory, 'audit'), projectId)
    // Includes the native kernel's approval, admission and result continuations.
    function exclusive<T>(work: (port: LocalLockedRecordPort) => Promise<T>) {
      return state.exclusive(async (port) => {
        await checkMode(true)
        return work(port)
      })
    }
    return { state: { ...state, exclusive }, audit }
  }
  const released = verifyInstalled ? undefined : await openReleasedStorage()
  const protectedStorage = verifyInstalled
    ? protectOrdinaryStorage(await openProtectedTaskStore(directory, projectId, { legacyDigestLocale: protectedLocale }),
      verifyInstalled, protectedLocale)
    : undefined
  const allowance = createTaskAllowance(projectId, taskId, task.cap, manifest)
  const agentRef = { id: 'action-gateway-host', revision: 1 }
  const agent = {
    id: agentRef.id,
    declarativeProfile: {
      schemaVersion: 'agent-profile/v0.1' as const, revision: 1, executionAvailable: false as const,
      capabilityIds: ['local-action'], actionIds: [action],
    },
  }
  const definition: ActionDefinition = {
    id: action, revision, category: 'local-action', description: 'Trusted host registered action', requiredCapability: 'local-action',
    targetKind: 'logical-operation', targetInputField: 'operationKey', riskLevel: 'medium', sideEffect: 'execute',
    auditRequired: true, approvalMayBeRequired: true, executionAvailable: false,
    inputFields: { payload: { type: 'object', required: true }, amount: { type: 'number', required: true },
      unit: { type: 'string', required: true }, operationKey: { type: 'string', required: true } },
  }
  const profile: GatewayAction['profile'] = {
    id: 'action-gateway-local', revision: 1, permissionTier: 2,
    flags: { involvesSecrets: false, involvesProduction: false, involvesExternalIntegration: false, involvesRealUserData: false,
      involvesFinancialOrLegalOrHealthData: false, proposesCommitOrPush: false, proposesDeployment: false, proposesPublicClaim: false },
  }

  async function workflow(port: LocalRecordPort, runId: Run['id']) {
    const store = createTaskRunStore(port, projectId)
    let owner = (await store.loadTask(taskId))?.task
    if (!owner) {
      owner = runAction(createTask({ id: taskId, projectId, title: 'Guarded action task', description: 'Host-owned action allowance.', createdAt: now() }))
      await store.createTask(owner)
    }
    let run = await store.loadRun(runId)
    if (!run) {
      run = runAction(createRun(owner, { id: runId, agentDefinitionRef: agentRef, createdAt: now(), maxSteps: task.cap }))
      await store.createRun(run)
    }
    if (run.status === 'created') {
      const started = transitionRun(owner, run, { id: `start-${runId}`, type: 'start', projectId, taskId, runId, expectedRevision: run.revision, occurredAt: now() })
      if (started.status !== 'applied') throw new Error('run-start-refused')
      await store.saveRun(started.run, run.revision)
      run = started.run
    }
    return { owner, run }
  }

  function proposal(owner: Task, run: Run, operation: Pick<Operation, 'key' | 'amount' | 'createdAt' | 'runRevision'>, input: ActionInput) {
    return runAction(validateActionProposal({ schemaVersion: 'action-proposal/v0.1', id: operationId(operation.key), revision: 1,
      projectId, taskId, runId: run.id, runRevision: operation.runRevision, agentRef, actionRef: { id: action, revision },
      input: { payload: input, amount: operation.amount, unit: task.unit, operationKey: operation.key },
      target: { kind: 'logical-operation', resource: operation.key } }, { task: owner, run, agent, definitions: [definition], createdAt: operation.createdAt }))
  }

  type ReceiptReadPort = Pick<LocalRecordPort, 'read' | 'list' | 'checksumFor'>

  async function storedApproval(value: Operation, port: ReceiptReadPort) {
    const registered = await port.read('proposals', operationId(value.key))
    if (!registered) return null
    const hash = port.checksumFor(value.digestVersion)
    const stored = parseStoredProposal(registered, value.digestVersion, hash)
    if (stored.binding.proposalDigest !== value.proposalDigest || hash(stored.proposal) !== value.proposalDigest
      || (value.binding && digest(stored.binding) !== digest(value.binding))) {
      throw new Error('approval-binding-conflict')
    }
    const row = await port.read('approval-requests', stored.requestId)
    if (!row) return null
    if (row.digestVersion !== value.digestVersion) throw new Error('approval-binding-conflict')
    const request = parseApprovalRequest(row.payload, stored.binding, stored.proposal, hash)
    const recorded = await port.read('approval-decisions', approvalDecisionId(request.id))
    if (recorded && recorded.digestVersion !== value.digestVersion) throw new Error('approval-binding-conflict')
    return { request, decision: recorded ? parseApprovalDecision(recorded.payload, request, hash) : null }
  }

  async function protectedApproval(value: Operation, view: ProtectedTaskEvidence) {
    const approval = await storedApproval(value, view.state)
    if (!approval || value.phase !== 'pending') return approval && { ...approval, approvalComplete: false }
    const taskRow = await view.state.read('tasks', taskId)
    const runRow = await view.state.read('runs', nativeRunId(value.runId))
    if (!taskRow || !runRow) throw new LocalStoreError('corrupt-record')
    const run = restoreRun(restoreTask(taskRow.payload), runRow.payload)
    const history = verifyOrderedApprovalHistory(approval.request.proposal, run, approval.request, approval.decision,
      readExecutionAuditBytes(view.journal(), projectId), approverId)
    return { ...approval, approvalComplete: history.approvalComplete }
  }

  async function allowanceObservation(port: Pick<LocalRecordPort, 'list'>) {
    const rows = await port.list(actionAllowanceKind)
    const auditText = await released!.audit.read()
    return { rows, hasReconciliation: hasReconciliationData(rows, auditText) }
  }

  async function lockedReconciliationView(writer: LocalLockedRecordPort) {
    if (!(await allowanceObservation(writer)).hasReconciliation) return undefined
    await writer.syncDecisionDirectory()
    const port = writer.strictHistory
    const rows = await port.list(actionAllowanceKind)
    const decisions = await readReconciliationDecisions(port, released!.audit, projectId, rows)
    return { port, rows, decisions }
  }

  function projectReceipt({ totals, selected }: Awaited<ReturnType<typeof allowance.snapshot>>,
    approval: Awaited<ReturnType<typeof storedApproval>>, override?: Pick<ActionReceipt, 'decision' | 'reason'>,
    replayed = false): ActionReceipt | null {
    if (!selected) return null
    const { value, result } = selected
    let decision: ActionReceipt['decision'] = 'APPROVAL_REQUIRED'
    let reason = 'exact-approval-required'
    if (value.phase === 'blocked') { decision = 'BLOCKED'; reason = value.refusalBasis?.reason ?? 'task_limit' }
    else if (result?.status === 'reconciled-effect') { decision = 'EXECUTED'; reason = result.status }
    else if (result?.status === 'reconciled-no-effect') { decision = 'BLOCKED'; reason = result.status }
    else if (result?.status === 'confirmed-success') { decision = 'EXECUTED'; reason = 'confirmed-success' }
    else if (result?.status === 'confirmed-failure' && result.effect === 'not-performed') { decision = 'BLOCKED'; reason = 'confirmed-no-effect' }
    else if (value.phase === 'held') { decision = 'UNKNOWN'; reason = 'reconciliation-required' }
    else if (approval?.decision?.decision === 'DENIED') { decision = 'BLOCKED'; reason = 'approval-denied' }
    else if (approval ? now() >= approval.request.expiresAt : protectedStorage && now() >= task.expiresAt) {
      decision = 'BLOCKED'
      reason = 'expired'
    }
    return Object.freeze({ taskId: task.id, runId: value.runId, operationKey: value.key, action, unit: task.unit,
      requested: value.amount, inputDigest: value.inputDigest, proposalDigest: value.proposalDigest, ...totals,
      refusalBasis: value.refusalBasis ? Object.freeze({ ...value.refusalBasis, requested: value.amount }) : null,
      decision, reason, ...(decision === 'APPROVAL_REQUIRED' || override?.decision === 'CONFLICT' ? override : undefined),
      replayed, approvalRequestId: approval?.request.id ?? null,
      evidenceId: result && result.status !== 'unknown' ? result.evidenceRef.id : null })
  }

  async function releasedReceipt(port: ReceiptReadPort, rows: readonly LocalRecord[], decisions: ReadonlyMap<string, ReconciliationRecord> | undefined,
    key: string, override?: Pick<ActionReceipt, 'decision' | 'reason'>, replayed = false) {
    const accounting = await allowance.snapshot(port, key, decisions, rows)
    const approval = accounting.selected && await storedApproval(accounting.selected.value, port)
    return projectReceipt(accounting, approval ?? null, override, replayed)
  }

  async function protectedReceipt(view: ProtectedTaskEvidence, accounting: Awaited<ReturnType<typeof projectProtectedAccounting>>,
    override?: Pick<ActionReceipt, 'decision' | 'reason'>, replayed = false) {
    const value = accounting.selected?.value
    const approval = value ? await protectedApproval(value, view) : null
    const incomplete = approval?.decision?.decision === 'APPROVED' && !approval.approvalComplete && value?.phase === 'pending'
    if (incomplete && (!override || override.reason === 'audit-capacity-exhausted')) {
      override = { decision: 'BLOCKED', reason: 'approval-history-incomplete' }
    }
    return projectReceipt(accounting, approval, override, replayed)
  }

  async function capacityRefusalError(view: ProtectedTaskEvidence, accounting: Awaited<ReturnType<typeof projectProtectedAccounting>>) {
    const refusal = await protectedReceipt(view, accounting, { decision: 'BLOCKED', reason: 'audit-capacity-exhausted' })
    if (!refusal) throw new LocalStoreError('corrupt-record')
    return new CapacityRefusal(refusal)
  }

  async function readReceipt(key: string, override?: Pick<ActionReceipt, 'decision' | 'reason'>, replayed = false) {
    if (protectedStorage) return protectedStorage.exclusive((_port, scope) => scope.observe(async (view) => {
      await allowance.verifyManifest(view.state)
      return protectedReceipt(view, await projectProtectedAccounting(view, projectId, key), override, replayed)
    }))
    const { state } = released!
    const before = await allowanceObservation(state)
    if (!before.hasReconciliation) {
      const result = await releasedReceipt(state, before.rows, undefined, key, override, replayed)
      if (!(await allowanceObservation(state)).hasReconciliation) {
        // Released readers can inspect without taking S. Check the mode again before returning their projection.
        await checkMode()
        return result
      }
    }
    // A visible revision-2 rename may be uncertain until directory sync succeeds.
    return state.exclusive(async (writer) => {
      const view = await lockedReconciliationView(writer)
      if (!view) throw new Error('invalid-reconciliation-history')
      await allowance.verifyManifest(view.port)
      return releasedReceipt(view.port, view.rows, view.decisions, key, override, replayed)
    })
  }

  async function receipt(key: string, override?: Pick<ActionReceipt, 'decision' | 'reason'>, replayed = false): Promise<ActionReceipt> {
    const result = await readReceipt(key, override, replayed)
    if (!result) throw new Error('missing-task-operation')
    return result
  }

  return Object.freeze({
    async inspect(operationKey: string): Promise<ActionReceipt | null> {
      if (!localId(operationKey)) throw new Error('invalid-operation-key')
      await checkMode()
      if (released) {
        const value = await allowance.read(released.state, operationKey)
        await allowance.verifyManifest(released.state, value ? 'existing' : 'inspect')
      }
      return readReceipt(operationKey)
    },

    async execute(intent: Readonly<{ runId: string; operationKey: string; input: ActionInput }>): Promise<ActionReceipt> {
      const { runId, operationKey, input: supplied } = localObject(intent, ['runId', 'operationKey', 'input'])
      if (!localId(runId) || !localId(operationKey) || !supplied || typeof supplied !== 'object') throw new Error('invalid-action-intent')
      const input = copyLocalJson(supplied) as ActionInput
      if (Array.isArray(input)) throw new Error('invalid-action-intent')
      await checkMode()

      // Task metadata and the logical identity are written with the same project writer as admission.
      const prepare = async (port: LocalRecordPort, existing: Operation | null) => {
        const digestVersion = existing?.digestVersion ?? currentDigestVersion
        const hash = port.checksumFor(digestVersion)
        const inputDigest = hash(input)
        if (existing && existing.inputDigest !== inputDigest) return { operation: existing, conflict: true }
        const amount = measure(input)
        if (existing && existing.amount !== amount) return { operation: existing, conflict: true }
        if (!positiveInteger(amount)) throw new Error('invalid-action-amount')
        if (existing && (existing.phase !== 'pending' || existing.runId !== runId || await port.read('proposals', operationId(operationKey)))) {
          return { operation: existing }
        }
        const context = await workflow(port, nativeRunId(runId))
        if (getRunNextAction(context.run) !== 'continue' || now() >= task.expiresAt) throw new Error('run-not-ready')
        const initial = existing ?? { digestVersion, key: operationKey, runId, amount, createdAt: now(), runRevision: context.run.revision,
          inputDigest, phase: 'pending' as const, binding: null }
        const actionProposal = proposal(context.owner, context.run, initial, input)
        const operation = { ...initial, proposalDigest: hash(actionProposal) }
        if (existing && existing.proposalDigest !== operation.proposalDigest) throw new Error('operation-proposal-conflict')
        if (!existing) await allowance.register(port, operation)
        return { operation, actionProposal }
      }
      const prepared = protectedStorage ? await protectedStorage.exclusive(async (port, scope) => {
        const existing = await scope.observe(async (view) => {
          await allowance.verifyManifest(view.state)
          return (await projectProtectedAccounting(view, projectId, operationKey)).selected?.value ?? null
        })
        return prepare(port, existing)
      }) : await released!.state.exclusive(async (port) => {
        await lockedReconciliationView(port)
        await allowance.verifyManifest(port, 'initialize')
        if (opened?.mode === 'absent') {
          // Bind this handle to the R1 manifest it just created, while it still owns S.
          const installed = await readTaskStoreMode(task.id, (await readModeEvidence()).evidence)
          if (installed.mode !== 'legacy' || installed.storeGeneration !== null) throw new LocalStoreError('stale-revision')
          opened = installed
        }
        return prepare(port, await allowance.read(port, operationKey))
      })

      const value = prepared.operation
      if (prepared.conflict) return receipt(operationKey, { decision: 'CONFLICT', reason: 'operation-conflict' })
      if (value.phase !== 'pending') return receipt(operationKey, undefined, true)
      const prior = protectedStorage ? await protectedStorage.exclusive((_port, scope) => scope.observe(async (view) => {
        const live = (await projectProtectedAccounting(view, projectId, operationKey)).selected?.value
        if (!live || live.phase !== 'pending') return null
        return protectedApproval(live, view)
      })) : await storedApproval(value, released!.state)
      if (prior?.decision?.decision === 'DENIED') return receipt(operationKey, undefined, true)
      if (value.runId !== runId) return receipt(operationKey, { decision: 'BLOCKED', reason: 'operation-bound-to-original-run' })
      if (prior?.decision?.decision === 'APPROVED' && 'approvalComplete' in prior && !prior.approvalComplete) {
        return receipt(operationKey, { decision: 'BLOCKED', reason: 'approval-history-incomplete' }, true)
      }

      const { digestVersion } = value
      const hash = (protectedStorage ?? released!.state).checksumFor(digestVersion)
      let endorsed: { digest: string; decision: Exclude<Decision, 'PENDING'> } | undefined
      const matches = (request: ExactApprovalRequest) => endorsed?.digest === hash(request)
      const nativeOptions: Omit<ExecutionGatewayOptions, 'state' | 'audit' | 'admit'> = {
        digestVersion,
        scope: { id: `scope-${hash(manifest)}`, revision: 1, projectId, taskId, runId: nativeRunId(runId), agentRef, expiresAt: task.expiresAt },
        agent, approverIds: [approverId], approvalLifetimeMs: 300_000, adapterTimeoutMs: timeoutMs,
        host: {
          actorId: agentRef.id, now, scopeIsCurrent: () => true,
          beforeDispatch: opened ? checkMode : undefined,
          actionIsInScope: (item) => item.id === operationId(value.key) && hash(item) === value.proposalDigest,
          captureDecision: async (request) => {
            if (!endorsed || !matches(request)) throw new ExecutionGatewayError('invalid-approval')
            return { approverId, decision: endorsed.decision }
          },
          verifyStoredDecision: (decision, request) => matches(request) && decision.approverId === approverId && decision.decision === endorsed?.decision,
        },
        actions: [{ definition, profile, adapter: {
          id: 'action-gateway-local-handler', revision,
          invoke: async (context) => {
            if (context.signal.aborted || !context.isAuthorized(context.authority, context.executionIdentity, context.proposalDigest)) return { status: 'unknown' }
            const result = await handler(context.proposal.input.payload as ActionInput, context.signal)
            if (!result || result.outcome === 'unknown' || !localId(result.evidenceId)) return { status: 'unknown' }
            const evidenceRef = { id: result.evidenceId, revision: 1 }
            if (result.outcome === 'executed') return { status: 'confirmed-success', evidenceRef }
            if (result.outcome === 'no-effect') return { status: 'confirmed-failure', effect: 'not-performed', evidenceRef }
            return { status: 'unknown' }
          },
        } }],
      }
      const gateway = protectedStorage ? createProtectedExecutionGateway(nativeOptions, protectedStorage, value.key, capacityRefusalError)
        : createTrustedExecutionGateway({ ...nativeOptions, ...released!,
          admit: async (port, binding) => allowance.reserve(port, value.key, binding, digestVersion, await lockedReconciliationView(port)) })
      const id = operationId(value.key)
      try {
        if (prepared.actionProposal) await gateway.registerProposal(prepared.actionProposal)
        const request = await gateway.requestApproval(id)
        const requestDigest = hash(request)
        const reviewRequest = Object.freeze({ taskId: task.id, runId, operationKey, action,
          input: request.proposal.input.payload as ActionInput, amount: value.amount, unit: task.unit,
          cap: task.cap, requestId: request.id, requestDigest, expiresAt: request.expiresAt })
        let decision: Decision
        await checkMode()
        try { decision = await review(reviewRequest) }
        catch (error) {
          if (!protectedStorage) throw error
          return receipt(operationKey, { decision: 'BLOCKED', reason: 'storage-or-review-failure' })
        }
        if (decision === 'PENDING') return receipt(operationKey)
        if (decision !== 'APPROVED' && decision !== 'DENIED') throw new ExecutionGatewayError('invalid-approval')
        if (prior?.decision && prior.decision.decision !== decision) throw new ExecutionGatewayError('invalid-approval')
        endorsed = { digest: requestDigest, decision }
        if (!prior?.decision) await gateway.captureApproval(request.id)
        if (decision === 'DENIED') return receipt(operationKey)
        const result = await gateway.execute(id)
        if (protectedStorage) {
          return receipt(operationKey, { decision: result.status === 'execution_unknown' ? 'UNKNOWN' : 'BLOCKED', reason: result.code })
        }
        const latest = (await allowance.read(released!.state, operationKey))!
        if (latest.phase === 'pending') {
          return receipt(operationKey, { decision: result.status === 'execution_unknown' ? 'UNKNOWN' : 'BLOCKED', reason: result.code })
        }
        return receipt(operationKey)
      } catch (error) {
        if (protectedStorage) {
          if (error instanceof CapacityRefusal) return error.receipt
          if (!(error instanceof ExecutionGatewayError)) throw error
          return receipt(operationKey, { decision: 'BLOCKED', reason: error.code })
        }
        const latest = (await allowance.read(released!.state, operationKey))!
        if (latest.phase !== 'pending') return receipt(operationKey, undefined, true)
        return receipt(operationKey, { decision: 'BLOCKED', reason: error instanceof ExecutionGatewayError ? error.code : 'storage-or-review-failure' })
      }
    },
  })
}
