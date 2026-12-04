import {
  activateTaskStoreL1, createActionGateway, createTrustedReconciliationHost, provisionTaskStoreL1,
  type ActionGatewayOptions, type ActionReceipt, type TaskStoreActivationOptions, type TaskStoreProvisioningOptions,
  type TrustedReconciliationAssessment, type TrustedReconciliationContext, type TrustedReconciliationHost,
  type TrustedReconciliationHostOptions, type TrustedReconciliationReceipt, type TrustedReconciliationRefusalCode,
  type TrustedReconciliationRequest,
} from '@leonardo-tales/action-gateway'

export function activateInMaintenance(directory: string, taskId: string,
  runInMaintenance: TaskStoreActivationOptions['runInMaintenance']): Promise<string> {
  const options: TaskStoreActivationOptions = { directory, taskId, runInMaintenance }
  return activateTaskStoreL1(options)
}

const virginConfiguration: TaskStoreProvisioningOptions['configuration'] = {
  task: { id: 'empty-consumer-task', cap: 3, unit: 'rows', expiresAt: '2030-01-02T00:00:00.000Z' },
  action: 'customer.export', revision: 1, approverId: 'test-operator', timeoutMs: 2_000,
}

export function provisionInMaintenance(directory: string,
  runInMaintenance: TaskStoreProvisioningOptions['runInMaintenance']): Promise<string> {
  return provisionTaskStoreL1({ directory, configuration: virginConfiguration, runInMaintenance })
}

export async function verify(directory: string): Promise<ActionReceipt> {
  const config: ActionGatewayOptions = {
    directory,
    requireL1: false,
    task: { id: 'consumer-task', unit: 'rows', cap: 1, expiresAt: '2030-01-02T00:00:00.000Z' },
    now: () => '2030-01-01T00:00:00.000Z',
    approverId: 'test-operator',
    review: async (request) => request.amount === 1 ? 'APPROVED' : 'DENIED',
    tool: {
      id: 'customer.export', revision: 1,
      amount: ({ rows }) => {
        if (typeof rows !== 'number') throw new Error('rows must be numeric')
        return rows
      },
      execute: async () => ({ outcome: 'executed', evidenceId: 'consumer-export' }),
    },
  }
  const gateway = await createActionGateway(config)
  return gateway.execute({ runId: 'a', operationKey: 'export-1', input: { rows: 1 } })
}

const recoveryTime = '2030-01-01T00:00:00.000Z'
const request: TrustedReconciliationRequest = {
  requestId: 'recovery-request', operationKey: 'ambiguous', evidenceRef: { id: 'consumer-evidence', revision: 4 },
}

export async function prepareReconciliation(directory: string): Promise<ActionReceipt> {
  const gateway = await createActionGateway({
    directory, task: { id: 'recovery-task', unit: 'rows', cap: 1, expiresAt: '2030-01-02T00:00:00.000Z' },
    now: () => recoveryTime, approverId: 'test-operator', review: async () => 'APPROVED',
    tool: { id: 'customer.export', revision: 1, amount: () => 1, execute: async () => ({ outcome: 'unknown' }) },
  })
  return gateway.execute({ runId: 'original', operationKey: request.operationKey, input: { rows: 1 } })
}

export async function verifyReconciliation(directory: string) {
  const options: TrustedReconciliationHostOptions = {
    directory, taskId: 'recovery-task', requireL1: false,
    host: {
      actorId: 'recovery-operator', now: () => recoveryTime,
      async resolveEvidence(context: TrustedReconciliationContext, signal): Promise<TrustedReconciliationAssessment> {
        if (signal.aborted || context.subject.observedPrefix !== 'reconciliation-required') return { status: 'unresolved' }
        const { requestId, actorId, evidenceRef, subject: { subjectDigest, expectedState } } = context
        return {
          status: 'confirmed-effect', binding: { requestId, actorId, evidenceRef, subjectDigest, expectedState },
          evidenceDigest: 'a'.repeat(64), effectOccurredDigest: 'b'.repeat(64), qualifiedAt: recoveryTime,
        }
      },
    },
  }
  const controller: TrustedReconciliationHost = await createTrustedReconciliationHost(options)
  const receipt: TrustedReconciliationReceipt = await controller.reconcile(request)
  if (receipt.status === 'refused') {
    const code: TrustedReconciliationRefusalCode = receipt.code
    if (code === 'audit-capacity-exhausted') throw new Error('unexpected capacity refusal on the R2 fixture')
    throw new Error(code)
  }
  if (receipt.status !== 'applied' || receipt.outcome !== 'reconciled-effect') throw new Error('expected applied effect')
  return { controllerKeys: Object.keys(controller), receipt, replay: await controller.reconcile(request) }
}

// This function is typechecked by the isolated consumer and never invoked.
function rejectedCapabilities(controller: TrustedReconciliationHost, gateway: Awaited<ReturnType<typeof createActionGateway>>) {
  // @ts-expect-error activation requires a maintenance scope owned by the host
  void activateTaskStoreL1({ directory: '/store', taskId: 'consumer-task', runInMaintenance: true })
  // @ts-expect-error provisioning requires a maintenance scope owned by the host
  void provisionTaskStoreL1({ directory: '/store', configuration: virginConfiguration, runInMaintenance: true })
  // @ts-expect-error provisioning requires the complete configuration to verify the target
  void provisionTaskStoreL1({ directory: '/store', configuration: { task: virginConfiguration.task }, runInMaintenance: async () => {} })
  // @ts-expect-error caller input cannot supply an outcome
  void controller.reconcile({ ...request, outcome: 'confirmed-effect' })
  // @ts-expect-error caller input cannot supply the authenticated actor
  void controller.reconcile({ ...request, actorId: 'other-operator' })
  // @ts-expect-error caller input cannot supply proof
  void controller.reconcile({ ...request, proof: { effectOccurredDigest: 'b'.repeat(64) } })
  // @ts-expect-error issuer authority is private
  void controller.issue(request)
  // @ts-expect-error normal execution surface has no reconciliation capability
  void gateway.reconcile(request)
}
