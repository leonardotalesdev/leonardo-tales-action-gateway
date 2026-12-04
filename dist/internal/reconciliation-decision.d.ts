import { type ExecutionAuditPort } from './execution-audit.js';
import { type LocalRecord, type LocalRecordPort, type PairedReconciliationStore, type ProtectedTaskStore, type VerifyTaskCutover } from './local-store.js';
import { reconstructReconciliationSubject } from './reconciliation.js';
import { type Qualification, type ReconciliationRecord } from './reconciliation-record.js';
type StateReader = Pick<LocalRecordPort, 'read' | 'list' | 'checksumFor'>;
type AuditReader = Pick<ExecutionAuditPort, 'read'>;
type EligibleSubject = Extract<Awaited<ReturnType<typeof reconstructReconciliationSubject>>, {
    status: 'eligible';
}>;
type Refusal = 'invalid-qualification' | 'promotion-required' | 'stale-state' | 'binding-mismatch' | 'ineligible' | 'request-conflict' | 'attempt-conflict' | 'invalid-clock' | 'corrupt-record' | 'store-not-found';
export declare class ReconciliationDecisionError extends Error {
    readonly code: Refusal;
    constructor(code: Refusal);
}
export declare function hasReconciliationData(rows: readonly LocalRecord[], auditText: string): boolean;
export declare function qualificationEvent(record: ReconciliationRecord, runId: string): Readonly<{
    schemaVersion: "execution-audit-event/v0.1";
    id: string;
    projectId: string;
    taskId: string;
    runId: string;
    occurredAt: string;
    type: import("./execution-audit.js").ExecutionAuditEventType;
    actorId: string;
    observationCode: string;
    subjectRef: Readonly<{
        kind: "proposal" | "run" | "execution" | "artifact";
        id: string;
        revision: number;
    }>;
}>;
/** Callers consuming an existing decision must provide a fenced, durable state observation. */
export declare function readReconciliationDecisions(state: StateReader, audit: AuditReader, projectId: string, rows?: readonly LocalRecord[]): Promise<ReadonlyMap<string, ReconciliationRecord>>;
type QualificationHandle = Readonly<object>;
type ObservationRequest = Pick<Qualification, 'requestId' | 'actorId' | 'operationKey' | 'evidenceRef' | 'storeGeneration'>;
type Observation = Readonly<{
    status: 'replayed';
    record: ReconciliationRecord;
}> | Readonly<{
    status: 'eligible';
    result: EligibleSubject['result'];
}>;
type ApplyDisposition = Readonly<{
    status: 'applied' | 'replayed';
    record: ReconciliationRecord;
}>;
export declare function createReconciliationDecisionKernel({ store, now, checkMode }: Readonly<{
    store: PairedReconciliationStore;
    now: () => string;
    checkMode?: () => Promise<void>;
}>): Readonly<{
    validateStore: (originalTaskId: string) => Promise<string>;
    observe: (request: ObservationRequest) => Promise<Observation>;
    issuer: Readonly<{
        issue: (value: unknown) => QualificationHandle;
    }>;
    adjudicator: Readonly<{
        apply: (handle: unknown) => Promise<ReconciliationRecord>;
        applyWithDisposition: (handle: unknown) => Promise<ApplyDisposition>;
    }>;
}>;
/** A paired observation grants exactly one attempt to qualify the original operation. */
export declare function createProtectedQualificationKernel(store: ProtectedTaskStore, verifyCutover: VerifyTaskCutover, now: () => string): Readonly<{
    observe: (originalTaskId: string, input: Omit<ObservationRequest, "storeGeneration">, mode?: "qualify" | "apply") => Promise<Readonly<{
        readonly status: "replayed";
        readonly record: ReconciliationRecord;
    }> | Readonly<{
        status: "eligible";
        result: Readonly<{
            status: "eligible";
            observedPrefix: "reserved" | "reconciliation-required";
            subject: import("./reconciliation.js").ReconciliationSubject;
            subjectDigest: string;
            expectedState: string;
        }>;
        storeGeneration: string;
        qualify: (value: Qualification) => Promise<"qualified" | "audit-capacity-exhausted" | Readonly<{
            readonly status: "replayed";
            readonly record: ReconciliationRecord;
        }> | Readonly<{
            readonly status: "applied";
            readonly record: {
                readonly payload: Readonly<{
                    schemaVersion: "reconciliation-decision/v1";
                    qualification: Qualification;
                    qualificationDigest: string;
                    runRevisionAtQualification: number;
                }> & Readonly<{
                    phase: "applied";
                    appliedAt: string;
                }>;
                readonly kind: string;
                readonly id: string;
                readonly projectId: string;
                readonly revision: number;
                readonly digestVersion: import("./digest.js").DigestVersion;
            };
        }>>;
    }>>;
}>;
export {};
