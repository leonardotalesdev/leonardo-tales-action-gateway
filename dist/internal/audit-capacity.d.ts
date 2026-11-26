import { type ExecutionAuditEventType } from './execution-audit.js';
export declare const auditCapacityPolicy = "audit-capacity/v1";
export declare const auditCapacitySlots: Readonly<{
    readonly result: 974;
    readonly interruption: 981;
    readonly qualification: 1291;
}>;
export declare const completionReservationBytes: number;
export declare const preDispatchMaximumBytes: number;
export declare class AuditCapacityError extends Error {
    readonly code: 'unsupported-producer' | 'invalid-capacity';
    constructor(code: 'unsupported-producer' | 'invalid-capacity');
}
/** Validate the shipped producer shapes used for sizing. The owner join and producer preconditions are separate. */
export declare function validateAuditCapacityEvent(value: unknown): Readonly<{
    schemaVersion: "execution-audit-event/v0.1";
    id: string;
    projectId: string;
    taskId: string;
    runId: string;
    occurredAt: string;
    type: ExecutionAuditEventType;
    actorId: string;
    observationCode: string;
    subjectRef: Readonly<{
        kind: "proposal" | "run" | "execution" | "artifact";
        id: string;
        revision: number;
    }>;
}>;
/** Price the real canonical line. Any sequence that fits the verified hard ceiling has at most five digits. */
export declare function measureAuditCapacityEvent(value: unknown, sequence: number, previousHash: string | null): number;
export declare function verifyAuditCapacity(journalBytes: number, reservedBytes: number): void;
export declare function canReserveAuditCapacity(journalBytes: number, reservedBytes: number, preDispatchBytes: number, completionBytes: number): boolean;
/** The caller supplies a slot maximum only after verifying its exact owner and outstanding status. */
export declare function canAppendAuditCapacity(journalBytes: number, reservedBytes: number, appendBytes: number, slotBytes?: number): boolean;
