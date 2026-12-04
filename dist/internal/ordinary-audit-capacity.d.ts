import { planExecutionAuditAppend, type ExecutionAuditEvent } from './execution-audit.js';
import type { ExactActionBinding } from './gateway-contract.js';
import { type LocalRecord } from './local-store.js';
import type { projectProtectedAccounting } from './protected-accounting.js';
type Projection = Awaited<ReturnType<typeof projectProtectedAccounting>>;
type OrdinaryClaim = 'result' | 'interruption';
/** Price four new T5 lines. Sizing-only timestamps never become append plans. */
export declare function pricePreparation(journal: Uint8Array, projectId: string, binding: ExactActionBinding, fourEvents: readonly ExecutionAuditEvent[]): number;
/** Price an exact ordinary append from the same I2 view as the selected operation. */
export declare function priceOrdinaryAppend(journal: Uint8Array, projectId: string, projection: Projection, value: ExecutionAuditEvent, claim?: OrdinaryClaim): ReturnType<typeof planExecutionAuditAppend> | null;
type Admission = Readonly<{
    kind: 'held' | 'task-limit';
    record: LocalRecord;
} | {
    kind: 'audit-capacity-exhausted';
}>;
/** Build the single operation-record replacement, keeping all evidence and pricing in one protected view. */
export declare function planOrdinaryAdmission(projection: Projection, binding: ExactActionBinding, preparationBytes: number): Admission;
export {};
