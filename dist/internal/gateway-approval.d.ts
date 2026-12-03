import { type SnapshotChecksum } from './digest.js';
import { type ExecutionAuditEnvelope, type ExecutionAuditEvent } from './execution-audit.js';
import { type ExactActionBinding, type ExactApprovalRequest, type ExactApprovalDecision } from './gateway-contract.js';
import type { ActionProposal } from './action-contract.js';
import type { Run } from './task-run.js';
export declare function approvalRequestId(binding: ExactActionBinding, hash: SnapshotChecksum): string;
export declare function approvalDecisionId(requestId: string): string;
export declare function makeApprovalRequest(binding: ExactActionBinding, proposal: ActionProposal, createdAt: string, expiresAt: string, hash: SnapshotChecksum): ExactApprovalRequest;
export declare function parseApprovalRequest(value: unknown, binding: ExactActionBinding, proposal: ActionProposal, hash: SnapshotChecksum): ExactApprovalRequest;
export declare function parseApprovalDecision(value: unknown, request: ExactApprovalRequest, hash: SnapshotChecksum): ExactApprovalDecision;
export declare function nativeAuditEvent(proposal: ActionProposal, type: ExecutionAuditEvent['type'], code: string, occurredAt: string, actorId?: string): ExecutionAuditEvent;
/** Check the approval anchors on a protected view, including lawful incomplete prefixes. */
export declare function verifyOrderedApprovalHistory(proposal: ActionProposal, run: Run, request: ExactApprovalRequest | null, decision: ExactApprovalDecision | null, events: readonly ExecutionAuditEnvelope[], approverId: string, inheritedJournalLength?: number): {
    requestAnchored: boolean;
    approvalComplete: boolean;
};
