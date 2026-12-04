import { type ProtectedTaskEvidence, type ProtectedTaskStore, type VerifyTaskCutover } from './local-store.js';
/** A detached observation. Any later pricing must acquire and verify a fresh view. */
export declare function readProtectedAccounting(store: ProtectedTaskStore, verifyCutover: VerifyTaskCutover, operationKey?: string): Promise<Readonly<{
    journalBytes: number;
    outstandingBytes: number;
    totals: Readonly<{
        cap: number;
        settled: number;
        held: number;
        remaining: number;
    }>;
    selected: Readonly<{
        value: Readonly<Readonly<{
            digestVersion: import("./digest.js").DigestVersion;
            key: string;
            runId: string;
            runRevision: number;
            createdAt: string;
            inputDigest: string;
            proposalDigest: string;
            amount: number;
            phase: "pending" | "held" | "blocked";
            binding: import("./gateway-contract.js").ExactActionBinding | null;
            refusalBasis?: import("./action-allowance.js").RefusalBalance;
        }>>;
        result: Readonly<Readonly<{
            status: "confirmed-success";
            evidenceRef: import("./task-run.js").RunReference;
        }> | Readonly<{
            status: "confirmed-failure";
            effect: "not-performed" | "terminal-no-retry";
            evidenceRef: import("./task-run.js").RunReference;
        }> | Readonly<{
            status: "unknown";
        }> | {
            status: "reconciled-effect" | "reconciled-no-effect";
            evidenceRef: Readonly<{
                id: string;
                revision: number;
            }>;
        }> | null;
    }> | undefined;
    slots: Readonly<Record<"qualification" | "result" | "interruption", "outstanding" | "spent" | "retired"> & {
        terminal: "native" | "reconciliation" | null;
    }> | null;
}>>;
/** Calculate allowance and capacity from the same live protected view. */
export declare function projectProtectedAccounting(view: ProtectedTaskEvidence, projectId: string, operationKey?: string): Promise<Readonly<{
    projectId: string;
    taskId: `task-action-${string}`;
    approverId: string;
    journalBytes: number;
    outstandingBytes: number;
    totals: Readonly<{
        cap: number;
        settled: number;
        held: number;
        remaining: number;
    }>;
    selected: Readonly<{
        value: Readonly<Readonly<{
            digestVersion: import("./digest.js").DigestVersion;
            key: string;
            runId: string;
            runRevision: number;
            createdAt: string;
            inputDigest: string;
            proposalDigest: string;
            amount: number;
            phase: "pending" | "held" | "blocked";
            binding: import("./gateway-contract.js").ExactActionBinding | null;
            refusalBasis?: import("./action-allowance.js").RefusalBalance;
        }>>;
        result: Readonly<Readonly<{
            status: "confirmed-success";
            evidenceRef: import("./task-run.js").RunReference;
        }> | Readonly<{
            status: "confirmed-failure";
            effect: "not-performed" | "terminal-no-retry";
            evidenceRef: import("./task-run.js").RunReference;
        }> | Readonly<{
            status: "unknown";
        }> | {
            status: "reconciled-effect" | "reconciled-no-effect";
            evidenceRef: Readonly<{
                id: string;
                revision: number;
            }>;
        }> | null;
    }> | undefined;
    slots: Readonly<Record<"qualification" | "result" | "interruption", "outstanding" | "spent" | "retired"> & {
        terminal: "native" | "reconciliation" | null;
    }> | null;
}>>;
