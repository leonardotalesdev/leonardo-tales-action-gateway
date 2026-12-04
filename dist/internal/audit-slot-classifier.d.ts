import { auditCapacitySlots } from './audit-capacity.js';
import { type ExecutionAuditEnvelope, type ExecutionAuditEvent } from './execution-audit.js';
import type { ExactActionBinding } from './gateway-contract.js';
import { type LocalRecord, type LocalRecordPort } from './local-store.js';
import { projectManifest } from './store-manifest.js';
type StateReader = Pick<LocalRecordPort, 'list' | 'checksumFor'>;
type Configuration = ReturnType<typeof projectManifest>['configuration'];
type SlotState = 'outstanding' | 'spent' | 'retired';
type Terminal = 'native' | 'reconciliation' | null;
type OperationSlots = Readonly<Record<keyof typeof auditCapacitySlots, SlotState> & {
    terminal: Terminal;
}>;
type ClassifierInput = Readonly<{
    /** Stable snapshot of checksum-verified record envelopes. The caller establishes durability. */
    state: StateReader;
    journal: Uint8Array;
    projectId: string;
    storeGeneration: string;
    /** The caller supplies the projected historical manifest and membership proved by the cutover commitment. */
    inheritedHeld?: ReadonlySet<string>;
    inheritedJournalLength?: number;
}>;
export declare function proposalObservationIds(proposalId: string): string[];
export declare function operationReader(projectId: string, taskId: string, configuration: Configuration): (row: LocalRecord) => {
    operation: Readonly<{
        digestVersion: import("./digest.js").DigestVersion;
        key: string;
        runId: string;
        runRevision: number;
        createdAt: string;
        inputDigest: string;
        proposalDigest: string;
        amount: number;
        phase: "pending" | "held" | "blocked";
        binding: ExactActionBinding | null;
        refusalBasis?: import("./action-allowance.js").RefusalBalance;
    }>;
    marked: boolean;
};
type TerminalHistory = Readonly<{
    journal: readonly ExecutionAuditEnvelope[];
    storeGeneration: string;
}>;
/** Select physical holds from verified owners. A terminal preflight also supplies the R2 journal. */
export declare function readInheritedHeldIds(state: StateReader, projectId: string, configuration: Configuration, terminalHistory?: TerminalHistory): Promise<Set<string>>;
/**
 * The caller supplies a stable, checksum-verified state view and establishes filesystem durability.
 * Keep that view and the resulting operations map private throughout verified pricing.
 * TypeScript's ReadonlyMap provides no runtime immutability guarantee.
 */
export declare function classifyAuditSlots({ inheritedHeld, ...input }: ClassifierInput): Promise<Readonly<{
    operations: ReadonlyMap<string, OperationSlots>;
    outstandingBytes: number;
    nativeExecutions: ReadonlySet<string>;
}>>;
/** Discover the physical inherited set for commitment verification, with the real cut between historical and protected events. */
export declare function readCutoverAuditHistory(input: Omit<ClassifierInput, 'inheritedHeld'>): Promise<{
    members: Set<string>;
    journal: readonly Readonly<{
        schemaVersion: "execution-audit-envelope/v0.1";
        sequence: number;
        event: ExecutionAuditEvent;
        previousHash: string | null;
        eventHash: string;
        chainHash: string;
    }>[];
}>;
export {};
