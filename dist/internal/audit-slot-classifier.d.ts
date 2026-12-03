import { auditCapacitySlots } from './audit-capacity.js';
import type { ExactActionBinding } from './gateway-contract.js';
import { type LocalRecord, type LocalRecordPort } from './local-store.js';
import { projectManifest } from './store-manifest.js';
type StateReader = Pick<LocalRecordPort, 'read' | 'list' | 'checksumFor'>;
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
/**
 * The caller supplies a stable, checksum-verified state view and establishes filesystem durability.
 * Keep that view and the resulting operations map private throughout verified pricing.
 * TypeScript's ReadonlyMap provides no runtime immutability guarantee.
 */
export declare function classifyAuditSlots({ state, journal, projectId, storeGeneration, inheritedHeld, inheritedJournalLength }: ClassifierInput): Promise<Readonly<{
    operations: ReadonlyMap<string, OperationSlots>;
    outstandingBytes: number;
}>>;
export {};
