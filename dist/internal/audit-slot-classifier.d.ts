import { auditCapacitySlots } from './audit-capacity.js';
import { type LocalRecordPort } from './local-store.js';
type StateReader = Pick<LocalRecordPort, 'read' | 'list' | 'checksumFor'>;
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
