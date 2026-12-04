import { type DigestVersion, type SnapshotChecksum } from './digest.js';
import { LocalStoreError, type RecordBody } from './local-record.js';
export { copyLocalJson, LocalStoreError, type LocalStoreErrorCode } from './local-record.js';
export type LocalRecord = RecordBody & Readonly<{
    digestVersion: DigestVersion;
}>;
type RecordWrite = RecordBody & Readonly<{
    digestVersion?: DigestVersion;
}>;
export type LocalRecordPort = Readonly<{
    checksumFor(version: DigestVersion): SnapshotChecksum;
    read(kind: string, id: string): Promise<LocalRecord | null>;
    list(kind: string): Promise<readonly LocalRecord[]>;
    create(record: RecordWrite): Promise<void>;
    save(record: RecordWrite, expectedRevision: number): Promise<void>;
}>;
type HistoryReadPort = Pick<LocalRecordPort, 'read' | 'list' | 'checksumFor'>;
export type LocalLockedRecordPort = LocalRecordPort & Readonly<{
    strictHistory: HistoryReadPort;
    syncDecisionDirectory(): Promise<void>;
}>;
/** Trusted host critical section. Its scoped port expires when the callback settles. */
export type LocalTransactionalRecordPort = LocalRecordPort & Readonly<{
    exclusive<T>(work: (port: LocalLockedRecordPort) => Promise<T>): Promise<T>;
}>;
export type LocalAuditPort = Readonly<{
    read(): Promise<string>;
    appendLine(build: (history: string) => string | null): Promise<string | null>;
}>;
/** Fault-injection checkpoints for offline tests, never supplied by an agent. */
export type LocalStoreOptions = Readonly<{
    checkpoint?: (stage: 'temporary-synced' | 'renamed' | 'directory-synced') => void | Promise<void>;
}>;
type ReconciliationWritePort = HistoryReadPort & Readonly<{
    createDecision(record: LocalRecord): Promise<void>;
    applyDecision(record: LocalRecord): Promise<void>;
    syncDecisionDirectory(): Promise<void>;
}>;
export type PairedReconciliationStore = Readonly<{
    projectId: string;
    state: Readonly<{
        exclusive<T>(work: (port: ReconciliationWritePort) => Promise<T>): Promise<T>;
    }>;
    audit: LocalAuditPort;
}>;
type ReconciliationStoreOptions = Readonly<{
    legacyDigestLocale?: string;
    stateCheckpoint?: LocalStoreOptions['checkpoint'];
    auditCheckpoint?: LocalStoreOptions['checkpoint'];
}>;
export declare class ProtectedWriterExitError extends LocalStoreError {
    readonly phase: 'before-unlink' | 'after-unlink';
    readonly cause: unknown;
    constructor(phase: 'before-unlink' | 'after-unlink', cause: unknown);
}
export declare function isPairedReconciliationStore(value: unknown): value is PairedReconciliationStore;
/** Share the explicit R2 locale policy with private R3 storage composition. */
export declare function createExplicitStoreChecksum(locale?: string, deferLocaleValidation?: boolean): LocalRecordPort['checksumFor'];
export declare const actionAllowanceKind = "action-allowance";
export declare const taskManifestId = "task-allowance";
export declare function localId(value: unknown): value is string;
export declare function localRevision(value: unknown): value is number;
export declare function localTimestamp(value: unknown): value is string;
export declare function localObject(value: unknown, keys: readonly string[]): Record<string, unknown>;
export declare function canonicalGatewayPath(path: string): boolean;
type RecordEnvelope = Readonly<{
    schemaVersion: 'local-record-envelope/v0.1';
    record: RecordBody;
    checksum: string;
}> | Readonly<{
    schemaVersion: 'local-record-envelope/v0.2';
    digestVersion: DigestVersion;
    record: RecordBody;
    checksum: string;
}>;
type VerifiedRecord = Readonly<{
    envelope: RecordEnvelope;
    record: LocalRecord;
}>;
export declare function verifyRecordEnvelope(value: unknown, projectId: string, kind: string, checksumFor: LocalRecordPort['checksumFor'], id?: string): VerifiedRecord;
export declare function encodeRecordEnvelope(record: RecordBody, digestVersion?: DigestVersion): {
    checksum: string;
    schemaVersion: "local-record-envelope/v0.2";
    digestVersion: DigestVersion;
    record: Readonly<{
        kind: string;
        id: string;
        projectId: string;
        revision: number;
        payload: unknown;
    }>;
};
/** Explicit trusted-host storage adapter. No default path, agent tool or auto-recovery. */
export declare function openLocalRecordStore(directory: string, projectId: string, options?: LocalStoreOptions & {
    legacyDigestLocale?: string;
}): Promise<LocalTransactionalRecordPort>;
/** Append-only API; full-file atomic replacement keeps partial JSONL tails out of history. */
export declare function openLocalAuditPort(directory: string, projectId: string, options?: LocalStoreOptions): Promise<LocalAuditPort>;
/** Pair existing state and audit beneath one verified Task directory. */
export declare function openReconciliationStore(directory: string, projectId: string, options?: ReconciliationStoreOptions): Promise<PairedReconciliationStore>;
type TaskEvidence = Readonly<{
    state: HistoryReadPort;
    journal(): Uint8Array;
}>;
type PhysicalTaskEvidence = TaskEvidence & Readonly<{
    manifest: LocalRecord;
    recordBytes(kind: string, id: string): Uint8Array | null;
}>;
export type GatewayModeEvidence = PhysicalTaskEvidence | Readonly<{
    manifest: LocalRecord;
    manifestBytes: Uint8Array;
    checksumFor: HistoryReadPort['checksumFor'];
}> | null;
type VerifiedTaskCutover = Readonly<{
    historicalManifest: LocalRecord;
    inheritedHeld: ReadonlySet<string>;
    inheritedJournalLength: number;
}>;
export type VerifyTaskCutover = (evidence: PhysicalTaskEvidence) => VerifiedTaskCutover | Promise<VerifiedTaskCutover>;
export type ProtectedTaskEvidence = TaskEvidence & Omit<VerifiedTaskCutover, 'historicalManifest'> & Readonly<{
    cutoverDigest: string;
}>;
export type ProtectedTaskScope = Pick<LocalRecordPort, 'create' | 'save'> & Pick<LocalAuditPort, 'appendLine'> & Readonly<{
    observe<T>(read: (evidence: ProtectedTaskEvidence) => Promise<T>): Promise<T>;
}>;
export type ProtectedTaskStore = Readonly<{
    projectId: string;
    exclusive<T>(verifyCutover: VerifyTaskCutover, work: (scope: ProtectedTaskScope) => Promise<T>): Promise<T>;
    /** A null plan refuses capacity. A verified duplicate returns a plan with no append bytes. */
    qualifyBeforeAudit(verifyCutover: VerifyTaskCutover, expectedCutoverDigest: string, revalidate: (state: HistoryReadPort, visibleJournal: Uint8Array) => Promise<LocalRecord>, planAppend: (view: ProtectedTaskEvidence, record: LocalRecord) => Promise<Readonly<{
        appendBytes: Uint8Array | null;
    }> | null>, finalize?: (view: ProtectedTaskEvidence, qualified: LocalRecord) => Promise<LocalRecord>): Promise<'qualified' | 'audit-capacity-exhausted' | LocalRecord>;
}>;
export declare function isProtectedTaskStore(value: unknown): value is ProtectedTaskStore;
/** Each protected writer scope verifies the installed Task cutover. */
export declare function openProtectedTaskStore(directory: string, projectId: string, { legacyDigestLocale, checkMode }?: Readonly<{
    legacyDigestLocale?: string;
    checkMode?: () => Promise<void>;
}>): Promise<ProtectedTaskStore>;
type PromotionSnapshotMode = 'promotion' | 'inherited-held' | 'audit-prefix' | 'inherited-terminal';
/** Existing Task paths only. The writer can replace just the canonical manifest. */
export declare function openExistingPromotionStore(directory: string, projectId: string, checksumFor: LocalRecordPort['checksumFor'], options: LocalStoreOptions): Promise<{
    snapshot: (mode?: PromotionSnapshotMode) => Promise<{
        records: Map<string, Readonly<{
            envelope: RecordEnvelope;
            record: LocalRecord;
        }>[]>;
        rawAllowance: Map<string, Uint8Array<ArrayBufferLike>>;
        rawAudit: Uint8Array<ArrayBufferLike>;
        fingerprint: string;
    }>;
    cutoverSnapshotUnderStateWriter(): Promise<{
        historyFingerprint: string;
        recordBytes(kind: string, id: string): Uint8Array<ArrayBuffer> | null;
        records: Map<string, Readonly<{
            envelope: RecordEnvelope;
            record: LocalRecord;
        }>[]>;
        rawAllowance: Map<string, Uint8Array<ArrayBufferLike>>;
        rawAudit: Uint8Array<ArrayBufferLike>;
        fingerprint: string;
    }>;
    requireStateUnlocked: () => Promise<void>;
    requireAuditUnlocked: () => Promise<void>;
    withCutoverWriters<T>(work: (scope: Readonly<{
        readManifest: () => Promise<Readonly<{
            envelope: RecordEnvelope;
            record: LocalRecord;
        }>>;
        snapshot: () => Promise<{
            historyFingerprint: string;
            recordBytes(kind: string, id: string): Uint8Array<ArrayBuffer> | null;
            records: Map<string, Readonly<{
                envelope: RecordEnvelope;
                record: LocalRecord;
            }>[]>;
            rawAllowance: Map<string, Uint8Array<ArrayBufferLike>>;
            rawAudit: Uint8Array<ArrayBufferLike>;
            fingerprint: string;
        }>;
        syncSource(): Promise<void>;
        replaceManifest(candidate: RecordEnvelope): Promise<void>;
    }>) => Promise<T>): Promise<T>;
    exclusive<T>(work: (manifest: {
        read: () => Promise<Readonly<{
            envelope: RecordEnvelope;
            record: LocalRecord;
        }>>;
        replace(candidate: RecordEnvelope): Promise<void>;
        sync(): Promise<void>;
    }) => Promise<T>): Promise<T>;
}>;
/** Read a fixed provisioning image. The caller supplies stability; this scan never takes a writer. */
export declare function readVirginTaskImage(directory: string, originalTaskId: string): Promise<Uint8Array | null>;
/** Read only the installed legacy manifest. R3 also requires its physical history from a single writer scope. */
export declare function readGatewayModeEvidence(directory: string, originalTaskId: string, legacyDigestLocale?: string, strictChecksumFor?: HistoryReadPort['checksumFor']): Promise<Readonly<{
    evidence: GatewayModeEvidence;
    legacyDigestLocale?: string;
}>>;
