import { type GatewayModeEvidence, type LocalRecordPort, type LocalStoreOptions, type VerifyTaskCutover } from './local-store.js';
import { type HistoricalManifest } from './store-manifest.js';
type InheritedHeldCommitment = Readonly<{
    count: number;
    sha256: string;
}>;
/** Expose the released R2 balance only after verifying the witnesses for its terminal outcomes. */
export declare function readInheritedTerminalBalance(directory: string, originalTaskId: string, options?: Readonly<{
    legacyDigestLocale?: string;
}>): Promise<Readonly<{
    cap: number;
    settled: number;
    held: number;
    remaining: number;
}>>;
export declare function readInheritedHeldCommitment(directory: string, originalTaskId: string, options?: Readonly<{
    expected?: InheritedHeldCommitment;
    legacyDigestLocale?: string;
}>): Promise<InheritedHeldCommitment>;
type AuditPrefixCommitment = Readonly<{
    byteLength: number;
    sha256: string;
    eventCount: number;
    lastChainHash: string | null;
}>;
/** Capture the full R2 journal, or verify the saved cut without including later events in it. */
export declare function readAuditPrefixCommitment(directory: string, originalTaskId: string, options?: Readonly<{
    expected?: AuditPrefixCommitment;
    legacyDigestLocale?: string;
}>): Promise<AuditPrefixCommitment>;
/** Read an offline R2 cut. The caller must establish maintenance ownership and recheck the source at T0. */
export declare function readR2CutoverPreflight(directory: string, originalTaskId: string, options?: Readonly<{
    legacyDigestLocale?: string;
    expected?: Readonly<{
        inheritedHeld: InheritedHeldCommitment;
        auditPrefix: AuditPrefixCommitment;
    }>;
}>): Promise<Readonly<{
    inheritedHeld: Readonly<{
        count: number;
        sha256: string;
    }>;
    auditPrefix: Readonly<{
        byteLength: number;
        sha256: string;
        eventCount: number;
        lastChainHash: string | null;
    }>;
    totals: Readonly<{
        cap: number;
        settled: number;
        held: number;
        remaining: number;
    }>;
    fingerprint: string;
    legacyDigestLocale?: string | undefined;
    projectId: string;
    taskId: string;
    storeGeneration: string;
    sourceManifest: Readonly<{
        schemaVersion: "local-record-envelope/v0.1";
        record: import("./local-record.js").RecordBody;
        checksum: string;
    }> | Readonly<{
        schemaVersion: "local-record-envelope/v0.2";
        digestVersion: import("./digest.js").DigestVersion;
        record: import("./local-record.js").RecordBody;
        checksum: string;
    }>;
    policyVersion: "audit-capacity/v1";
}>>;
type VirginOptions = Readonly<{
    expectedGeneration?: string;
    legacyDigestLocale?: string;
}>;
type VirginSource = Readonly<{
    revision: number | null;
    storeGeneration: string | null;
    configuration: HistoricalManifest;
}>;
/** Observe only the permitted provisioning prefixes of a caller-stabilized private target. */
export declare function readVirginTaskPreflight(directory: string, expectedConfiguration: HistoricalManifest, { expectedGeneration, legacyDigestLocale }?: VirginOptions): Promise<Readonly<{
    revision: number | null;
    storeGeneration: string | null;
    totals: Readonly<{
        cap: number;
        held: 0;
        settled: 0;
        remaining: number;
    }> | null;
}>>;
/** Compare the installed R3 commitments and subsequent protected history on one scoped physical snapshot. */
export declare function createTaskCutoverVerifier(originalTaskId: string, opened?: TaskStoreMode): VerifyTaskCutover;
type TaskStoreMode = Readonly<{
    mode: 'absent';
    storeGeneration: null;
}> | Readonly<{
    mode: 'legacy';
    storeGeneration: string | null;
}> | Readonly<{
    mode: 'protected';
    storeGeneration: string;
}>;
/** Bind a previously empty ordinary handle to a peer's first R1 using one writer-protected snapshot. */
export declare function bindInitialR1(directory: string, expected: HistoricalManifest, checksumFor: LocalRecordPort['checksumFor'], underStateWriter: boolean): Promise<Readonly<{
    readonly mode: "legacy";
    readonly storeGeneration: null;
}>>;
/** Null denotes verified Task-store absence. A present snapshot must include its physical manifest. */
export declare function readTaskStoreMode(originalTaskId: string, evidence: GatewayModeEvidence, { requireL1 }?: Readonly<{
    requireL1?: boolean;
}>): Promise<TaskStoreMode>;
/** The handle retains its opening decision and supplies a fresh scoped snapshot on every entry. */
export declare function recheckTaskStoreMode(originalTaskId: string, opened: TaskStoreMode, evidence: GatewayModeEvidence): Promise<void>;
type CutoverOptions = Readonly<{
    legacyDigestLocale?: string;
    checkpoint?: (stage: Parameters<NonNullable<LocalStoreOptions['checkpoint']>>[0] | 'source-verified') => void | Promise<void>;
}>;
type RunInMaintenance = (work: () => Promise<void>) => Promise<void>;
export declare function activateExistingR2TaskStore(directory: string, originalTaskId: string, runInMaintenance: RunInMaintenance, options?: CutoverOptions): Promise<string>;
export type TaskStoreActivationOptions = Readonly<{
    directory: string;
    taskId: string;
    legacyDigestLocale?: string;
    /** The host establishes maintenance for this target and awaits work once within that scope. */
    runInMaintenance: (target: Readonly<{
        directory: string;
        taskId: string;
    }>, work: () => Promise<void>) => Promise<void>;
}>;
/** Activate an existing R2 Task or reverify its installed R3 cutover. Return the verified generation. */
export declare function activateTaskStoreL1(options: TaskStoreActivationOptions): Promise<string>;
export type TaskStoreProvisioningOptions = Omit<TaskStoreActivationOptions, 'taskId'> & Readonly<{
    configuration: Omit<HistoricalManifest, 'schemaVersion'>;
    expectedGeneration?: string;
}>;
/** Prepare a virgin Task or resume its verified setup under one host maintenance scope. */
export declare function provisionTaskStoreL1(options: TaskStoreProvisioningOptions): Promise<string>;
/** Prepare one virgin Task under the caller's uninterrupted maintenance scope. */
export declare function provisionVirginTaskStore(directory: string, expectedConfiguration: HistoricalManifest, runInMaintenance: RunInMaintenance, { expectedGeneration, legacyDigestLocale }?: VirginOptions): Promise<string>;
/** Offline and format-only. Checkpoints are private fault-injection hooks. */
export declare function promoteTaskStore(directory: string, originalTaskId: string, locale?: string, options?: LocalStoreOptions & {
    virgin?: VirginSource;
}): Promise<string>;
export {};
