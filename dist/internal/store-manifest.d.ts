import { type LocalRecord, type LocalRecordPort } from './local-store.js';
export type TaskSettings = Readonly<{
    id: string;
    cap: number;
    unit: string;
    expiresAt: string;
}>;
export type HistoricalManifest = Readonly<{
    schemaVersion: 'action-allowance/v0.1';
    task: TaskSettings;
    action: string;
    revision: number;
    approverId: string;
    timeoutMs: number;
}>;
export declare function taskStoreIdentity(id: string): {
    projectId: `project-action-${string}`;
    taskId: `task-action-${string}`;
};
export declare function parseTaskConfiguration(value: unknown, projectId?: string): HistoricalManifest;
export declare function projectManifest(record: LocalRecord, projectId: string, checksumFor: LocalRecordPort['checksumFor']): {
    configuration: Readonly<{
        schemaVersion: "action-allowance/v0.1";
        task: TaskSettings;
        action: string;
        revision: number;
        approverId: string;
        timeoutMs: number;
    }>;
    storeGeneration: null;
} | {
    configuration: Readonly<{
        schemaVersion: "action-allowance/v0.1";
        task: TaskSettings;
        action: string;
        revision: number;
        approverId: string;
        timeoutMs: number;
    }>;
    storeGeneration: string;
};
export declare function requireEnabledManifest(record: LocalRecord): void;
/** Parse the manifest alone. Comparing its commitments to physical history requires a store snapshot. */
export declare function parseRevision3Manifest(value: unknown, originalTaskId: string): Readonly<{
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
    legacyDigestLocale?: string | undefined;
    schemaVersion: "action-allowance/v0.3";
    sourceManifest: Readonly<{
        schemaVersion: "local-record-envelope/v0.2";
        digestVersion: import("./digest.js").DigestVersion;
        record: import("./local-record.js").RecordBody;
        checksum: string;
    }>;
    storeGeneration: string;
    policyVersion: "audit-capacity/v1";
}>;
