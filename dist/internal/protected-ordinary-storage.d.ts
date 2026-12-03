import { type LocalRecordPort, type ProtectedTaskStore, type ProtectedTaskScope, type VerifyTaskCutover } from './local-store.js';
export type ProtectedOrdinaryStorage = ReturnType<typeof protectOrdinaryStorage>;
export declare function isProtectedOrdinaryStorage(value: ProtectedOrdinaryStorage): boolean;
/** Compose ordinary state and journal operations from one authenticated, live pair. */
export declare function protectOrdinaryStorage(store: ProtectedTaskStore, verifyCutover: VerifyTaskCutover, locale?: string): Readonly<{
    projectId: string;
    checksumFor: (version: import("./digest.js").DigestVersion) => import("./digest.js").SnapshotChecksum;
    exclusive<T>(work: (port: LocalRecordPort, scope: ProtectedTaskScope) => Promise<T>): Promise<T>;
}>;
