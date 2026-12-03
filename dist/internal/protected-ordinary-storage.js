import { createExplicitStoreChecksum, isProtectedTaskStore, LocalStoreError } from './local-store.js';
const ordinaryStores = new WeakSet();
export function isProtectedOrdinaryStorage(value) {
    return ordinaryStores.has(value);
}
/** Compose ordinary state and journal operations from one authenticated, live pair. */
export function protectOrdinaryStorage(store, verifyCutover, locale) {
    if (!isProtectedTaskStore(store))
        throw new LocalStoreError('invalid-record');
    const checksumFor = createExplicitStoreChecksum(locale, true);
    const storage = Object.freeze({
        projectId: store.projectId,
        checksumFor,
        exclusive(work) {
            return store.exclusive(verifyCutover, async (scope) => {
                const port = Object.freeze({
                    checksumFor,
                    read: (kind, id) => scope.observe(({ state }) => state.read(kind, id)),
                    list: (kind) => scope.observe(({ state }) => state.list(kind)),
                    create: scope.create,
                    save: scope.save,
                });
                return work(port, scope);
            });
        },
    });
    ordinaryStores.add(storage);
    return storage;
}
