import { createExplicitStoreChecksum, isProtectedTaskStore, LocalStoreError, type LocalRecordPort,
  type ProtectedTaskStore, type ProtectedTaskScope, type VerifyTaskCutover } from './local-store.js'

const ordinaryStores = new WeakSet<object>()

export type ProtectedOrdinaryStorage = ReturnType<typeof protectOrdinaryStorage>

export function isProtectedOrdinaryStorage(value: ProtectedOrdinaryStorage): boolean {
  return ordinaryStores.has(value)
}

/** Compose ordinary state and journal operations from one authenticated, live pair. */
export function protectOrdinaryStorage(store: ProtectedTaskStore, verifyCutover: VerifyTaskCutover, locale?: string) {
  if (!isProtectedTaskStore(store)) throw new LocalStoreError('invalid-record')
  const checksumFor = createExplicitStoreChecksum(locale, true)
  const storage = Object.freeze({
    projectId: store.projectId,
    checksumFor,
    exclusive<T>(work: (port: LocalRecordPort, scope: ProtectedTaskScope) => Promise<T>) {
      return store.exclusive(verifyCutover, async (scope) => {
        const port: LocalRecordPort = Object.freeze({
          checksumFor,
          read: (kind, id) => scope.observe(({ state }) => state.read(kind, id)),
          list: (kind) => scope.observe(({ state }) => state.list(kind)),
          create: scope.create,
          save: scope.save,
        })
        return work(port, scope)
      })
    },
  })
  ordinaryStores.add(storage)
  return storage
}
