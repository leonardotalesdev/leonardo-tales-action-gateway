import { types } from 'node:util';
export class LocalStoreError extends Error {
    code;
    constructor(code) { super(code); this.code = code; }
}
export const maxBytes = 16 * 1024 * 1024;
export function rejectLocalProxy(value) {
    if (types.isProxy(value))
        throw new LocalStoreError('invalid-record');
}
/** Strict JSON boundary before hashing or writing a record. */
export function copyLocalJson(value, depth = 0, budget = { nodes: 0 }) {
    return copyJsonValue(value, depth, budget, true);
}
/** Keep the key order of an embedded source envelope when taking an immutable copy. */
export function copyLocalJsonInOrder(value) {
    return copyJsonValue(value, 0, { nodes: 0 }, false);
}
function copyJsonValue(value, depth, budget, sortKeys) {
    if (++budget.nodes > 100_000 || depth > 32)
        throw new LocalStoreError('invalid-record');
    if (value === null || typeof value === 'boolean')
        return value;
    if (typeof value === 'string' && value.length <= maxBytes)
        return value;
    // Match the persisted JSON number before a caller can hash or meter the copy.
    if (typeof value === 'number' && Number.isFinite(value))
        return Object.is(value, -0) ? 0 : value;
    if (typeof value !== 'object')
        throw new LocalStoreError('invalid-record');
    rejectLocalProxy(value);
    const prototype = Object.getPrototypeOf(value);
    if (Array.isArray(value)) {
        if (prototype !== Array.prototype || value.length > 50_000
            || Reflect.ownKeys(value).length !== value.length + 1)
            throw new LocalStoreError('invalid-record');
        const result = [];
        for (let i = 0; i < value.length; i++) {
            const descriptor = Object.getOwnPropertyDescriptor(value, String(i));
            if (!descriptor || !('value' in descriptor))
                throw new LocalStoreError('invalid-record');
            result.push(copyJsonValue(descriptor.value, depth + 1, budget, sortKeys));
        }
        return Object.freeze(result);
    }
    if (prototype !== Object.prototype && prototype !== null) {
        throw new LocalStoreError('invalid-record');
    }
    const result = Object.create(null);
    const keys = Reflect.ownKeys(value);
    if (keys.some((key) => typeof key !== 'string'))
        throw new LocalStoreError('invalid-record');
    if (sortKeys)
        keys.sort();
    for (const key of keys) {
        if (['__proto__', 'constructor', 'prototype'].includes(key))
            throw new LocalStoreError('invalid-record');
        const descriptor = Object.getOwnPropertyDescriptor(value, key);
        if (!descriptor || !('value' in descriptor))
            throw new LocalStoreError('invalid-record');
        result[key] = copyJsonValue(descriptor.value, depth + 1, budget, sortKeys);
    }
    return Object.freeze(result);
}
