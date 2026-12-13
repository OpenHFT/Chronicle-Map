/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.hash.Data;
import org.jetbrains.annotations.NotNull;

/**
 * Read-only {@link MapEntry} wrapper blocking direct value-replacement and removal
 * mutations during snapshot scans or read-only iteration.
 */
public final class ReadOnlyMapEntryGuard<K, V> implements MapEntry<K, V> {

    private final MapEntry<K, V> delegate;

    public ReadOnlyMapEntryGuard(@NotNull MapEntry<K, V> delegate) {
        this.delegate = delegate;
    }

    @Override
    public @NotNull MapContext<K, V, ?> context() {
        return delegate.context();
    }

    @Override
    public @NotNull Data<K> key() {
        return delegate.key();
    }

    @Override
    public @NotNull Data<V> value() {
        return delegate.value();
    }

    @Override
    public void doReplaceValue(Data<V> newValue) {
        throw new UnsupportedOperationException("Direct MapEntry mutation is forbidden on a read-only entry view");
    }

    @Override
    public void doRemove() {
        throw new UnsupportedOperationException("Direct MapEntry removal is forbidden on a read-only entry view");
    }
}
