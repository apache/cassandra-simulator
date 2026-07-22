package org.apache.cassandra.harry.checker;

import org.apache.cassandra.harry.gen.EntropySource;

public final class TestHelper
{
    @FunctionalInterface
    public interface ThrowingConsumer<T>
    {
        void accept(T value) throws Throwable;
    }

    private TestHelper() {}

    public static void withRandom(ThrowingConsumer<EntropySource> consumer) throws Throwable
    {
        consumer.accept(new EntropySource(1L));
    }
}
