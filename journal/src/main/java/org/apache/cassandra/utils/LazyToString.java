package org.apache.cassandra.utils;

import java.util.function.Supplier;

public final class LazyToString
{
    private LazyToString() {}

    public static Object lazy(Supplier<?> supplier)
    {
        return new Object()
        {
            @Override
            public String toString()
            {
                Object value = supplier.get();
                return value == null ? "null" : value.toString();
            }
        };
    }
}
