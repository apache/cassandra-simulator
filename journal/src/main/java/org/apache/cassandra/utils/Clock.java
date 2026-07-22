package org.apache.cassandra.utils;

public final class Clock
{
    public static final class Global
    {
        public static long currentTimeMillis() { return System.currentTimeMillis(); }
        public static long nanoTime() { return System.nanoTime(); }
    }

    private Clock() {}
}
