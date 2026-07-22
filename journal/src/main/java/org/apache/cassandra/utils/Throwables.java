package org.apache.cassandra.utils;

public final class Throwables
{
    private Throwables() {}

    public static Throwable merge(Throwable existing, Throwable next)
    {
        if (existing == null)
            return next;
        existing.addSuppressed(next);
        return existing;
    }

    public static void maybeFail(Throwable t)
    {
        if (t == null)
            return;
        if (t instanceof RuntimeException)
            throw (RuntimeException) t;
        throw new RuntimeException(t);
    }
}
