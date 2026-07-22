package org.apache.cassandra.concurrent;

public final class Interruptible
{
    private Interruptible() {}

    public static final class TerminateException extends RuntimeException
    {
        public TerminateException() {}
    }
}
