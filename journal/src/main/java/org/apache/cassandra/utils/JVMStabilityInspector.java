package org.apache.cassandra.utils;

import org.apache.cassandra.journal.Params;

public final class JVMStabilityInspector
{
    private JVMStabilityInspector() {}

    public static void inspectJournalThrowable(Throwable t, String name, Params.FailurePolicy policy) {}
}
