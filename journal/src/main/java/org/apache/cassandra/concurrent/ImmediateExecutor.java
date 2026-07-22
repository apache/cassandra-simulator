package org.apache.cassandra.concurrent;

import java.util.concurrent.Executor;

public enum ImmediateExecutor implements Executor
{
    INSTANCE;

    @Override
    public void execute(Runnable command)
    {
        command.run();
    }
}
