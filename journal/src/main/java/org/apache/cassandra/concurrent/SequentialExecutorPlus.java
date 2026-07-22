package org.apache.cassandra.concurrent;

import java.util.concurrent.Executor;

public interface SequentialExecutorPlus extends Executor, Shutdownable
{
    void shutdown();
}
