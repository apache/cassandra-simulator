package org.apache.cassandra.concurrent;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public final class ExecutorFactory
{
    public static final class Global
    {
        private static final Factory INSTANCE = new Factory();
        public static Factory executorFactory() { return INSTANCE; }
    }

    public static final class Factory
    {
        public SequentialExecutorPlus sequential(String name)
        {
            return new SimpleSequentialExecutor(name);
        }
    }

    private static final class SimpleSequentialExecutor implements SequentialExecutorPlus
    {
        private final ThreadPoolExecutor executor;

        private SimpleSequentialExecutor(String name)
        {
            this.executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                                                   new LinkedBlockingQueue<>(),
                                                   r -> { Thread t = new Thread(r, name); t.setDaemon(true); return t; });
        }

        @Override public void execute(Runnable command) { executor.execute(command); }
        @Override public void shutdown() { executor.shutdown(); }
        @Override public Object shutdownNow() { List<Runnable> pending = executor.shutdownNow(); return pending == null ? Collections.emptyList() : pending; }
        @Override public boolean awaitTermination(long timeout, TimeUnit units) throws InterruptedException { return executor.awaitTermination(timeout, units); }
        @Override public boolean isTerminated() { return executor.isTerminated(); }
    }

    private ExecutorFactory() {}
}
