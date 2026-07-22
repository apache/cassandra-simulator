package org.apache.cassandra.utils.concurrent;

public interface Promise<V>
{
    boolean cancel(boolean mayInterruptIfRunning);
    boolean isDone();
    boolean isSuccess();
    V getNow();
    Promise<V> awaitThrowUncheckedOnInterrupt();
    void setSuccess(V value);
}
