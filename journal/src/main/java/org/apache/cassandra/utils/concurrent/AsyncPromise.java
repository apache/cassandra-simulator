package org.apache.cassandra.utils.concurrent;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

public class AsyncPromise<V> implements Promise<V>
{
    private final CompletableFuture<V> future = new CompletableFuture<>();

    @Override public boolean cancel(boolean mayInterruptIfRunning) { return future.cancel(mayInterruptIfRunning); }
    @Override public boolean isDone() { return future.isDone(); }
    @Override public boolean isSuccess() { return future.isDone() && !future.isCompletedExceptionally() && !future.isCancelled(); }
    @Override public V getNow() { return future.getNow(null); }
    @Override public void setSuccess(V value) { future.complete(value); }

    @Override
    public Promise<V> awaitThrowUncheckedOnInterrupt()
    {
        try
        {
            future.get();
            return this;
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new UncheckedInterruptedException();
        }
        catch (ExecutionException e)
        {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException)
                throw (RuntimeException) cause;
            throw new RuntimeException(cause);
        }
    }
}
