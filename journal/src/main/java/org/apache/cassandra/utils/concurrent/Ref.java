package org.apache.cassandra.utils.concurrent;

import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

public final class Ref<T>
{
    public interface Tidier
    {
        void tidy() throws Exception;
    }

    private final T referent;
    private final Object tidier;
    private final AtomicInteger globalCount = new AtomicInteger(1);

    public Ref(T referent, Object tidier)
    {
        this.referent = referent;
        this.tidier = tidier;
    }

    public int globalCount()
    {
        return globalCount.get();
    }

    public Object tidier()
    {
        return tidier;
    }

    public void release()
    {
        globalCount.set(0);
        if (tidier instanceof Runnable)
            ((Runnable) tidier).run();
    }

    public T get()
    {
        return referent;
    }
}
