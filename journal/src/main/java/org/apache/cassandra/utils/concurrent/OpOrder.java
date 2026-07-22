package org.apache.cassandra.utils.concurrent;

import java.util.concurrent.atomic.AtomicInteger;

public class OpOrder
{
    private final AtomicInteger inFlight = new AtomicInteger();

    public Group start()
    {
        inFlight.incrementAndGet();
        return new Group();
    }

    public Barrier newBarrier()
    {
        return new Barrier();
    }

    public final class Group implements AutoCloseable
    {
        private boolean closed;

        @Override
        public void close()
        {
            if (!closed)
            {
                closed = true;
                inFlight.decrementAndGet();
            }
        }
    }

    public final class Barrier
    {
        private volatile boolean issued;

        public void issue()
        {
            issued = true;
        }

        public void await()
        {
            if (!issued)
                throw new IllegalStateException("Barrier not issued");
            while (inFlight.get() > 0)
                Thread.yield();
        }
    }
}
