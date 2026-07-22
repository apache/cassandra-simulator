package org.apache.cassandra.journal;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.jctools.queues.MpscUnboundedArrayQueue;
import org.apache.cassandra.journal.ActiveSegment.Allocation;
import org.apache.cassandra.journal.Params.FlushMode;

@SuppressWarnings("rawtypes")
public class Flusher
{
    private final MpscUnboundedArrayQueue<Allocation> queue = new MpscUnboundedArrayQueue<>(1024);
    private final FlushMode mode;
    private final Semaphore signal = new Semaphore(0);
    private final ScheduledExecutorService executor;
    private final AtomicLong pending = new AtomicLong();
    private final AtomicLong written = new AtomicLong();
    private final long flushPeriodNanos;
    private volatile boolean shutdown;

    public Flusher(String name, Params params, Journal<?, ?> journal)
    {
        this.mode = params.flushMode();
        this.flushPeriodNanos = params.flushPeriod(TimeUnit.NANOSECONDS);
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> { Thread t = new Thread(r, name + "-flusher"); t.setDaemon(true); return t; });
        long period = Math.max(1L, params.flushPeriod(TimeUnit.MILLISECONDS));
        executor.scheduleWithFixedDelay(this::drainOnce, period, period, TimeUnit.MILLISECONDS);
    }

    public void flush(Allocation allocation)
    {
        queue.add(allocation);
        pending.incrementAndGet();
        switch (mode)
        {
            case PERIODIC:
                allocation.flushed();
                break;
            case BATCH:
            case GROUP:
                signal.release();
                drainOnce();
                allocation.awaitUninterruptibly();
                break;
        }
    }

    public void requestExtraFlush()
    {
        signal.release();
        drainOnce();
    }

    private synchronized void drainOnce()
    {
        Allocation allocation;
        while ((allocation = queue.poll()) != null)
        {
            Throwable failure = null;
            try
            {
                allocation.holder().fsync(allocation.end());
            }
            catch (Throwable t)
            {
                failure = t;
            }
            pending.decrementAndGet();
            written.incrementAndGet();
            if (failure == null)
                allocation.flushed();
            else
                allocation.flushFailed(failure);
        }
    }

    long pendingEntries() { return pending.get(); }
    long writtenEntries() { return written.get(); }
    public boolean isTerminated() { return executor.isTerminated(); }
    public void shutdown() { shutdown = true; drainOnce(); executor.shutdown(); }
    public Object shutdownNow() { shutdown(); return null; }
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException { drainOnce(); return executor.awaitTermination(timeout, unit); }
}
