package org.apache.cassandra.journal;

import java.io.IOException;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class Compactor<K, V> implements Runnable
{
    private final Journal<K, V> journal;
    private final SegmentCompactor<K, V> segmentCompactor;
    private final ScheduledExecutorService executor;

    Compactor(Journal<K, V> journal, SegmentCompactor<K, V> segmentCompactor)
    {
        this.journal = journal;
        this.segmentCompactor = segmentCompactor;
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> { Thread t = new Thread(r, journal.name + "-compactor"); t.setDaemon(true); return t; });
    }

    synchronized void start()
    {
        if (journal.params.enableCompaction())
        {
            long period = journal.params.compactionPeriod(TimeUnit.MILLISECONDS);
            executor.scheduleWithFixedDelay(this, period, period, TimeUnit.MILLISECONDS);
        }
    }

    public synchronized void updateCompactionPeriod(int period, TimeUnit units) {}

    @Override
    public void run()
    {
        Set<StaticSegment<K, V>> toCompact = new HashSet<>();
        journal.segments().selectStatic(toCompact);
        if (toCompact.size() < 2)
            return;
        try
        {
            Collection<StaticSegment<K, V>> newSegments = segmentCompactor.compact(toCompact);
            for (StaticSegment<K, V> segment : newSegments)
                toCompact.remove(segment);
            journal.replaceCompactedSegments(toCompact, newSegments);
            for (StaticSegment<K, V> segment : toCompact)
                segment.discard(journal);
        }
        catch (IOException e)
        {
            throw new RuntimeException("Could not compact segments: " + toCompact, e);
        }
    }

    public boolean isTerminated() { return executor.isTerminated(); }
    public void shutdown() { executor.shutdown(); }
    public Object shutdownNow() { executor.shutdownNow(); return null; }
    public boolean awaitTermination(long timeout, TimeUnit units) throws InterruptedException { return executor.awaitTermination(timeout, units); }
}
