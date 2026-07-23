package org.apache.cassandra.journal;

import java.nio.ByteBuffer;
import java.util.concurrent.Executor;

import accord.utils.Invariants;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.concurrent.OpOrder;

public abstract class Segment<K, V> implements Comparable<Segment<K, V>>
{
    public static class Tidier implements Runnable
    {
        public Executor executor = ImmediateExecutor.INSTANCE;
        public OpOrder.Barrier await;

        @Override
        public void run()
        {
            executor.execute(() -> {
                if (await != null)
                    await.await();
            });
        }
    }

    final File file;
    final Descriptor descriptor;
    final Metadata metadata;
    final KeySupport<K> keySupport;
    ByteBuffer buffer;

    Segment(Descriptor descriptor, Metadata metadata, KeySupport<K> keySupport)
    {
        this.file = descriptor.fileFor(Component.DATA);
        this.descriptor = descriptor;
        this.metadata = metadata;
        this.keySupport = keySupport;
    }

    abstract Index<K> index();
    abstract boolean isActive();
    boolean isStatic() { return !isActive(); }
    abstract ActiveSegment<K, V> asActive();
    abstract StaticSegment<K, V> asStatic();
    public long id() { return descriptor.timestamp; }

    boolean readLast(K id, RecordConsumer<K> consumer)
    {
        long offsetAndSize = index().lookUpLast(id);
        if (offsetAndSize == -1)
            return false;

        EntrySerializer.EntryHolder<K> into = new EntrySerializer.EntryHolder<>();
        int offset = Index.readOffset(offsetAndSize);
        int size = Index.readSize(offsetAndSize);
        if (read(offset, size, into))
        {
            Invariants.require(id.equals(into.key), "Index for %s read incorrect key: expected %s but read %s", descriptor, id, into.key);
            consumer.accept(descriptor.timestamp, offset, id, into.value, descriptor.userVersion);
            return true;
        }
        return false;
    }

    boolean readLast(K id, EntrySerializer.EntryHolder<K> into)
    {
        long offsetAndSize = index().lookUpLast(id);
        if (offsetAndSize == -1 || !read(Index.readOffset(offsetAndSize), Index.readSize(offsetAndSize), into))
            return false;
        Invariants.require(id.equals(into.key), "Index for %s read incorrect key: expected %s but read %s", descriptor, id, into.key);
        return true;
    }

    void readAll(K id, EntrySerializer.EntryHolder<K> into, RecordConsumer<K> onEntry)
    {
        long[] all = index().lookUpAll(id);
        int prevOffset = Integer.MAX_VALUE;
        for (long record : all)
        {
            int offset = Index.readOffset(record);
            int size = Index.readSize(record);
            Invariants.require(offset < prevOffset);
            prevOffset = offset;
            Invariants.require(read(offset, size, into), "Read should always return true");
            Invariants.require(id.equals(into.key), "Index for %s read incorrect key: expected %s but read %s", descriptor, id, into.key);
            onEntry.accept(descriptor.timestamp, offset, into.key, into.value, into.userVersion);
        }
    }

    @Override
    public int compareTo(Segment<K, V> that)
    {
        return this.descriptor.compareTo(that.descriptor);
    }

    abstract boolean read(int offset, int size, EntrySerializer.EntryHolder<K> into);
    abstract void close(Journal<K, V> journal);
}
