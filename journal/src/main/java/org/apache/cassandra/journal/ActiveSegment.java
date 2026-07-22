package org.apache.cassandra.journal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.SyncUtil;
import org.apache.cassandra.utils.concurrent.Ref;

public final class ActiveSegment<K, V> extends Segment<K, V>
{
    final FileChannel channel;
    private final InMemoryIndex<K> index;
    private final AtomicInteger allocateOffset = new AtomicInteger();
    private volatile int fsyncedTo;
    private volatile int endOfBuffer;
    private volatile boolean closed;
    private final Params.FlushMode flushMode; // TODO: why unused?
    private final Ref<Segment<K, V>> selfRef;

    private ActiveSegment(Descriptor descriptor, Params params, InMemoryIndex<K> index, Metadata metadata, KeySupport<K> keySupport)
    {
        super(descriptor, metadata, keySupport);
        this.index = index;
        this.flushMode = params.flushMode();
        try
        {
            channel = FileChannel.open(file.toPath(), StandardOpenOption.WRITE, StandardOpenOption.READ, StandardOpenOption.CREATE);
            buffer = channel.map(FileChannel.MapMode.READ_WRITE, 0, params.segmentSize());
            endOfBuffer = buffer.capacity();
            selfRef = new Ref<>(this, new Segment.Tidier());
        }
        catch (IOException e)
        {
            throw new JournalWriteError(descriptor, file, e);
        }
    }

    static <K, V> ActiveSegment<K, V> create(Descriptor descriptor, Params params, KeySupport<K> keySupport)
    {
        return new ActiveSegment<>(descriptor, params, InMemoryIndex.create(keySupport), Metadata.create(), keySupport);
    }

    @Override InMemoryIndex<K> index() { return index; }
    boolean isEmpty() { return allocateOffset.get() == 0; }
    @Override boolean isActive() { return true; }
    @Override ActiveSegment<K, V> asActive() { return this; }
    @Override StaticSegment<K, V> asStatic() { throw new UnsupportedOperationException(); }

    @Override
    boolean read(int offset, int size, EntrySerializer.EntryHolder<K> into)
    {
        ByteBuffer duplicate = buffer.duplicate().position(offset).limit(offset + size);
        try
        {
            EntrySerializer.read(into, keySupport, duplicate, descriptor.userVersion);
            return true;
        }
        catch (IOException e)
        {
            throw new JournalReadError(descriptor, file, e);
        }
    }

    public synchronized void close(Journal<K, V> journal)
    {
        if (closed)
            return;
        discardUnusedTail();
        if (!isEmpty())
        {
            fsync();
            persistComponents();
        }
        closed = true;
        FileUtils.clean(buffer);
        buffer = null;
        try { channel.close(); } catch (IOException e) { throw new JournalWriteError(descriptor, file, e); }
    }

    void closeAndDiscard(Journal<K, V> journal)
    {
        close(journal);
        descriptor.fileFor(Component.DATA).deleteIfExists();
        descriptor.fileFor(Component.INDEX).deleteIfExists();
        descriptor.fileFor(Component.METADATA).deleteIfExists();
        selfRef.release();
    }

    void closeAndIfEmptyDiscard(Journal<K, V> journal)
    {
        boolean empty = isEmpty();
        close(journal);
        if (empty)
        {
            descriptor.fileFor(Component.DATA).deleteIfExists();
            descriptor.fileFor(Component.INDEX).deleteIfExists();
            descriptor.fileFor(Component.METADATA).deleteIfExists();
        }
        selfRef.release();
    }

    void persistComponents()
    {
        index.persist(descriptor);
        metadata.persist(descriptor);
        SyncUtil.trySyncDir(descriptor.directory);
    }

    Ref<Segment<K, V>> selfRef()
    {
        return selfRef;
    }

    void release(Journal<K, V> journal)
    {
        close(journal);
        selfRef.release();
    }

    public boolean fullyFlushed()
    {
        return fsyncedTo >= allocateOffset.get();
    }

    void fsync(int upTo)
    {
        fsyncInternal();
        fsyncedTo = Math.max(fsyncedTo, upTo);
    }

    void fsync()
    {
        if (fullyFlushed())
            return;
        fsyncInternal();
        fsyncedTo = allocateOffset.get();
    }

    private void fsyncInternal()
    {
        try
        {
            SyncUtil.force((MappedByteBuffer) buffer);
        }
        catch (Exception e)
        {
            throw new JournalWriteError(descriptor, file, e);
        }
    }

    boolean discardUnusedTail()
    {
        int end = allocateOffset.get();
        endOfBuffer = end;
        return end == 0;
    }

    Allocation allocate(int entrySize)
    {
        int totalSize = EntrySerializer.headerSize(keySupport, descriptor.userVersion) + entrySize + TypeSizes.INT_SIZE;
        while (true)
        {
            int prev = allocateOffset.get();
            int next = prev + totalSize;
            if (next >= endOfBuffer)
                return null;
            if (allocateOffset.compareAndSet(prev, next))
            {
                buffer.putInt(prev, next);
                return new Allocation(buffer.duplicate().position(prev).limit(next), totalSize);
            }
        }
    }

    public interface RecordPointer
    {
        long segment();
        int start();
        void awaitUninterruptibly();
        void onFlush(OnFlush onFlush);
    }

    public interface OnFlush
    {
        void success();
        void failure(Throwable t);
    }

    final class Allocation implements RecordPointer, Comparable<Allocation>
    {
        private final ByteBuffer out;
        private final int start;
        private final int length;
        private final CompletableFuture<Void> future = new CompletableFuture<>();
        public final long writtenAtNanos = Clock.Global.nanoTime();

        Allocation(ByteBuffer out, int length)
        {
            this.out = out;
            this.start = out.position();
            this.length = length;
        }

        void flushed() { future.complete(null); }
        void flushFailed(Throwable t) { future.completeExceptionally(t); }
        ActiveSegment<?, ?> holder() { return ActiveSegment.this; }

        void write(K id, ByteBuffer record)
        {
            try
            {
                EntrySerializer.write(id, record, keySupport, out, descriptor.userVersion);
                metadata.update();
                index.update(id, start, length);
            }
            catch (IOException e)
            {
                throw new JournalWriteError(descriptor, file, e);
            }
        }

        @Override public int start() { return start; }
        @Override public void awaitUninterruptibly() { future.join(); }
        @Override public void onFlush(OnFlush onFlush) { future.whenComplete((v, t) -> { if (t == null) onFlush.success(); else onFlush.failure(t); }); }
        int end() { return start + length; }
        public long segment() { return descriptor.timestamp; }

        @Override
        public int compareTo(Allocation o)
        {
            int cmp = Long.compare(segment(), o.segment());
            return cmp != 0 ? cmp : Integer.compare(start, o.start);
        }
    }

    @Override
    public String toString()
    {
        return "ActiveSegment{" + descriptor.timestamp + '}';
    }
}
