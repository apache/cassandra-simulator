package org.apache.cassandra.journal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.NoSuchFileException;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.Closeable;
import org.apache.cassandra.utils.Throwables;

public final class StaticSegment<K, V> extends Segment<K, V>
{
    final FileChannel channel;
    final int fsyncLimit;
    private final OnDiskIndex<K> index;

    private StaticSegment(Descriptor descriptor, FileChannel channel, MappedByteBuffer buffer, OnDiskIndex<K> index, Metadata metadata, KeySupport<K> keySupport)
    {
        super(descriptor, metadata, keySupport);
        this.channel = channel;
        this.buffer = buffer;
        this.index = index;
        this.fsyncLimit = metadata.fsyncLimit();
    }

    static <K, V> List<Segment<K, V>> open(Collection<Descriptor> descriptors, KeySupport<K> keySupport)
    {
        List<Segment<K, V>> segments = new ArrayList<>(descriptors.size());
        for (Descriptor descriptor : descriptors)
            segments.add(open(descriptor, keySupport));
        return segments;
    }

    static <K, V> StaticSegment<K, V> open(Descriptor descriptor, KeySupport<K> keySupport)
    {
        if (!Component.DATA.existsFor(descriptor))
            throw new IllegalArgumentException("Data file for segment " + descriptor + " doesn't exist");

        Metadata metadata = Component.METADATA.existsFor(descriptor) ? Metadata.load(descriptor) : Metadata.rebuildAndPersist(descriptor, keySupport);
        OnDiskIndex<K> index = Component.INDEX.existsFor(descriptor) ? OnDiskIndex.open(descriptor, keySupport) : OnDiskIndex.rebuildAndPersist(descriptor, keySupport, metadata.fsyncLimit());

        try
        {
            File file = descriptor.fileFor(Component.DATA);
            FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ);
            MappedByteBuffer buffer = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size());
            return new StaticSegment<>(descriptor, channel, buffer, index, metadata, keySupport);
        }
        catch (IOException e)
        {
            throw new JournalReadError(descriptor, Component.DATA, e);
        }
    }

    @Override public void close(Journal<K, V> journal)
    {
        index.close();
        FileUtils.closeQuietly(channel);
        FileUtils.clean(buffer);
        buffer = null;
    }

    void discard(Journal<K, V> journal)
    {
        close(journal);
        Throwable fail = null;
        for (Component component : Component.VALUES)
        {
            try { descriptor.fileFor(component).deleteIfExists(); }
            catch (Throwable t) { fail = Throwables.merge(fail, t); }
        }
        Throwables.maybeFail(fail);
    }

    @Override OnDiskIndex<K> index() { return index; }
    @Override boolean isActive() { return false; }
    @Override ActiveSegment<K, V> asActive() { throw new UnsupportedOperationException(); }
    @Override StaticSegment<K, V> asStatic() { return this; }

    @Override
    boolean read(int offset, int size, EntrySerializer.EntryHolder<K> into)
    {
        ByteBuffer duplicate = buffer.duplicate().position(offset).limit(offset + size);
        try
        {
            return 0 <= EntrySerializer.tryRead(into, keySupport, duplicate, fsyncLimit, descriptor.userVersion);
        }
        catch (IOException e)
        {
            throw new JournalReadError(descriptor, file, e);
        }
    }

    void forEachRecord(RecordConsumer<K> consumer)
    {
        try (SequentialReader<K> reader = sequentialReader(descriptor, keySupport, fsyncLimit))
        {
            while (reader.advance())
                consumer.accept(descriptor.timestamp, reader.offset(), reader.key(), reader.record(), descriptor.userVersion);
        }
    }

    static abstract class Reader<K> implements Closeable
    {
        enum State { RESET, ADVANCED, EOF }
        public final Descriptor descriptor;
        protected final KeySupport<K> keySupport;
        protected final File file;
        protected final FileChannel channel;
        protected final MappedByteBuffer buffer;
        protected final EntrySerializer.EntryHolder<K> holder = new EntrySerializer.EntryHolder<>();
        protected int offset = -1;
        protected State state = State.RESET;

        Reader(Descriptor descriptor, KeySupport<K> keySupport)
        {
            this.descriptor = descriptor;
            this.keySupport = keySupport;
            this.file = descriptor.fileFor(Component.DATA);
            try
            {
                this.channel = file.newReadChannel();
                this.buffer = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size());
            }
            catch (NoSuchFileException e)
            {
                throw new IllegalArgumentException("Data file for segment " + descriptor + " doesn't exist");
            }
            catch (IOException e)
            {
                throw new JournalReadError(descriptor, file, e);
            }
        }

        @Override public void close() { FileUtils.closeQuietly(channel); FileUtils.clean(buffer); }
        public abstract boolean advance();
        public int offset() { ensureHasAdvanced(); return offset; }
        public K key() { ensureHasAdvanced(); return holder.key; }
        public ByteBuffer record() { ensureHasAdvanced(); return holder.value; }
        protected void ensureHasAdvanced() { if (state != State.ADVANCED) throw new IllegalStateException("Must call advance() before accessing entry content"); }
        protected boolean eof() { state = State.EOF; return false; }
    }

    static <K> SequentialReader<K> sequentialReader(Descriptor descriptor, KeySupport<K> keySupport, int fsyncedLimit)
    {
        return new SequentialReader<>(descriptor, keySupport, fsyncedLimit);
    }

    static final class SequentialReader<K> extends Reader<K>
    {
        private final int fsyncedLimit;
        SequentialReader(Descriptor descriptor, KeySupport<K> keySupport, int fsyncedLimit) { super(descriptor, keySupport); this.fsyncedLimit = fsyncedLimit; }
        @Override public boolean advance() { if (state == State.EOF) return false; reset(); return buffer.hasRemaining() ? doAdvance() : eof(); }
        private boolean doAdvance() { offset = buffer.position(); try { int length = EntrySerializer.tryRead(holder, keySupport, buffer.duplicate(), fsyncedLimit, descriptor.userVersion); if (length < 0) return eof(); buffer.position(offset + length); state = State.ADVANCED; return true; } catch (IOException e) { throw new JournalReadError(descriptor, file, e); } }
        private void reset() { offset = -1; holder.clear(); state = State.RESET; }
    }

    public KeyOrderReader<K> keyOrderReader()
    {
        return new KeyOrderReader<>(descriptor, keySupport, index.reader());
    }

    public static final class KeyOrderReader<K> extends Reader<K> implements Comparable<KeyOrderReader<K>>
    {
        private final OnDiskIndex<K>.IndexReader indexReader;
        KeyOrderReader(Descriptor descriptor, KeySupport<K> keySupport, OnDiskIndex<K>.IndexReader indexReader) { super(descriptor, keySupport); this.indexReader = indexReader; }
        @Override public boolean advance() { if (!indexReader.advance()) return eof(); offset = indexReader.offset(); buffer.limit(offset + indexReader.recordSize()).position(offset); try { EntrySerializer.read(holder, keySupport, buffer, descriptor.userVersion); } catch (IOException e) { throw new JournalReadError(descriptor, file, e); } state = State.ADVANCED; return true; }
        @Override public int compareTo(KeyOrderReader<K> that) { this.ensureHasAdvanced(); that.ensureHasAdvanced(); int cmp = keySupport.compare(this.key(), that.key()); if (cmp != 0) return cmp; cmp = Long.compare(that.descriptor.timestamp, this.descriptor.timestamp); return cmp != 0 ? cmp : Integer.compare(that.offset, this.offset); }
    }
}
