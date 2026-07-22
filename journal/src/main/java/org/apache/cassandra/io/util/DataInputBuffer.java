package org.apache.cassandra.io.util;

import java.io.IOException;
import java.nio.ByteBuffer;

public class DataInputBuffer implements DataInputPlus
{
    private final ByteBuffer buffer;

    public DataInputBuffer(ByteBuffer buffer, boolean duplicate)
    {
        this.buffer = duplicate ? buffer.duplicate() : buffer.slice();
    }

    @Override public void readFully(byte[] b) { readFully(b, 0, b.length); }
    @Override public void readFully(byte[] b, int off, int len) { buffer.get(b, off, len); }
    @Override public int skipBytes(int n) { int k = Math.min(n, buffer.remaining()); buffer.position(buffer.position() + k); return k; }
    @Override public boolean readBoolean() { return buffer.get() != 0; }
    @Override public byte readByte() { return buffer.get(); }
    @Override public int readUnsignedByte() { return Byte.toUnsignedInt(buffer.get()); }
    @Override public short readShort() { return buffer.getShort(); }
    @Override public int readUnsignedShort() { return Short.toUnsignedInt(buffer.getShort()); }
    @Override public char readChar() { return buffer.getChar(); }
    @Override public int readInt() { return buffer.getInt(); }
    @Override public long readLong() { return buffer.getLong(); }
    @Override public float readFloat() { return buffer.getFloat(); }
    @Override public double readDouble() { return buffer.getDouble(); }
    @Override public String readLine() throws IOException { throw new UnsupportedOperationException(); }
    @Override public String readUTF() throws IOException { throw new UnsupportedOperationException(); }
    @Override public int available() { return buffer.remaining(); }
}
