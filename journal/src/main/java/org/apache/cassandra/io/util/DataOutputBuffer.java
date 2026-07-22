package org.apache.cassandra.io.util;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;

public class DataOutputBuffer extends OutputStream implements DataOutputPlus
{
    public static final ThreadLocal<DataOutputBuffer> scratchBuffer = ThreadLocal.withInitial(() -> new DataOutputBuffer(256));

    private byte[] data;
    private int length;
    private final DataOutputStream dos;

    public DataOutputBuffer(int initialCapacity)
    {
        this.data = new byte[initialCapacity];
        this.dos = new DataOutputStream(this);
    }

    private void ensureCapacity(int extra)
    {
        int needed = length + extra;
        if (needed > data.length)
            data = Arrays.copyOf(data, Math.max(needed, data.length * 2));
    }

    public int getLength()
    {
        return length;
    }

    public ByteBuffer unsafeGetBufferAndFlip()
    {
        return ByteBuffer.wrap(data, 0, length);
    }

    public ByteBuffer buffer()
    {
        return ByteBuffer.wrap(Arrays.copyOf(data, length));
    }

    @Override public void write(int b) { ensureCapacity(1); data[length++] = (byte) b; }
    @Override public void write(byte[] b, int off, int len) { ensureCapacity(len); System.arraycopy(b, off, data, length, len); length += len; }
    @Override public void writeBoolean(boolean v) throws IOException { dos.writeBoolean(v); }
    @Override public void writeByte(int v) throws IOException { dos.writeByte(v); }
    @Override public void writeShort(int v) throws IOException { dos.writeShort(v); }
    @Override public void writeChar(int v) throws IOException { dos.writeChar(v); }
    @Override public void writeInt(int v) throws IOException { dos.writeInt(v); }
    @Override public void writeLong(long v) throws IOException { dos.writeLong(v); }
    @Override public void writeFloat(float v) throws IOException { dos.writeFloat(v); }
    @Override public void writeDouble(double v) throws IOException { dos.writeDouble(v); }
    @Override public void writeBytes(String s) throws IOException { dos.writeBytes(s); }
    @Override public void writeChars(String s) throws IOException { dos.writeChars(s); }
    @Override public void writeUTF(String s) throws IOException { dos.writeUTF(s); }
    @Override public void close() { length = 0; }
}
