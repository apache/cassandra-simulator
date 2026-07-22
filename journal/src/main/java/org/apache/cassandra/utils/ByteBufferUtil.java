package org.apache.cassandra.utils;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public final class ByteBufferUtil
{
    private ByteBufferUtil() {}

    public static ByteBuffer bytes(String value)
    {
        return ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8));
    }

    public static void copyBytes(ByteBuffer src, int srcPos, ByteBuffer dst, int dstPos, int length)
    {
        ByteBuffer s = src.duplicate();
        ByteBuffer d = dst.duplicate();
        s.position(srcPos).limit(srcPos + length);
        d.position(dstPos).limit(dstPos + length);
        d.put(s);
    }
}
