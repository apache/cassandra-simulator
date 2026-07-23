package org.apache.cassandra.utils;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.zip.CRC32;

public final class Crc
{
    public static class InvalidCrc extends IOException
    {
        public InvalidCrc(int read, int expected)
        {
            super("Invalid CRC read=" + read + " expected=" + expected);
        }
    }

    private Crc() {}

    public static CRC32 crc32()
    {
        return new CRC32();
    }

    public static void updateCrc32(CRC32 crc, ByteBuffer buffer, int start, int end)
    {
        ByteBuffer dup = buffer.duplicate();
        dup.position(start).limit(end);
        crc.update(dup);
    }
}
