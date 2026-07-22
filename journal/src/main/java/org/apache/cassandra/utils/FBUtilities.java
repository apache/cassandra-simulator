package org.apache.cassandra.utils;

import java.util.zip.Checksum;

public final class FBUtilities
{
    private FBUtilities() {}

    public static void updateChecksumInt(Checksum crc, int value)
    {
        crc.update((value >>> 24) & 0xff);
        crc.update((value >>> 16) & 0xff);
        crc.update((value >>> 8) & 0xff);
        crc.update(value & 0xff);
    }

    public static void updateChecksumLong(Checksum crc, long value)
    {
        for (int shift = 56; shift >= 0; shift -= 8)
            crc.update((int) ((value >>> shift) & 0xff));
    }
}
