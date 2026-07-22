package org.apache.cassandra.utils;

import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;

import org.apache.cassandra.io.util.File;

public final class SyncUtil
{
    private SyncUtil() {}

    public static void force(MappedByteBuffer buffer)
    {
    }

    public static void trySyncDir(File dir)
    {
    }
}
