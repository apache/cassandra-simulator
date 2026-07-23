package org.apache.cassandra.io.util;

import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileAttributeView;

public final class PathUtils
{
    private PathUtils() {}

    @FunctionalInterface
    public interface FileStoreToLong
    {
        long applyAsLong(FileStore fileStore) throws IOException;
    }

    public static long tryGetSpace(Path path, FileStoreToLong fn)
    {
        try
        {
            return fn.applyAsLong(Files.getFileStore(path));
        }
        catch (Exception e)
        {
            return Long.MAX_VALUE;
        }
    }
}
