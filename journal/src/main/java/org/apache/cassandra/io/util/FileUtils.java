package org.apache.cassandra.io.util;

import java.io.Closeable;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;

public final class FileUtils
{
    private static final Object UNSAFE;
    private static final Method INVOKE_CLEANER;

    static
    {
        Object unsafe = null;
        Method invokeCleaner = null;
        try
        {
            Class<?> unsafeClass = Class.forName("sun.misc.Unsafe");
            Field field = unsafeClass.getDeclaredField("theUnsafe");
            field.setAccessible(true);
            unsafe = field.get(null);
            invokeCleaner = unsafeClass.getMethod("invokeCleaner", ByteBuffer.class);
        }
        catch (Throwable ignore)
        {
        }
        UNSAFE = unsafe;
        INVOKE_CLEANER = invokeCleaner;
    }

    private FileUtils() {}

    public static void clean(ByteBuffer buffer)
    {
        if (buffer == null || !buffer.isDirect() || UNSAFE == null || INVOKE_CLEANER == null)
            return;
        try
        {
            INVOKE_CLEANER.invoke(UNSAFE, buffer);
        }
        catch (Throwable ignore)
        {
        }
    }

    public static void closeQuietly(Closeable closeable)
    {
        if (closeable == null)
            return;
        try
        {
            closeable.close();
        }
        catch (Exception ignore)
        {
        }
    }

    public static void closeQuietly(AutoCloseable closeable)
    {
        if (closeable == null)
            return;
        try
        {
            closeable.close();
        }
        catch (Exception ignore)
        {
        }
    }
}
