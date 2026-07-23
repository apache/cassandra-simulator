package org.apache.cassandra.utils;

public interface Closeable extends AutoCloseable
{
    @Override
    void close();
}
