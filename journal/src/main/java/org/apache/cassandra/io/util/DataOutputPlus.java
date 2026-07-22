package org.apache.cassandra.io.util;

import java.io.DataOutput;
import java.io.IOException;

public interface DataOutputPlus extends DataOutput, AutoCloseable
{
    @Override
    default void close() throws IOException {}
}
