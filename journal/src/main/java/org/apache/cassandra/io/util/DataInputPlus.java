package org.apache.cassandra.io.util;

import java.io.DataInput;
import java.io.IOException;

public interface DataInputPlus extends DataInput, AutoCloseable
{
    default void skipBytesFully(int count) throws IOException
    {
        int skipped = 0;
        while (skipped < count)
        {
            int cur = skipBytes(count - skipped);
            if (cur <= 0)
                throw new IOException("Unexpected EOF");
            skipped += cur;
        }
    }

    default int available() throws IOException
    {
        return 0;
    }

    @Override
    default void close() throws IOException {}
}
