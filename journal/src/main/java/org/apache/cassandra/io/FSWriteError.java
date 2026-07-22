package org.apache.cassandra.io;

public class FSWriteError extends RuntimeException
{
    public FSWriteError(Throwable cause, Object path)
    {
        super(String.valueOf(path), cause);
    }
}
