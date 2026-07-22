package org.apache.cassandra.io;

public class FSReadError extends RuntimeException
{
    public FSReadError(Throwable cause, Object path)
    {
        super(String.valueOf(path), cause);
    }
}
