package org.apache.cassandra.io.util;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;

public class FileOutputStreamPlus extends DataOutputStream implements DataOutputPlus
{
    private final FileOutputStream fos;

    public FileOutputStreamPlus(File file) throws IOException
    {
        this(new FileOutputStream(file.toPath().toFile()));
    }

    private FileOutputStreamPlus(FileOutputStream fos)
    {
        super(new BufferedOutputStream(fos));
        this.fos = fos;
    }

    public void sync() throws IOException
    {
        flush();
        fos.getFD().sync();
    }
}
