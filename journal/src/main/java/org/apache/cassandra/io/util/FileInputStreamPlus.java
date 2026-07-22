package org.apache.cassandra.io.util;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.FileInputStream;
import java.io.IOException;

public class FileInputStreamPlus extends DataInputStream implements DataInputPlus
{
    public FileInputStreamPlus(File file) throws IOException
    {
        super(new BufferedInputStream(new FileInputStream(file.toPath().toFile())));
    }

    @Override
    public int available() throws IOException
    {
        return super.available();
    }
}
