/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.simulator.io;

import java.io.FilenameFilter;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

import org.apache.cassandra.io.util.File;
import org.apache.cassandra.simulator.systems.InterceptorOfSystemMethods;
import org.apache.cassandra.simulator.systems.PerClassLoader;

/**
 * First-cut simulator I/O wrapper for Cassandra's File abstraction.
 *
 * The simulator redirects construction of File to this subclass.
 * Overridden methods insert a scheduler-controlled boundary immediately before the underlying
 * host file-system operation. The operation still runs synchronously on real files, but its
 * completion is not visible to the caller until the simulator schedules this thread again.
 */
@PerClassLoader
public class InstrumentedFile extends File
{
    public InstrumentedFile(Path path)
    {
        super(path);
    }

    // nosemgrep: java.no-fqn -- Cassandra File is already imported
    public InstrumentedFile(java.io.File file)
    {
        super(file);
    }

    public InstrumentedFile(File parent, String child)
    {
        super(parent, child);
    }

    @Override
    public boolean exists()
    {
        ioStep();
        return Files.exists(toPath());
    }

    @Override
    public boolean createFileIfNotExists() throws IOException
    {
        ioStep();
        if (Files.exists(toPath()))
            return false;
        Files.createFile(toPath());
        return true;
    }

    @Override
    public void delete()
    {
        deleteIfExists();
    }

    @Override
    public void deleteIfExists()
    {
        ioStep();
        try
        {
            Files.deleteIfExists(toPath());
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    @Override
    public FileChannel newReadChannel() throws IOException
    {
        ioStep();
        return FileChannel.open(toPath(), StandardOpenOption.READ);
    }

    @Override
    public String[] listNames(FilenameFilter filter) throws IOException
    {
        ioStep();
        // nosemgrep: java.no-fqn -- Cassandra File is already imported
        java.io.File[] files = toPath().toFile().listFiles((dir, name) -> filter.accept(dir, name));
        if (files == null)
            return new String[0];
        String[] names = new String[files.length];
        for (int i = 0; i < files.length; i++)
            names[i] = files[i].getName();
        return names;
    }

    @Override
    public List<File> listUnchecked(Predicate<File> predicate)
    {
        ioStep();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(toPath()))
        {
            List<File> out = new ArrayList<>();
            for (Path p : stream)
            {
                File file = new InstrumentedFile(p);
                if (predicate.test(file))
                    out.add(file);
            }
            return out;
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static volatile IoOperationListener listener = IoOperationListener.NONE;

    public static void setListener(IoOperationListener listener)
    {
        InstrumentedFile.listener = listener == null ? IoOperationListener.NONE : listener;
    }

    private static void ioStep()
    {
        listener.beforePreIoPark();
        InterceptorOfSystemMethods.Global.preIo();
        listener.afterPreIoPark();
    }
}
