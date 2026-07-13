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
package org.apache.cassandra.journal;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.io.util.File;

import static org.assertj.core.api.Assertions.assertThat;

public class DescriptorTest
{
    @Test
    public void serde() throws IOException
    {
        for (Descriptor descriptor : descriptors())
            assertThat(Descriptor.fromFile(descriptor.fileFor(Component.DATA))).isEqualTo(descriptor);
    }

    @Test
    public void isTmp() throws IOException
    {
        for (Descriptor descriptor : descriptors())
        {
            for (Component comp : Component.values())
            {
                assertThat(Descriptor.isTmpFile(descriptor.tmpFileFor(comp))).isTrue();
                assertThat(Descriptor.isTmpFile(descriptor.fileFor(comp))).isFalse();
            }
        }
    }

    @Test
    public void list() throws IOException
    {
        for (int i = 0; i < 32; i++)
        {
            File dir = tempDir();
            List<Descriptor> expected = descriptors(dir, i % 8 + 1);
            for (Descriptor descriptor : expected)
                descriptor.fileFor(Component.DATA).createFileIfNotExists();
            assertThat(Descriptor.list(dir)).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    @Test
    public void order() throws IOException
    {
        List<Descriptor> descriptors = descriptors();
        Collections.shuffle(descriptors, new Random(1));
        Collections.sort(descriptors);

        Descriptor last = descriptors.get(0);
        for (int i = 1; i < descriptors.size(); i++)
        {
            Descriptor current = descriptors.get(i);
            assertThat(current.directory).isEqualTo(last.directory);
            assertThat(current.timestamp).isGreaterThanOrEqualTo(last.timestamp);
            if (current.timestamp == last.timestamp)
                assertThat(current.generation).isGreaterThanOrEqualTo(last.generation);
            if (current.timestamp == last.timestamp && current.generation == last.generation)
                assertThat(current.journalVersion).isGreaterThanOrEqualTo(last.journalVersion);
            if (current.timestamp == last.timestamp
                && current.generation == last.generation
                && current.journalVersion == last.journalVersion)
                assertThat(current.userVersion).isGreaterThanOrEqualTo(last.userVersion);
            last = current;
        }
    }

    private static List<Descriptor> descriptors() throws IOException
    {
        return descriptors(tempDir(), 64);
    }

    private static List<Descriptor> descriptors(File dir, int count)
    {
        Random random = new Random(1);
        List<Descriptor> descriptors = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            descriptors.add(new Descriptor(dir, random.nextInt(8), random.nextInt(8), random.nextInt(8), random.nextInt(8)));
        return descriptors;
    }

    private static File tempDir() throws IOException
    {
        File dir = new File(Files.createTempDirectory("descriptor-test"));
        dir.deleteRecursiveOnExit();
        return dir;
    }
}
