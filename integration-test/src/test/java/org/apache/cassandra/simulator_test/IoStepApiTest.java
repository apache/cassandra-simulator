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

package org.apache.cassandra.simulator_test;

import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.cassandra.simulator.io.InstrumentedFile;
import org.apache.cassandra.simulator.io.IoOperationListener;
import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class IoStepApiTest
{
    @BeforeEach
    void resetSharedState()
    {
        SharedTestState.reset();
        InstrumentedFile.setListener(new IoOperationListener()
        {
            @Override
            public void beforeIoStep()
            {
                SharedTestState.parkCount.incrementAndGet();
            }

            @Override
            public void afterIoStep()
            {
                SharedTestState.unparkCount.incrementAndGet();
            }
        });
    }

    private static Simulator simulator(long seed)
    {
        Simulator sim = new Simulator(seed);
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void fileExists_isParkableAndResumableIoStep() throws Exception
    {
        Path path = Files.createTempFile("sim-io-exists", ".tmp");
        try
        {
            String pathString = path.toString();
            try (Simulator sim = simulator(42L);
                 Session session = sim.byStep((SerializableRunnable) () -> {
                var done = CassandraCountDownLatch.newCountDownLatch(2);

                new Thread(() -> {
                    boolean exists = new InstrumentedFile(Path.of(pathString)).exists();
                    if (exists)
                        SharedTestState.eventCount.incrementAndGet();
                    done.decrement();
                }, "exists").start();

                new Thread(() -> {
                    SharedTestState.threadRan.incrementAndGet();
                    done.decrement();
                }, "observer").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }))
            {
                assertEquals(0, SharedTestState.parkCount.get(), "step 0: no I/O boundary reached");
                assertEquals(0, SharedTestState.eventCount.get(), "step 0: exists() has not completed");

                assertTrue(session.stepThrough(1));
                assertEquals(0, SharedTestState.parkCount.get(), "step 1: threads queued, not run");

                assertTrue(session.stepThrough(1));
                assertEquals(1, SharedTestState.parkCount.get(), "step 2: exists() reached an I/O step");
                assertEquals(0, SharedTestState.unparkCount.get(), "step 2: exists() is parked before host Files.exists");
                assertEquals(0, SharedTestState.eventCount.get(), "step 2: exists() completion is not visible");

                assertTrue(session.stepThrough(1));
                assertEquals(1, SharedTestState.threadRan.get(), "step 3: another runnable ran while I/O was parked");
                assertEquals(0, SharedTestState.eventCount.get(), "step 3: exists() is still not complete");

                assertTrue(session.stepThrough(1));
                assertEquals(1, SharedTestState.unparkCount.get(), "step 4: exists() resumed after the I/O step");
                assertEquals(1, SharedTestState.eventCount.get(), "step 4: exists() result is now visible");
            }
        }
        finally
        {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void fileDeleteIfExists_isParkableAndResumableIoStep() throws Exception
    {
        Path path = Files.createTempFile("sim-io-delete", ".tmp");
        try
        {
            String pathString = path.toString();
            try (Simulator sim = simulator(42L);
                 Session session = sim.byStep((SerializableRunnable) () -> {
                var done = CassandraCountDownLatch.newCountDownLatch(2);

                new Thread(() -> {
                    new InstrumentedFile(Path.of(pathString)).deleteIfExists();
                    SharedTestState.eventCount.incrementAndGet();
                    done.decrement();
                }, "delete").start();

                new Thread(() -> {
                    SharedTestState.threadRan.incrementAndGet();
                    done.decrement();
                }, "observer").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }))
            {
                assertTrue(Files.exists(path), "step 0: host file exists before simulation");

                assertTrue(session.stepThrough(1));
                assertTrue(Files.exists(path), "step 1: delete thread queued, file still exists");

                assertTrue(session.stepThrough(1));
                assertEquals(1, SharedTestState.parkCount.get(), "step 2: delete reached an I/O step");
                assertEquals(0, SharedTestState.unparkCount.get(), "step 2: delete is parked before host Files.deleteIfExists");
                assertEquals(0, SharedTestState.eventCount.get(), "step 2: delete completion is not visible");
                assertTrue(Files.exists(path), "step 2: host file has not been deleted before release");

                assertTrue(session.stepThrough(1));
                assertEquals(1, SharedTestState.threadRan.get(), "step 3: another runnable ran while delete was parked");
                assertTrue(Files.exists(path), "step 3: host file still has not been deleted");

                assertTrue(session.stepThrough(1));
                assertEquals(1, SharedTestState.unparkCount.get(), "step 4: delete resumed after the I/O step");
                assertEquals(1, SharedTestState.eventCount.get(), "step 4: delete completion is now visible");
                assertFalse(Files.exists(path), "step 4: host file was deleted only after release");
            }
        }
        finally
        {
            Files.deleteIfExists(path);
        }
    }
}
