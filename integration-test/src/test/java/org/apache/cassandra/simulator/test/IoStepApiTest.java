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

package org.apache.cassandra.simulator.test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.cassandra.simulator.io.InstrumentedFile;
import org.apache.cassandra.simulator.io.IoOperationListener;
import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.simulator.systems.InterceptorOfSystemMethods;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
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
            public void beforePreIoPark()
            {
                SharedTestState.parkCount.incrementAndGet();
            }

            @Override
            public void afterPreIoPark()
            {
                SharedTestState.unparkCount.incrementAndGet();
            }
        });
    }

    @AfterEach
    void clearListener()
    {
        InstrumentedFile.setListener(null);
    }

    private static Simulator simulator(long seed)
    {
        return new Simulator(seed, "org/apache/cassandra/simulator/test/");
    }

    private static Simulator instrumentedSimulator(long seed)
    {
        Simulator sim = simulator(seed);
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
            try (Simulator sim = instrumentedSimulator(42L);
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
            }).enableDebug())
            {
                ObservableAction preIo = session.stepUntil(ObservableAction.Kind.PRE_IO_CAPTURED).orElseThrow();
                assertTrue(preIo.threadName().contains("exists"));
                assertEquals(0, SharedTestState.eventCount.get(), "host I/O has not executed");

                ObservableAction observer = session.stepUntil(InstrumentedCassandraCountDownLatch.DECREMENT).orElseThrow();
                assertTrue(observer.threadName().contains("observer"));
                assertEquals(0, SharedTestState.eventCount.get(), "another runnable executed before the continuation");

                ObservableAction resumed = session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
                assertEquals(Long.valueOf(preIo.threadId()), resumed.targetThreadId());
                assertEquals(1, SharedTestState.eventCount.get(), "host I/O executed after the continuation fired");
            }
        }
        finally
        {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void immediateContinuationIsValid() throws Exception
    {
        Path path = Files.createTempFile("sim-io-immediate", ".tmp");
        try
        {
            String pathString = path.toString();
            try (Simulator sim = simulator(42L);
                 Session session = sim.byStep((SerializableRunnable) () -> {
                     if (new InstrumentedFile(Path.of(pathString)).exists())
                         SharedTestState.eventCount.incrementAndGet();
                 }).enableDebug())
            {
                ObservableAction preIo = session.stepUntil(ObservableAction.Kind.PRE_IO_CAPTURED).orElseThrow();
                assertEquals(0, SharedTestState.eventCount.get());

                ObservableAction resumed = session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
                assertEquals(Long.valueOf(preIo.threadId()), resumed.targetThreadId());
                assertEquals(1, SharedTestState.eventCount.get());
                assertFalse(session.hasNext());
            }
        }
        finally
        {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void continuationPreservesThreadAndInterruptStatus() throws Exception
    {
        Path path = Files.createTempFile("sim-io-interrupt", ".tmp");
        AtomicReference<Thread> before = new AtomicReference<>();
        AtomicReference<Thread> after = new AtomicReference<>();
        InstrumentedFile.setListener(new IoOperationListener()
        {
            @Override
            public void beforePreIoPark()
            {
                before.set(Thread.currentThread());
            }

            @Override
            public void afterPreIoPark()
            {
                after.set(Thread.currentThread());
            }
        });

        try
        {
            String pathString = path.toString();
            try (Simulator sim = simulator(42L);
                 Session session = sim.byStep((SerializableRunnable) () -> {
                     Thread.currentThread().interrupt();
                     new InstrumentedFile(Path.of(pathString)).exists();
                     if (Thread.currentThread().isInterrupted())
                         SharedTestState.eventCount.incrementAndGet();
                 }))
            {
                assertTrue(session.step());
                assertNotNull(before.get());
                assertNotSame(Thread.currentThread(), before.get());
                assertNull(after.get());

                assertTrue(session.step());
                assertSame(before.get(), after.get());
                assertEquals(1, SharedTestState.eventCount.get());
            }
        }
        finally
        {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void preIoConsumesNoRandomDecision() throws Exception
    {
        long seed = 42L;
        try (Simulator sim = simulator(seed))
        {
            sim.simulate((SerializableRunnable) () -> {
                UUID uuid = InterceptorOfSystemMethods.Global.randomUUID();
                SharedTestState.value1.set(uuid.getMostSignificantBits());
                SharedTestState.value2.set(uuid.getLeastSignificantBits());
            });
        }
        UUID expected = new UUID(SharedTestState.value1.get(), SharedTestState.value2.get());

        SharedTestState.reset();
        Path path = Files.createTempFile("sim-io-random", ".tmp");
        try
        {
            String pathString = path.toString();
            try (Simulator sim = simulator(seed))
            {
                sim.simulate((SerializableRunnable) () -> {
                    new InstrumentedFile(Path.of(pathString)).exists();
                    UUID uuid = InterceptorOfSystemMethods.Global.randomUUID();
                    SharedTestState.value1.set(uuid.getMostSignificantBits());
                    SharedTestState.value2.set(uuid.getLeastSignificantBits());
                });
            }

            assertEquals(expected, new UUID(SharedTestState.value1.get(), SharedTestState.value2.get()));
            assertEquals(1, SharedTestState.parkCount.get());
            assertEquals(1, SharedTestState.unparkCount.get());
        }
        finally
        {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void nonSimulatorExecutionDoesNotPause() throws Exception
    {
        Path path = Files.createTempFile("sim-io-unsimulated", ".tmp");
        try
        {
            assertTrue(new InstrumentedFile(path).exists());
            assertEquals(1, SharedTestState.parkCount.get());
            assertEquals(1, SharedTestState.unparkCount.get());
        }
        finally
        {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void deterministicEvaluationDoesNotPause() throws Exception
    {
        Path path = Files.createTempFile("sim-io-deterministic", ".tmp");
        try
        {
            String pathString = path.toString();
            try (Simulator sim = simulator(42L);
                 Session session = sim.byStep((SerializableRunnable) () -> {
                     Runnable operation = () -> {
                         if (new InstrumentedFile(Path.of(pathString)).exists())
                             SharedTestState.eventCount.incrementAndGet();
                     };
                     try
                     {
                         Class.forName("org.apache.cassandra.simulator.systems.InterceptibleThread")
                              .getMethod("runDeterministic", Runnable.class)
                              .invoke(null, operation);
                     }
                     catch (ReflectiveOperationException e)
                     {
                         throw new RuntimeException(e);
                     }
                 }))
            {
                assertTrue(session.step());
                assertEquals(1, SharedTestState.parkCount.get());
                assertEquals(1, SharedTestState.unparkCount.get());
                assertEquals(1, SharedTestState.eventCount.get());
                assertFalse(session.hasNext());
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
            try (Simulator sim = instrumentedSimulator(42L);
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
