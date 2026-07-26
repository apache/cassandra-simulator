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

package org.apache.cassandra.simulator.test.step;

import java.util.concurrent.locks.LockSupport;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies capture and wakeup ordering for LockSupport park and unpark operations.
 */
public class LockSupportParkUnparkTest extends StepApiTestSupport
{
    private static Simulator instrumentedSimulator(long seed)
    {
        Simulator sim = new Simulator(seed, "org/apache/cassandra/simulator/test/");
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void lockSupportPark_parkerSuspendsAndResumesViaUnpark()
    {
        try (Simulator sim = instrumentedSimulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            // Thread.start() replaces the original Thread with an InterceptibleThread.
            // Capture the running thread so unpark targets the simulated thread.
            Thread[] parkerRef = { null };

            var ready = CassandraCountDownLatch.newCountDownLatch(1);
            var done  = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                parkerRef[0] = Thread.currentThread();
                ready.decrement();
                LockSupport.park();
                done.decrement();
            }, "parker").start();

            new Thread(() -> {
                try { ready.await(); } catch (InterruptedException e) { return; }
                LockSupport.unpark(parkerRef[0]);
                done.decrement();
            }, "unparker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }).enableDebug())
        {
            ObservableAction park = session.stepUntil(ObservableAction.Kind.PARK_CAPTURED).orElseThrow();
            assertTrue(park.threadName().contains("parker"));

            ObservableAction unpark = session.stepUntil(ObservableAction.Kind.UNPARK_CAPTURED).orElseThrow();
            assertTrue(unpark.threadName().contains("unparker"));
            assertTrue(park.sequence() < unpark.sequence());

            ObservableAction wakeup = session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
            assertEquals(Long.valueOf(park.threadId()), wakeup.targetThreadId());
            assertTrue(unpark.sequence() < wakeup.sequence());

            session.runToEnd();
        }
    }

    @Test
    void lockSupportParkNanos_nothingHappensWithoutStep()
    {
        try (Simulator sim = instrumentedSimulator(42L);
             Session session = sim.byStep((SerializableRunnable) () -> {
            Thread[] parkerRef = { null };
            var ready = CassandraCountDownLatch.newCountDownLatch(1);
            var done  = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                parkerRef[0] = Thread.currentThread();
                ready.decrement();
                SharedTestState.parkCount.incrementAndGet();
                LockSupport.parkNanos(Long.MAX_VALUE / 2);
                SharedTestState.unparkCount.incrementAndGet();
                done.decrement();
            }, "parker").start();

            new Thread(() -> {
                try { ready.await(); } catch (InterruptedException e) { return; }
                LockSupport.unpark(parkerRef[0]);
                done.decrement();
            }, "unparker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }).enableDebug())
        {
            assertEquals(0, SharedTestState.parkCount.get(), "nothing has run");
            assertEquals(0, SharedTestState.unparkCount.get(), "nothing has run");

            ObservableAction park = session.stepUntil(ObservableAction.Kind.PARK_CAPTURED).orElseThrow();
            assertTrue(park.threadName().contains("parker"));
            assertEquals(1, SharedTestState.parkCount.get(), "parker reached parkNanos and is suspended");
            assertEquals(0, SharedTestState.unparkCount.get(), "parkNanos has not returned");

            ObservableAction unpark = session.stepUntil(ObservableAction.Kind.UNPARK_CAPTURED).orElseThrow();
            assertTrue(unpark.threadName().contains("unparker"));
            assertTrue(park.sequence() < unpark.sequence());
            assertEquals(0, SharedTestState.unparkCount.get(), "wakeup is queued but not delivered");

            ObservableAction wakeup = session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
            assertEquals(Long.valueOf(park.threadId()), wakeup.targetThreadId());
            assertTrue(unpark.sequence() < wakeup.sequence());
            assertEquals(1, SharedTestState.unparkCount.get(), "parkNanos returned after scheduled wakeup");
        }
    }
}
