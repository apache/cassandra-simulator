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

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.simulator.test.step.StepApiTestSupport;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies capture and wakeup ordering for CassandraCountDownLatch.
 */
public class CassandraCountDownLatchStepApiTest extends StepApiTestSupport
{
    private static Simulator instrumentedSimulator(long seed)
    {
        Simulator sim = new Simulator(seed, "org/apache/cassandra/simulator/test/");
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void cassandraCountDownLatch_awaitSuspendsUntilDecrement()
    {
        try (Simulator sim = instrumentedSimulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            var latch = CassandraCountDownLatch.newCountDownLatch(1);
            var done  = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                try { latch.await(); } catch (InterruptedException e) { return; }
                SharedTestState.eventCount.incrementAndGet();
                done.decrement();
            }, "awaiter").start();

            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet();
                latch.decrement();
                done.decrement();
            }, "decrementer").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            session.enableDebug();
            assertEquals(0, SharedTestState.threadRan.get(),  "decrementer has not run yet");
            assertEquals(0, SharedTestState.eventCount.get(), "awaiter has not resumed yet");

            ObservableAction action;
            action = session.stepUntil(InstrumentedCassandraCountDownLatch.AWAIT).get();
            assertTrue(action.threadName().contains("entrypoint"));
            assertEquals(0, SharedTestState.threadRan.get(),  "decrementer not yet run");
            assertEquals(0, SharedTestState.eventCount.get(), "awaiter suspended");

            action = session.stepUntil(InstrumentedCassandraCountDownLatch.DECREMENT).get();
            assertTrue(action.threadName().contains("decrementer"));
            assertEquals(1, SharedTestState.threadRan.get(),  "decrementer ran");
            assertEquals(0, SharedTestState.eventCount.get(), "awaiter not yet resumed");

            action = session.stepUntil(InstrumentedCassandraCountDownLatch.DECREMENT).get();
            assertTrue(action.threadName().contains("awaiter"));
            assertEquals(1, SharedTestState.eventCount.get(), "awaiter resumed after decrement");
        }
    }
}
