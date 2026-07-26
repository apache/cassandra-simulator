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

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that instrumented MONITORENTER operations create scheduler actions.
 */
public class MonitorEnterTest extends StepApiTestSupport
{
    private static Simulator instrumentedSimulator(long seed, float monitorDelayChance)
    {
        Simulator sim = new Simulator(seed, monitorDelayChance, "org/apache/cassandra/simulator/test/");
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void synchronizedBlock_monitorEntryIsSchedulingPoint()
    {
        try (Simulator sim = instrumentedSimulator(42L, 1.0f);
             Session session = sim.byStep((SerializableRunnable) () -> {
            Object lock = new Object();
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                synchronized (lock) { SharedTestState.eventCount.incrementAndGet(); }
                done.decrement();
            }, "A").start();

            new Thread(() -> {
                synchronized (lock) { SharedTestState.eventCount.incrementAndGet(); }
                done.decrement();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            assertEquals(0, SharedTestState.eventCount.get(), "nothing ran yet");

            int steps = 0;
            while (session.hasNext())
            {
                assertTrue(session.stepThrough(1));
                steps++;
            }

            assertEquals(2, SharedTestState.eventCount.get(), "both threads entered the synchronized block");

            // The outer action and two worker actions need at most four steps without
            // monitor delays. Forced MONITORENTER delays add scheduler actions.
            assertTrue(steps > 4, "monitor delay chance 1.0f must have created extra scheduling steps; got: " + steps);
        }
    }
}
