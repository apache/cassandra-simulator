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
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Creates a chain of 10 simulated threads where each thread waits on its predecessor's
 * latch and then decrements the next, forming a sequential wake-up cascade.
 *
 * <p>Uses the Cassandra {@link CassandraCountDownLatch} factory registered via
 * {@link Simulator#intercept(Class, Class)}.
 */
public class LatchChainSimTest
{
    private static final int CHAIN_LENGTH = 10;

    @Test
    void latchChainPropagates()
    {
        try (Simulator sim = new Simulator(41L, "org/apache/cassandra/simulator/test/"))
        {
            sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);

            sim.simulate((SerializableRunnable) () -> {
                CassandraCountDownLatch[] latches = new CassandraCountDownLatch[CHAIN_LENGTH + 1];
                for (int i = 0; i <= CHAIN_LENGTH; i++)
                    latches[i] = CassandraCountDownLatch.newCountDownLatch(1);

                CassandraCountDownLatch allDone = CassandraCountDownLatch.newCountDownLatch(CHAIN_LENGTH);

                for (int i = 0; i < CHAIN_LENGTH; i++)
                {
                    final int idx = i;
                    new Thread(() -> {
                        try { latches[idx].await(); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        latches[idx + 1].decrement();
                        allDone.decrement();
                    }, "chain-" + i).start();
                }

                new Thread(() -> latches[0].decrement(), "kicker").start();

                try { allDone.await(); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertEquals(0, latches[CHAIN_LENGTH].count(),
                             "terminal latch should have been decremented by the last chain thread");
            });
        }
    }
}
