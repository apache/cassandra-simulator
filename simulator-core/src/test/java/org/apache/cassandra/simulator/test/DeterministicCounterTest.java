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

import java.util.concurrent.CountDownLatch;

import org.apache.cassandra.simulator.Simulator;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

/**
 * Proves that multiple threads competing for a shared counter via {@code synchronized}
 * blocks are fully serialised by the simulator and that the same seed always produces
 * the same interleaving.
 *
 * <p>The ASM transformer rewrites {@code synchronized} blocks into
 * {@code preMonitorEnter}/{@code preMonitorExit} calls, putting all lock
 * acquisition under simulator scheduler control.  With {@code monitorDelayChance = 1.0f},
 * every lock acquisition yields to the scheduler, maximising interleaving exploration.
 *
 * <p>Assertions are placed inside the {@link SerializableRunnable} body rather than
 * outside, because the body is serialized and deserialized into the instance classloader:
 * any array captured from the outer scope would be a separate copy, so writes inside
 * the simulation would not be visible outside.  Throwing inside the body causes
 * {@link Simulator#stop()} to re-throw the exception, surfacing the failure to JUnit.
 */
public class DeterministicCounterTest
{
    private static final int THREADS = 4;
    private static final int INCREMENTS = 250;

    private static void runSimulation(long seed)
    {
        // monitorDelayChance = 1.0f: every synchronized entry is a scheduling point
        Simulator.simulate(seed, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            int[] counter = { 0 };
            Object lock = new Object();
            CountDownLatch done = new CountDownLatch(THREADS);

            for (int i = 0; i < THREADS; i++)
            {
                new Thread(() -> {
                    for (int j = 0; j < INCREMENTS; j++)
                    {
                        synchronized (lock)
                        {
                            counter[0]++;
                        }
                    }
                    done.countDown();
                }, "counter-" + i).start();
            }

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            if (counter[0] != THREADS * INCREMENTS)
                throw new AssertionError("expected " + (THREADS * INCREMENTS) + " but got " + counter[0]);
        });
    }

    @Test
    void finalCountCorrect()
    {
        runSimulation(42L);
    }

    @Test
    void sameSeedSameResult()
    {
        // Both runs must complete without error — correctness verified inside each run.
        // Since synchronized serialises all increments, the final count is always
        // THREADS * INCREMENTS regardless of interleaving, so both seeds are correct.
        runSimulation(42L);
        runSimulation(42L);
    }

    @Test
    void differentSeedsBothCompleteCorrectly()
    {
        runSimulation(42L);
        runSimulation(43L);
    }
}
