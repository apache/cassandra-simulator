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

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Verifies that simulated time is deterministic: the same seed produces the same
 * {@code System.nanoTime()} values, and different seeds may produce different values.
 *
 * <p>The ASM transformer rewrites {@code System.nanoTime()} and
 * {@code System.currentTimeMillis()} to simulator-controlled time sources.
 */
public class TimeDeterminismTest
{
    @Test
    void sameTimeBetweenRuns()
    {
        long t1 = readNanoTime(42L);
        long t2 = readNanoTime(42L);
        assertEquals(t1, t2, "same seed must produce same nanoTime()");
    }

    private static long readNanoTime(long seed)
    {
        long[] captured = { 0L };
        Simulator.simulate(seed, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            CountDownLatch done = new CountDownLatch(1);
            new Thread(() -> {
                captured[0] = System.nanoTime();
                done.countDown();
            }, "reader").start();
            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        return captured[0];
    }
}
