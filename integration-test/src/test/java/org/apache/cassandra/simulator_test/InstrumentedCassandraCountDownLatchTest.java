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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;

import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Verifies {@link InstrumentedCassandraCountDownLatch} as a pluggable Cassandra
 * {@link CassandraCountDownLatch} inside the simulator.
 */
public class InstrumentedCassandraCountDownLatchTest
{
    private static Simulator simulator()
    {
        Simulator sim = new Simulator(42L, 1.0f);
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    /** JDK CDL for test coordination - intercepted by the default simulator constructor rule. */
    private static CountDownLatch cdl(int n) { return new CountDownLatch(n); }

    private static void assertBefore(String first, String second, List<String> log)
    {
        int a = log.indexOf(first), b = log.indexOf(second);
        if (a < 0) throw new AssertionError("'" + first  + "' not in log: " + log);
        if (b < 0) throw new AssertionError("'" + second + "' not in log: " + log);
        if (a >= b) throw new AssertionError(
                "Expected '" + first + "' before '" + second + "', got: " + log);
    }

    // ===========================================================================
    // 1. await() blocks until decrement() reaches zero.
    //    Thread A blocks; thread B decrements; A must see B's decrement first.
    // ===========================================================================

    @Test
    void await_blocksUntilDecrement()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                var latch = CassandraCountDownLatch.newCountDownLatch(1);
                var done  = cdl(2);

                new Thread(() -> {
                    log.add("A-before-await");
                    try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    log.add("A-after-await");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    log.add("B-before-decrement");
                    latch.decrement();
                    log.add("B-after-decrement");
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertBefore("B-before-decrement", "A-after-await", log);
            });
        }
    }

    // ===========================================================================
    // 2. count > 1: all decrements are required before any awaiter unblocks.
    // ===========================================================================

    @Test
    void await_requiresAllDecrements()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                int N = 3;
                var latch   = CassandraCountDownLatch.newCountDownLatch(N);
                var allDone = cdl(N + 1);
                ArrayList<String> log = new ArrayList<>();

                new Thread(() -> {
                    try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    log.add("waiter-unblocked");
                    allDone.countDown();
                }, "waiter").start();

                for (int i = 0; i < N; i++)
                {
                    final int idx = i;
                    new Thread(() -> {
                        log.add("dec-" + idx);
                        latch.decrement();
                        allDone.countDown();
                    }, "dec-" + i).start();
                }

                try { allDone.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                for (int i = 0; i < N; i++)
                    assertBefore("dec-" + i, "waiter-unblocked", log);
                assertEquals(0, latch.count());
            });
        }
    }

    // ===========================================================================
    // 3. count == 0 at construction: await() returns immediately without blocking.
    // ===========================================================================

    @Test
    void await_doesNotBlockWhenCountIsZero()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                var latch = CassandraCountDownLatch.newCountDownLatch(0);
                var done  = cdl(1);
                ArrayList<String> log = new ArrayList<>();

                new Thread(() -> {
                    log.add("before-await");
                    try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    log.add("after-await");
                    done.countDown();
                }, "A").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertBefore("before-await", "after-await", log);
                assertEquals(0, latch.count());
            });
        }
    }
}
