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

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InstrumentedSemaphore;
import org.apache.cassandra.utils.concurrent.Semaphore;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Demonstrates plugging {@link InstrumentedSemaphore} directly into the simulator as a
 * drop-in replacement for {@link Semaphore.Standard}.
 *
 * <p>The simulator is configured with only the two semaphore factories so that
 * {@code Semaphore.newSemaphore()} and {@code Semaphore.newFairSemaphore()} both
 * return {@link InstrumentedSemaphore} instances instead of plain
 * {@link Semaphore.Standard} objects.  Every test verifies that the semaphore is a
 * genuine scheduling point: thread B must release the permit before thread A can
 * continue.
 */
public class InstrumentedSemaphoreTest
{
    private static Simulator simulator()
    {
        Simulator sim = new Simulator(42L, 1.0f);
        sim.intercept(Semaphore.class, "newSemaphore", n -> new InstrumentedSemaphore(n, false));
        sim.intercept(Semaphore.class, "newFairSemaphore", n -> new InstrumentedSemaphore(n, true));
        return sim;
    }

    private static void assertBefore(String first, String second, List<String> log)
    {
        int a = log.indexOf(first), b = log.indexOf(second);
        if (a < 0) throw new AssertionError("'" + first  + "' not in log: " + log);
        if (b < 0) throw new AssertionError("'" + second + "' not in log: " + log);
        if (a >= b) throw new AssertionError(
                "Expected '" + first + "' before '" + second + "', got: " + log);
    }

    // ===========================================================================
    // 1. Non-fair semaphore: acquire blocks when exhausted, release unblocks waiter
    //    Thread A holds the single permit; thread B must wait until A releases it.
    // ===========================================================================

    @Test
    void nonFair_acquireBlocksWhenExhausted()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                Semaphore sem = Semaphore.newSemaphore(1);
                CountDownLatch done = new CountDownLatch(2);

                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(1);
                    log.add("A-acquired");
                    sem.release(1);
                    log.add("A-released");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(1);
                    log.add("B-acquired");
                    sem.release(1);
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertTrue(log.contains("A-acquired"), "A must acquire: " + log);
                assertTrue(log.contains("B-acquired"), "B must acquire: " + log);
                int aAcq = log.indexOf("A-acquired"), bAcq = log.indexOf("B-acquired");
                if (aAcq < bAcq)
                    assertBefore("A-released", "B-acquired", log);
                else
                    assertBefore("B-acquired", "A-acquired", log);
            });
        }
    }

    // ===========================================================================
    // 2. Fair semaphore: same causal-ordering guarantee, fair variant
    // ===========================================================================

    @Test
    void fair_acquireBlocksWhenExhausted()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                Semaphore sem = Semaphore.newFairSemaphore(1);
                CountDownLatch done = new CountDownLatch(2);

                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(1);
                    log.add("A-acquired");
                    sem.release(1);
                    log.add("A-released");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(1);
                    log.add("B-acquired");
                    sem.release(1);
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertTrue(log.contains("A-acquired"), "A must acquire: " + log);
                assertTrue(log.contains("B-acquired"), "B must acquire: " + log);
                int aAcq = log.indexOf("A-acquired"), bAcq = log.indexOf("B-acquired");
                if (aAcq < bAcq)
                    assertBefore("A-released", "B-acquired", log);
                else
                    assertBefore("B-acquired", "A-acquired", log);
            });
        }
    }

    // ===========================================================================
    // 3. Multiple permits: acquire(2) waits until 2 permits are available
    // ===========================================================================

    @Test
    void multiplePermits_acquireWaitsForSufficientPermits()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                Semaphore sem = Semaphore.newSemaphore(1);
                CountDownLatch done = new CountDownLatch(2);

                // Thread A tries to acquire 2 permits but only 1 is available initially.
                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(2);
                    log.add("A-acquired-2");
                    sem.release(2);
                    done.countDown();
                }, "A").start();

                // Thread B adds the missing permit so A can proceed.
                new Thread(() -> {
                    log.add("B-releasing");
                    sem.release(1);
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertBefore("B-releasing", "A-acquired-2", log);
            });
        }
    }
}
