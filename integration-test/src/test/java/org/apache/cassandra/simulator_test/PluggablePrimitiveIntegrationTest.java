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
import org.apache.cassandra.simulator.systems.InterceptingAwaitable;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.simulator.systems.InstrumentedSemaphore;
import org.apache.cassandra.simulator.systems.InstrumentedWaitQueue;
import org.apache.cassandra.simulator.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.apache.cassandra.utils.concurrent.Semaphore;
import org.apache.cassandra.utils.concurrent.WaitQueue;
import org.junit.jupiter.api.Test;

/**
 * Verifies that all five Cassandra concurrency primitives (WaitQueue, CDL, Condition, Semaphore,
 * fair Semaphore) work correctly when registered via {@link Simulator#intercept} /
 * {@link Simulator#intercept}, and that each primitive creates a genuine scheduling
 * point inside the simulator.
 *
 * <p>Each test uses the same causal-ordering pattern: thread A blocks on a primitive, thread B
 * performs the release, and we assert that B's release happens before A's continuation.
 */
public class PluggablePrimitiveIntegrationTest
{
    // ---- Helpers ---------------------------------------------------------------

    /** JDK CDL for test coordination (always intercepted by the default constructor rule). */
    private static CountDownLatch cdl(int n) { return new CountDownLatch(n); }

    private static Simulator newSim()
    {
        Simulator sim = new Simulator(42L, 1.0f);
        sim.intercept(WaitQueue.class,    InstrumentedWaitQueue.class);
        sim.intercept(CassandraCountDownLatch.class,
                      InstrumentedCassandraCountDownLatch.class);
        sim.intercept(Condition.class,    InterceptingAwaitable.InterceptingCondition.class);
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

    private static void assertPresent(String event, List<String> log)
    {
        if (!log.contains(event))
            throw new AssertionError("'" + event + "' not in log: " + log);
    }

    // ===========================================================================
    // 1. Cassandra WaitQueue
    //    register() produces a Signal; signal() on the queue wakes one registered
    //    waiter.  Demonstrates the standard wait-queue pattern.
    // ===========================================================================

    @Test
    void cassandraWaitQueue_signalWakesRegisteredWaiter()
    {
        try (Simulator sim = newSim())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                WaitQueue queue = WaitQueue.newWaitQueue();
                var done        = cdl(2);

                new Thread(() -> {
                    WaitQueue.Signal signal = queue.register();
                    log.add("A-before-await");
                    try { signal.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    log.add("A-after-await");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    log.add("B-before-signal");
                    queue.signal();
                    log.add("B-after-signal");
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertBefore("B-before-signal", "A-after-await", log);
            });
        }
    }

    // ===========================================================================
    // 2. Cassandra CountDownLatch
    //    await() suspends until the count reaches zero; decrement() is the release.
    // ===========================================================================

    @Test
    void cassandraCountDownLatch_awaitBlocksUntilDecrement()
    {
        try (Simulator sim = newSim())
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
    // 3. Cassandra Condition (one-shot)
    //    newOneTimeCondition() returns a one-shot Condition; signal() wakes the
    //    single thread awaiting it.
    // ===========================================================================

    @Test
    void cassandraCondition_signalWakesAwaiter()
    {
        try (Simulator sim = newSim())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                Condition cond = Condition.newOneTimeCondition();
                var done       = cdl(2);

                new Thread(() -> {
                    log.add("A-before-await");
                    try { cond.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    log.add("A-after-await");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    log.add("B-before-signal");
                    cond.signal();
                    log.add("B-after-signal");
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertBefore("B-before-signal", "A-after-await", log);
            });
        }
    }

    // ===========================================================================
    // 4. Cassandra Semaphore (non-fair)
    //    acquire() blocks when there are no permits; release() unblocks one waiter.
    //    We start with 1 permit so thread A grabs it and thread B waits until A
    //    releases -- proving the semaphore is a genuine scheduling gate.
    // ===========================================================================

    @Test
    void cassandraSemaphore_acquireBlocksWhenExhausted()
    {
        try (Simulator sim = newSim())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                Semaphore sem = Semaphore.newSemaphore(1);
                var done      = cdl(2);

                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(1);
                    log.add("A-in-critical");
                    sem.release(1);
                    log.add("A-released");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(1);
                    log.add("B-in-critical");
                    sem.release(1);
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertPresent("A-in-critical", log);
                assertPresent("B-in-critical", log);

                int aIn = log.indexOf("A-in-critical"), bIn = log.indexOf("B-in-critical");
                if (aIn < bIn)
                    assertBefore("A-released", "B-in-critical", log);
            });
        }
    }

    // ===========================================================================
    // 5. Cassandra fair Semaphore
    //    Same as above, but created with newFairSemaphore() to exercise the fair
    //    variant's factory method interception.
    // ===========================================================================

    @Test
    void cassandraFairSemaphore_acquireBlocksWhenExhausted()
    {
        try (Simulator sim = newSim())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                Semaphore sem = Semaphore.newFairSemaphore(1);
                var done      = cdl(2);

                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(1);
                    log.add("A-in-critical");
                    sem.release(1);
                    log.add("A-released");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    sem.acquireThrowUncheckedOnInterrupt(1);
                    log.add("B-in-critical");
                    sem.release(1);
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertPresent("A-in-critical", log);
                assertPresent("B-in-critical", log);

                int aIn = log.indexOf("A-in-critical"), bIn = log.indexOf("B-in-critical");
                if (aIn < bIn)
                    assertBefore("A-released", "B-in-critical", log);
            });
        }
    }

    // ===========================================================================
    // 6. Multi-decrement Cassandra CDL (count > 1)
    //    A latch of N requires N decrements before any awaiter unblocks.
    // ===========================================================================

    @Test
    void cassandraCountDownLatch_multipleDecrementsAllRequired()
    {
        try (Simulator sim = newSim())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                int N = 3;
                var latch   = CassandraCountDownLatch.newCountDownLatch(N);
                var allDone = cdl(N + 1);

                new Thread(() -> {
                    log.add("waiter-before-await");
                    try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    log.add("waiter-after-await");
                    allDone.countDown();
                }, "waiter").start();

                for (int i = 0; i < N; i++)
                {
                    final int idx = i;
                    new Thread(() -> {
                        log.add("dec-" + idx + "-before");
                        latch.decrement();
                        log.add("dec-" + idx + "-after");
                        allDone.countDown();
                    }, "dec-" + i).start();
                }

                try { allDone.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                for (int i = 0; i < N; i++)
                    assertBefore("dec-" + i + "-before", "waiter-after-await", log);
            });
        }
    }
}
