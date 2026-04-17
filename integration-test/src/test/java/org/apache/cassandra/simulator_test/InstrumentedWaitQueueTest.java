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
import org.apache.cassandra.simulator.systems.InstrumentedWaitQueue;
import org.apache.cassandra.utils.concurrent.WaitQueue;
import org.junit.jupiter.api.Test;

/**
 * Verifies {@link InstrumentedWaitQueue} as a pluggable Cassandra
 * {@link WaitQueue} inside the simulator.
 */
public class InstrumentedWaitQueueTest
{
    private static Simulator simulator()
    {
        Simulator sim = new Simulator(42L, 1.0f);
        sim.intercept(WaitQueue.class, InstrumentedWaitQueue.class);
        return sim;
    }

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
    // 1. signal() wakes exactly one registered waiter.
    // ===========================================================================

    @Test
    void signal_wakesOneWaiter()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                WaitQueue queue = WaitQueue.newWaitQueue();
                var done = cdl(2);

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
    // 2. signalAll() wakes every registered waiter.
    // ===========================================================================

    @Test
    void signalAll_wakesAllWaiters()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                int N = 3;
                ArrayList<String> log = new ArrayList<>();
                WaitQueue queue = WaitQueue.newWaitQueue();
                var done = cdl(N + 1);

                for (int i = 0; i < N; i++)
                {
                    final int idx = i;
                    new Thread(() -> {
                        WaitQueue.Signal signal = queue.register();
                        try { signal.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        log.add("waiter-" + idx + "-unblocked");
                        done.countDown();
                    }, "waiter-" + i).start();
                }

                new Thread(() -> {
                    log.add("signaller-before");
                    queue.signalAll();
                    log.add("signaller-after");
                    done.countDown();
                }, "signaller").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                for (int i = 0; i < N; i++)
                    assertBefore("signaller-before", "waiter-" + i + "-unblocked", log);
            });
        }
    }

    // ===========================================================================
    // 3. cancel() prevents the signal from blocking the cancelling thread.
    // ===========================================================================

    @Test
    void cancel_removesWaiterWithoutBlocking()
    {
        try (Simulator sim = simulator())
        {
            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                WaitQueue queue = WaitQueue.newWaitQueue();
                var done = cdl(1);

                new Thread(() -> {
                    WaitQueue.Signal signal = queue.register();
                    log.add("before-cancel");
                    signal.cancel();
                    log.add("after-cancel");
                    done.countDown();
                }, "A").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertBefore("before-cancel", "after-cancel", log);
            });
        }
    }
}
