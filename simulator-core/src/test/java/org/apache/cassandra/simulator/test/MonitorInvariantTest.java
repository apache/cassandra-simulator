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
 * Verifies that {@code synchronized}, {@code wait()}, and {@code notify()/notifyAll()}
 * are intercepted and behave correctly under the simulator.
 *
 * <p>All tests run through the ASM-transformed classloader.  The ASM transformer rewrites
 * monitor operations so the simulator controls thread scheduling at every lock boundary.
 */
public class MonitorInvariantTest
{
    /**
     * Re-entrant locking: a thread can enter the same synchronized block multiple times.
     * After matched enter/exit, another thread can acquire the lock.
     */
    @Test
    void reentrantDepthReturnsToZero()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            Object lock = new Object();
            int[] counter = { 0 };
            CountDownLatch done = new CountDownLatch(2);

            // Thread 1: nested synchronized, then release
            new Thread(() -> {
                synchronized (lock)
                {
                    synchronized (lock)
                    {
                        // re-entrant: depth 2
                    }
                    // depth 1
                }
                // depth 0 -> fully released
                done.countDown();
            }, "t1").start();

            // Thread 2: acquire after t1 releases
            new Thread(() -> {
                synchronized (lock)
                {
                    counter[0]++;
                }
                done.countDown();
            }, "t2").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            assertEquals(1, counter[0], "t2 should have acquired the lock once");
        });
    }

    /**
     * wait/notify: two threads wait on an object; notify wakes exactly one.
     */
    @Test
    void notifyWakesExactlyOne()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            Object lock = new Object();
            int[] woken = { 0 };
            CountDownLatch allStarted = new CountDownLatch(2);
            CountDownLatch wokenLatch = new CountDownLatch(1);

            // Two waiters
            for (int i = 0; i < 2; i++)
            {
                new Thread(() -> {
                    synchronized (lock)
                    {
                        allStarted.countDown();
                        try { lock.wait(); } catch (InterruptedException e) { return; }
                        woken[0]++;
                        wokenLatch.countDown();
                    }
                }, "waiter-" + i).start();
            }

            // Notifier: waits until both waiters are parked, then notifies one
            new Thread(() -> {
                try { allStarted.await(); } catch (InterruptedException e) { return; }
                synchronized (lock)
                {
                    lock.notify();
                }
            }, "notifier").start();

            try { wokenLatch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            assertEquals(1, woken[0], "notify() should wake exactly one waiter");
        });
    }

    /**
     * notifyAll wakes all waiting threads.
     */
    @Test
    void notifyAllWakesAll()
    {
        int waiters = 4;
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            Object lock = new Object();
            int[] woken = { 0 };
            CountDownLatch allStarted = new CountDownLatch(waiters);
            CountDownLatch allWoken = new CountDownLatch(waiters);

            for (int i = 0; i < waiters; i++)
            {
                new Thread(() -> {
                    synchronized (lock)
                    {
                        allStarted.countDown();
                        try { lock.wait(); } catch (InterruptedException e) { return; }
                        woken[0]++;
                        allWoken.countDown();
                    }
                }, "waiter-" + i).start();
            }

            new Thread(() -> {
                try { allStarted.await(); } catch (InterruptedException e) { return; }
                synchronized (lock)
                {
                    lock.notifyAll();
                }
            }, "notifier").start();

            try { allWoken.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            assertEquals(waiters, woken[0], "notifyAll() should wake all waiters");
        });
    }
}
