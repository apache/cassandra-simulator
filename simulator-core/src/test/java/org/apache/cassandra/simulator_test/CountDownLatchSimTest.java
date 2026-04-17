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

import java.util.concurrent.CountDownLatch;

import org.apache.cassandra.simulator.Simulator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that JDK {@link CountDownLatch} is instrumented.
 */
public class CountDownLatchSimTest
{
    @Test
    void countDownLatchWakesWaiter()
    {
        int steps = Simulator.simulate(42L, (SerializableRunnable) () -> {
            CountDownLatch latch = new CountDownLatch(1);
            CountDownLatch done  = new CountDownLatch(1);
            boolean[] waiterRan  = { false };

            new Thread(() -> {
                try { latch.await(); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                waiterRan[0] = true;
                done.countDown();
            }, "waiter").start();

            new Thread(latch::countDown, "decrementer").start();

            try { done.await(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertTrue(waiterRan[0], "waiter should have been woken by countDown() and completed");
        });
        // The step count is deterministic because buildSchedule() uses RunnableActionScheduler.Sequential,
        // so actions are dequeued FIFO: waiter.start() is called before decrementer.start(), so the
        // waiter always parks on the latch before the decrementer runs. With a random scheduler the
        // decrementer could run first, the latch would already be 0 when the waiter called await(),
        // and the whole thing would complete in 4 steps instead of 5.
        Assertions.assertEquals(5, steps);
        // Execution contains exactly 5 steps:
        // * main thread starts and parks on done.await()
        //    - [t]Thread[thread-0]
        //    (its consequences: invoke waiter thread, invoke decrementer thread;
        //     the thread itself suspends on done.await() — UNBOUNDED_WAIT adds no scheduled action,
        //     so main will be woken later by a direct interceptWakeup from done.countDown())
        // * waiter thread starts and parks on latch.await()
        //    - [t]Invoke Thread[waiter,5,sim-896126964341291] with Thread[sim-896126964341291_waiter:1,5,sim-896126964341291]
        // * decrementer thread starts, calls latch.countDown() (signals waiter), and exits
        //    - [t]Invoke Thread[decrementer,5,sim-896126964341291] with Thread[sim-896126964341291_decrementer:1,5,sim-896126964341291]
        // * waiter resumes, sets waiterRan, calls done.countDown() (signals main), and exits
        //    - [tw]Wakeup Thread[sim-896126964341291_waiter:1,5,sim-896126964341291] parkedAt[org.apache.cassandra.simulator_test.CountDownLatchSimTest.lambda$countDownLatchWakesWaiter$0(CountDownLatchSimTest.java:45)]
        // * main thread resumes and asserts
        //    - [tw]Wakeup Thread[sim-896126964341291_thread-0:1,5,sim-896126964341291] parkedAt[org.apache.cassandra.simulator_test.CountDownLatchSimTest.lambda$countDownLatchWakesWaiter$1f753cc0$1(CountDownLatchSimTest.java:53)]
    }
}
