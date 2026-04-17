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
import java.util.concurrent.locks.LockSupport;

import org.apache.cassandra.simulator.Simulator;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Verifies that {@link LockSupport#park()} and {@link LockSupport#unpark(Thread)} are
 * intercepted by the ASM transformer and work correctly under simulation.
 *
 * <p>Important: when {@code new Thread(...).start()} is ASM-rewritten to
 * {@link org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods.Global#startThread},
 * the original {@code Thread} object is <em>not</em> the running thread — the simulator
 * creates a new {@code InterceptibleThread} to run the body.  {@code LockSupport.unpark}
 * must be called with the <em>running</em> thread reference, so we capture
 * {@code Thread.currentThread()} from inside the parker body and share it with the
 * unparker via a {@code CountDownLatch}-guarded reference slot.
 */
public class ParkUnparkTest
{
    @Test
    void unparkWakesParkedThread()
    {
        Simulator.simulate(42L, (SerializableRunnable) () -> {
            int[] result = { 0 };
            CountDownLatch parkerReady = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(1);
            // Slot for the *running* InterceptibleThread — set from inside the parker body.
            Thread[] parkerThread = { null };

            new Thread(() -> {
                parkerThread[0] = Thread.currentThread(); // the InterceptibleThread
                parkerReady.countDown();                   // signal: ref is ready
                LockSupport.park();
                result[0] = 1;
                done.countDown();
            }, "parker").start();

            new Thread(() -> {
                try { parkerReady.await(); } catch (InterruptedException e) { return; }
                LockSupport.unpark(parkerThread[0]);       // wake the InterceptibleThread
            }, "unparker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            assertEquals(1, result[0], "parked thread should have been woken by unpark");
        });
    }
}
