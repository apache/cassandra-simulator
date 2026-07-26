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
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedWaitQueue;
import org.apache.cassandra.simulator.test.step.StepApiTestSupport;
import org.apache.cassandra.utils.concurrent.WaitQueue;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies {@link InstrumentedWaitQueue} as a pluggable Cassandra
 * {@link WaitQueue} inside the simulator.
 */
public class InstrumentedWaitQueueTest extends StepApiTestSupport
{
    private static Simulator simulator()
    {
        Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/");
        sim.intercept(WaitQueue.class, InstrumentedWaitQueue.class);
        return sim;
    }

    @Test
    void signal_wakesOneWaiter()
    {
        try (Simulator sim = simulator();
             Session session = sim.byStep((SerializableRunnable) () -> {
                 WaitQueue queue = WaitQueue.newWaitQueue();

                 new Thread(() -> {
                     WaitQueue.Signal signal = queue.register();
                     SharedTestState.parkCount.incrementAndGet();
                     try { signal.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                     SharedTestState.eventCount.incrementAndGet();
                 }, "waiter").start();

                 new Thread(() -> {
                     SharedTestState.threadRan.incrementAndGet();
                     queue.signal();
                 }, "signaller").start();
             }).enableDebug())
        {
            assertEquals(0, SharedTestState.eventCount.get());

            ObservableAction registered = session.stepUntil(InstrumentedWaitQueue.REGISTER).orElseThrow();
            assertTrue(registered.threadName().contains("waiter"));
            assertEquals("1", registered.detail());
            assertEquals(1, SharedTestState.parkCount.get(), "waiter registered and suspended");
            assertEquals(0, SharedTestState.threadRan.get(), "signaller has not run");

            ObservableAction signalled = session.stepUntil(InstrumentedWaitQueue.SIGNAL).orElseThrow();
            assertTrue(signalled.threadName().contains("signaller"));
            assertEquals("1", signalled.detail());
            assertEquals(1, SharedTestState.threadRan.get(), "signaller ran");
            assertEquals(0, SharedTestState.eventCount.get(), "waiter has not resumed");

            ObservableAction fired = session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
            assertTrue(fired.targetThreadName().contains("waiter"));
            assertEquals(1, SharedTestState.eventCount.get(), "signal woke exactly one waiter");
            assertFalse(session.hasNext());
        }
    }

    @Test
    void signalAll_wakesAllWaiters()
    {
        try (Simulator sim = simulator();
             Session session = sim.byStep((SerializableRunnable) () -> {
                 int count = 3;
                 WaitQueue queue = WaitQueue.newWaitQueue();

                 for (int i = 0; i < count; i++)
                 {
                     new Thread(() -> {
                         WaitQueue.Signal signal = queue.register();
                         SharedTestState.parkCount.incrementAndGet();
                         try { signal.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                         SharedTestState.eventCount.incrementAndGet();
                     }, "waiter-" + i).start();
                 }

                 new Thread(() -> {
                     SharedTestState.threadRan.incrementAndGet();
                     queue.signalAll();
                 }, "signaller").start();
             }).enableDebug())
        {
            for (int waiting = 1; waiting <= 3; waiting++)
            {
                ObservableAction registered = session.stepUntil(InstrumentedWaitQueue.REGISTER).orElseThrow();
                assertTrue(registered.threadName().contains("waiter-"));
                assertEquals(Integer.toString(waiting), registered.detail());
                assertEquals(waiting, SharedTestState.parkCount.get());
                assertEquals(0, SharedTestState.eventCount.get());
            }

            ObservableAction signalAll = session.stepUntil(InstrumentedWaitQueue.SIGNAL_ALL).orElseThrow();
            assertTrue(signalAll.threadName().contains("signaller"));
            assertEquals("3", signalAll.detail());
            assertEquals(1, SharedTestState.threadRan.get(), "signaller ran once");
            assertEquals(0, SharedTestState.eventCount.get(), "signalAll only queued wakeups");

            for (int resumed = 1; resumed <= 3; resumed++)
            {
                ObservableAction fired = session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
                assertTrue(fired.targetThreadName().contains("waiter-"));
                assertEquals(resumed, SharedTestState.eventCount.get());
            }
            assertFalse(session.hasNext());
        }
    }

    @Test
    void cancel_removesWaiterWithoutBlocking()
    {
        try (Simulator sim = simulator();
             Session session = sim.byStep((SerializableRunnable) () -> {
                 WaitQueue queue = WaitQueue.newWaitQueue();

                 new Thread(() -> {
                     WaitQueue.Signal signal = queue.register();
                     SharedTestState.threadRan.incrementAndGet();
                     signal.cancel();
                     SharedTestState.eventCount.incrementAndGet();
                     SharedTestState.parkCount.set(queue.getWaiting());
                 }, "canceller").start();
             }).enableDebug())
        {
            assertEquals(0, SharedTestState.threadRan.get());

            ObservableAction cancelled = session.stepUntil(InstrumentedWaitQueue.CANCEL).orElseThrow();
            assertTrue(cancelled.threadName().contains("canceller"));
            assertEquals(1, SharedTestState.threadRan.get());
            assertEquals(1, SharedTestState.eventCount.get(), "cancel returned without blocking");
            assertEquals(0, SharedTestState.parkCount.get(), "cancelled signal is not waiting");
            assertFalse(session.hasNext());
        }
    }
}
