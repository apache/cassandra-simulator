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

package org.apache.cassandra.simulator.test.step;

import java.util.concurrent.CountDownLatch;
import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor;
import org.apache.cassandra.simulator.testutils.SharedTestState;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.junit.jupiter.api.Test;


import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that instrumented MONITORENTER operations create scheduler actions.
 */
public class MonitorEnterTest extends StepApiTestSupport
{
    @Test
    void synchronizedBlock_monitorContentionIsObservable()
    {
        try (Simulator sim = new Simulator(42L, 0.0f, "org/apache/cassandra/simulator/test/");
             Session session = sim.byStep((IIsolatedExecutor.UncheckedSerializableRunnable) () -> {
                 Object lock = new Object();
                 CountDownLatch aEntered = new CountDownLatch(1);
                 CountDownLatch releaseA = new CountDownLatch(1);

                 Thread a = new Thread((IIsolatedExecutor.UncheckedRunnable) () -> {
                     synchronized (lock)
                     {
                         SharedTestState.eventCount.incrementAndGet();
                         aEntered.countDown();
                         releaseA.await();
                     }
                 }, "A");

                 Thread b = new Thread((IIsolatedExecutor.UncheckedRunnable) () -> {
                     aEntered.await();
                     releaseA.countDown();
                     synchronized (lock)
                     {
                         SharedTestState.eventCount.incrementAndGet();
                     }
                 }, "B");

                 a.start();
                 b.start();

                 a.join();
                 b.join();
             }).enableDebug())
        {
            ObservableAction blocked = session.stepUntil(ObservableAction.Kind.MONITOR_CONTENTION).orElseThrow();

            assertTrue(blocked.threadName().contains("B"));
            assertEquals(1, SharedTestState.eventCount.get(), "only A ran while it held the monitor");

            session.runToEnd();

            assertEquals(2, SharedTestState.eventCount.get(), "both threads entered the synchronized block");
        }
    }

}
