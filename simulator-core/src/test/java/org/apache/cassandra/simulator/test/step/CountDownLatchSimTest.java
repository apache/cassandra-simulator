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

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.testutils.SharedTestState;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InterceptingCountDownLatch;

import static org.apache.cassandra.simulator.step.ObservableAction.Kind.LATCH_AWAIT_CAPTURED;
import static org.apache.cassandra.simulator.step.ObservableAction.Kind.LATCH_COUNTDOWN_CAPTURED;
import static org.apache.cassandra.simulator.step.ObservableAction.Kind.PARK_CAPTURED;
import static org.apache.cassandra.simulator.step.ObservableAction.Kind.UNPARK_CAPTURED;
import static org.apache.cassandra.simulator.step.ObservableAction.Kind.WAKEUP_FIRED;
import static org.apache.cassandra.simulator.step.ObservableAction.matcher;
import static org.apache.cassandra.simulator.step.ObservableAction.targetMatcher;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies both supported JDK {@link CountDownLatch} paths: explicit constructor
 * replacement and the unmodified JDK implementation running through instrumented AQS.
 */
public class CountDownLatchSimTest
{
    @Test
    void countDownLatchCanBeExplicitlyReplaced()
    {
        try (Simulator sim = new Simulator(42L, "org/apache/cassandra/simulator/test/"))
        {
            sim.intercept(CountDownLatch.class, InterceptingCountDownLatch.class);
            try (Session session = sim.byStep((SerializableRunnable) () -> {
                CountDownLatch latch = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(1);
                boolean[] waiterRan = { false };

                assertTrue(latch instanceof InterceptingCountDownLatch,
                           "the explicit constructor rule should install the requested replacement");

                new Thread(() -> {
                    try
                    {
                        latch.await();
                    }
                    catch (InterruptedException e)
                    {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    waiterRan[0] = true;
                    done.countDown();
                }, "waiter").start();

                new Thread(latch::countDown, "decrementer").start();

                try
                {
                    done.await();
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }

                assertTrue(waiterRan[0], "the replacement should wake the waiter");
            }).enableDebug())
            {
                ObservableAction await = session.stepUntil(matcher("waiter", LATCH_AWAIT_CAPTURED))
                                                .orElseThrow(() -> new AssertionError("the replacement should expose its await operation"));
                assertEquals("1", await.detail());

                ObservableAction countDown = session.stepUntil(matcher("decrementer", LATCH_COUNTDOWN_CAPTURED))
                                                    .orElseThrow(() -> new AssertionError("the replacement should expose its countDown operation"));
                assertEquals("1", countDown.detail());
                assertTrue(await.sequence() < countDown.sequence());

                session.runToEnd();
            }
        }
    }

    @Test
    void jdkCountDownLatchBlocksThroughInstrumentedAqs()
    {
        SharedTestState.reset();
        try (Simulator sim = new Simulator(42L, "org/apache/cassandra/simulator/test/");
             Session session = sim.byStep((SerializableRunnable) () -> {
                 CountDownLatch latch = new CountDownLatch(1);
                 if (latch.getClass() != CountDownLatch.class)
                     throw new AssertionError("JDK CountDownLatch was unexpectedly replaced by " + latch.getClass());

                 new Thread(() -> {
                     try
                     {
                         latch.await();
                     }
                     catch (InterruptedException e)
                     {
                         Thread.currentThread().interrupt();
                         return;
                     }
                     SharedTestState.threadRan.incrementAndGet();
                 }, "jdk-cdl-waiter").start();

                 new Thread(latch::countDown, "jdk-cdl-decrementer").start();
             }).enableDebug())
        {
            ObservableAction park = session.stepUntil(matcher("jdk-cdl-waiter", PARK_CAPTURED))
                                           .orElseThrow(() -> new AssertionError("CountDownLatch.await() should park in AQS"));
            assertTrue(park.stackTrace().stream()
                           .anyMatch(frame -> frame.getClassName().equals("java.util.concurrent.locks.AbstractQueuedSynchronizer")),
                       "the intercepted park should originate in AQS");
            assertEquals(0, SharedTestState.threadRan.get(), "the waiter must remain suspended");

            ObservableAction unpark = session.stepUntil(matcher("jdk-cdl-decrementer", UNPARK_CAPTURED))
                                             .orElseThrow(() -> new AssertionError("CountDownLatch.countDown() should unpark through AQS"));
            assertTrue(unpark.stackTrace().stream()
                               .anyMatch(frame -> frame.getClassName().equals("java.util.concurrent.locks.AbstractQueuedSynchronizer")),
                       "the intercepted unpark should originate in AQS");
            assertTrue(park.sequence() < unpark.sequence());
            assertEquals(0, SharedTestState.threadRan.get(), "the wakeup has not run yet");

            ObservableAction wakeup = session.stepUntil(targetMatcher(park, WAKEUP_FIRED)).orElseThrow();
            assertEquals(Long.valueOf(park.threadId()), wakeup.targetThreadId());
            assertTrue(unpark.sequence() < wakeup.sequence());

            session.runToEnd();
            assertEquals(1, SharedTestState.threadRan.get(), "the waiter should resume after countDown()");
        }
    }
}
