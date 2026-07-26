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

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.LockSupport;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.context.Shared;

import static org.apache.cassandra.simulator.step.ObservableAction.Kind.PARK_CAPTURED;
import static org.apache.cassandra.simulator.step.ObservableAction.Kind.UNPARK_CAPTURED;
import static org.apache.cassandra.simulator.step.ObservableAction.Kind.WAKEUP_FIRED;
import static org.apache.cassandra.simulator.step.ObservableAction.matcher;
import static org.apache.cassandra.simulator.step.ObservableAction.targetMatcher;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that LockSupport.park() and LockSupport.unpark(Thread) are intercepted and work
 * correctly under simulation.
 *
 * Important: after ASM rewrites new Thread(...).start(), the original Thread object is not the
 * running thread. The simulator creates an InterceptibleThread to run the body instead.
 *
 * LockSupport.unpark() must therefore receive the running thread reference captured from inside
 * the parker body via Thread.currentThread().
 */
public class ParkUnparkTest
{
    @Shared
    public static class SharedState
    {
        public static final Set<String> events = Collections.synchronizedSet(new LinkedHashSet<>());

        public static void reset()
        {
            events.clear();
        }
    }

    @BeforeEach
    void reset()
    {
        SharedState.reset();
    }

    @Test
    void unparkWakesParkedThread()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            int[] result = { 0 };
            CountDownLatch parkerReady = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(1);
            Thread[] parkerThread = { null };

            new Thread(() -> {
                parkerThread[0] = Thread.currentThread();
                parkerReady.countDown();
                LockSupport.park();
                result[0] = 1;
                done.countDown();
            }, "parker").start();

            new Thread(() -> {
                try { parkerReady.await(); }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    return;
                }
                LockSupport.unpark(parkerThread[0]);
            }, "unparker").start();

            try { done.await(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            assertEquals(1, result[0], "parked thread should have been woken by unpark");
        });
    }

    @Test
    void unparkWakesParkedThread_byStep()
    {
        try (Simulator sim = new Simulator(42L, "org/apache/cassandra/simulator/test/");
             Session session = sim.byStep((SerializableRunnable) () -> {
                 CountDownLatch parkerReady = new CountDownLatch(1);
                 CountDownLatch done = new CountDownLatch(2);
                 Thread[] parkedThread = { null };

                 new Thread(() -> {
                     parkedThread[0] = Thread.currentThread();
                     parkerReady.countDown();
                     SharedState.events.add("parking");
                     LockSupport.park();
                     SharedState.events.add("unparked");
                     done.countDown();
                 }, "parker").start();

                 new Thread(() -> {
                     try { parkerReady.await(); }
                     catch (InterruptedException e)
                     {
                         Thread.currentThread().interrupt();
                         return;
                     }
                     LockSupport.unpark(parkedThread[0]);
                     done.countDown();
                 }, "unparker").start();

                 try { done.await(); }
                 catch (InterruptedException e) { Thread.currentThread().interrupt(); }
             }))
        {
            session.enableDebug();
            assertEquals(Set.of(), SharedState.events);

            ObservableAction park = session.stepUntil(matcher("parker", PARK_CAPTURED)).orElseThrow();
            assertEquals(Set.of("parking"), SharedState.events, "park() was captured and the parker is suspended");

            session.stepUntil(matcher("unparker", UNPARK_CAPTURED).and(targetMatcher(park))).orElseThrow();
            assertEquals(Set.of("parking"), SharedState.events, "unpark() was captured but its wakeup has not fired");

            session.stepUntil(targetMatcher(park, WAKEUP_FIRED)).orElseThrow();
            assertEquals(Set.of("parking", "unparked"), SharedState.events, "the scheduled wakeup resumed the parker");

            session.runToEnd();
            assertFalse(session.hasNext());
        }
    }

    @Test
    void unparkWakesParkedThread_observableActions()
    {
        try (Simulator sim = new Simulator(42L, "org/apache/cassandra/simulator/test/");
             Session session = sim.byStep((SerializableRunnable) () -> {
                 CountDownLatch parkerReady = new CountDownLatch(1);
                 CountDownLatch done = new CountDownLatch(2);
                 Thread[] parkedThread = { null };

                 new Thread(() -> {
                     parkedThread[0] = Thread.currentThread();
                     parkerReady.countDown();
                     LockSupport.park();
                     done.countDown();
                 }, "parker").start();

                 new Thread(() -> {
                     try { parkerReady.await(); }
                     catch (InterruptedException e)
                     {
                         Thread.currentThread().interrupt();
                         return;
                     }
                     LockSupport.unpark(parkedThread[0]);
                     done.countDown();
                 }, "unparker").start();

                 try { done.await(); }
                 catch (InterruptedException e) { Thread.currentThread().interrupt(); }
             }))
        {
            session.enableDebug();

            ObservableAction park = session.stepUntil(matcher("parker", PARK_CAPTURED)).orElseThrow();
            assertEquals(PARK_CAPTURED, park.kind());

            ObservableAction unpark = session.stepUntil(matcher("unparker", UNPARK_CAPTURED).and(targetMatcher(park))).orElseThrow();
            assertNotEquals(WAKEUP_FIRED, unpark.kind(),
                            "capturing unpark should not collapse with wakeup delivery");

            session.stepUntil(targetMatcher(park, WAKEUP_FIRED)).orElseThrow();
            session.runToEnd();
        }
    }

}
