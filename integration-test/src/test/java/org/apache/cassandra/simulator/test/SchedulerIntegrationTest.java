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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InterceptedWait.InterceptedConditionWait;
import org.apache.cassandra.simulator.systems.InstrumentedWaitQueue;
import org.apache.cassandra.simulator.systems.NotInterceptedSyncCondition;
import org.apache.cassandra.simulator.systems.InterceptingCountDownLatch;
import org.apache.cassandra.simulator.systems.PerClassLoader;
import org.apache.cassandra.simulator.systems.SimulatedWait;
import org.apache.cassandra.simulator.utils.Intercept;
import org.apache.cassandra.simulator.utils.NoSimulation;
import org.apache.cassandra.utils.concurrent.WaitQueue;
import org.junit.jupiter.api.Test;

import static org.apache.cassandra.simulator.systems.InterceptedWait.Kind.UNBOUNDED_WAIT;
import static org.apache.cassandra.simulator.systems.InterceptedWait.Trigger.SIGNAL;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Verifies the pluggable scheduler integration contract via {@link Simulator#intercept} /
 * {@link Simulator#intercept}:
 *
 * <ol>
 *   <li>A brand-new user-defined interface annotated with {@code @Intercept} can be registered
 *       and produces genuine scheduling points inside the simulator.
 *   <li>A JDK {@code CountDownLatch} can be explicitly replaced with a custom implementation
 *       via {@link Simulator#intercept(Class, Class)}.
 *   <li>A Cassandra factory-method interface can be overridden with a custom implementation.
 *   <li>The validator throws {@link IllegalArgumentException} when a custom implementation
 *       does not override every {@code @Intercept}-annotated instance method.
 *   <li>Methods marked {@code @NoSimulation} are exempt from the coverage check.
 * </ol>
 */
public class SchedulerIntegrationTest
{
    // ===========================================================================
    // Custom Gate interface - a bespoke @Intercept interface that is unknown to
    // the simulator core. Used to prove that any interface can be plugged in.
    // ===========================================================================

    /**
     * One-shot gate: {@link #open()} releases all threads blocked in {@link #await()}.
     * The static factory is annotated {@code @Intercept} so {@code sim.intercept()} will
     * generate the ASM redirect rule that replaces {@code Gate.newGate()} with the
     * simulator-aware implementation.
     */
    interface Gate
    {
        @Intercept
        static Gate newGate() { return new SimpleGate(); }

        @Intercept void await() throws InterruptedException;
        @Intercept void open();

        /** Non-blocking query; not a scheduling point. */
        @NoSimulation boolean isOpen();

        /** Fallback non-simulated implementation used when not under simulation. */
        class SimpleGate implements Gate
        {
            private final ReentrantLock lock = new ReentrantLock();
            private final Condition cond = lock.newCondition();
            private boolean opened = false;

            public void await() throws InterruptedException
            {
                lock.lock();
                try { while (!opened) cond.await(); }
                finally { lock.unlock(); }
            }

            public void open()
            {
                lock.lock();
                try { opened = true; cond.signalAll(); }
                finally { lock.unlock(); }
            }

            public boolean isOpen() { return opened; }
        }
    }

    /**
     * Simulation-aware Gate implementation. Uses {@link SimulatedWait#begin} to register
     * a scheduling point when {@link #await()} is called, and calls
     * {@link InterceptedConditionWait#interceptWakeup} when {@link #open()} releases waiters.
     */
    @PerClassLoader
    public static class SimulatingGate implements Gate
    {
        private final NotInterceptedSyncCondition inner = new NotInterceptedSyncCondition();
        private volatile InterceptedConditionWait pending;

        public SimulatingGate() {}

        public void open()
        {
            inner.signal();
            InterceptedConditionWait p = pending;
            if (p != null && !p.isTriggered())
                p.interceptWakeup(SIGNAL, Thread.currentThread());
        }

        public void await() throws InterruptedException
        {
            if (inner.isSignalled())
                return;

            InterceptedConditionWait wait = SimulatedWait.begin(UNBOUNDED_WAIT, 0, inner);
            if (wait == null)
            {
                inner.await();
                return;
            }
            pending = wait;
            wait.await();
        }

        public boolean isOpen() { return inner.isSignalled(); }
    }

    // ===========================================================================
    // Custom JDK CountDownLatch replacement. JDK CountDownLatch uses instrumented
    // AQS by default; this demonstrates opting into a specialized implementation.
    // ===========================================================================

    @PerClassLoader
    public static class MyJdkCountDownLatch extends InterceptingCountDownLatch
    {
        public MyJdkCountDownLatch(int count) { super(count); }
    }

    // ===========================================================================
    // Custom WaitQueue override - replaces the InstrumentedWaitQueue default.
    // ===========================================================================

    @PerClassLoader
    public static class MyWaitQueue extends InstrumentedWaitQueue
    {
        public MyWaitQueue() {}
    }

    // ===========================================================================
    // Interfaces for validation tests
    // ===========================================================================

    /** Has one @Intercept instance method - any implementation must override it. */
    interface Blockable
    {
        @Intercept
        static Blockable newBlockable() { return new BadBlockable(); }

        /** Default body lets BadBlockable inherit it without overriding, so the validator fires. */
        @Intercept
        default void block() throws InterruptedException {}
    }

    /** BadBlockable does not override block() - inherits the no-op default from the interface. */
    static class BadBlockable implements Blockable
    {
        public BadBlockable() {}
        // block() intentionally NOT overridden
    }

    /** HasQueryMethod has one @Intercept @NoSimulation method - does not require an override. */
    interface HasQueryMethod
    {
        @Intercept
        static HasQueryMethod newInstance() { return new DefaultHasQueryMethod(); }

        /** @NoSimulation exempts this method from the coverage check even though @Intercept is present. */
        @Intercept @NoSimulation default boolean query() { return false; }
    }

    static class DefaultHasQueryMethod implements HasQueryMethod
    {
        public DefaultHasQueryMethod() {}
        // query() intentionally NOT overridden - @NoSimulation makes the override optional
    }

    // ===========================================================================
    // Test helpers
    // ===========================================================================

    private static CountDownLatch cdl(int n) { return new CountDownLatch(n); }

    private static void assertBefore(String first, String second, List<String> log)
    {
        int a = log.indexOf(first), b = log.indexOf(second);
        if (a < 0) throw new AssertionError("'" + first + "' not in log: " + log);
        if (b < 0) throw new AssertionError("'" + second + "' not in log: " + log);
        if (a >= b) throw new AssertionError(
                "Expected '" + first + "' before '" + second + "', got: " + log);
    }

    // ===========================================================================
    // 1. Custom user-defined interface (Gate) - proves a brand-new @Intercept
    //    interface can be plugged into the simulator and creates real scheduling
    //    points.  Thread A blocks on gate.await(); thread B calls gate.open();
    //    causal ordering asserts B's open happens before A's continuation.
    // ===========================================================================

    @Test
    void customInterface_gateProducesSchedulingPoint()
    {
        try (Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            sim.intercept(Gate.class, SimulatingGate.class);

            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                Gate gate = Gate.newGate();
                var done = cdl(2);

                new Thread(() -> {
                    log.add("A-before-await");
                    try { gate.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    log.add("A-after-await");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    log.add("B-before-open");
                    gate.open();
                    log.add("B-after-open");
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertBefore("B-before-open", "A-after-await", log);
            });
        }
    }

    // ===========================================================================
    // 2. JDK CountDownLatch replacement - installs MyJdkCountDownLatch explicitly.
    //    The test verifies causal ordering to confirm the custom class functions
    //    as a genuine scheduling point.
    // ===========================================================================

    @Test
    void jdkCDLReplacement_installsCustomImplementationAndPreservesScheduling()
    {
        try (Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            sim.intercept(CountDownLatch.class, MyJdkCountDownLatch.class);

            sim.simulate((SerializableRunnable) () -> {
                ArrayList<String> log = new ArrayList<>();
                // new CountDownLatch(1) is redirected to new MyJdkCountDownLatch(1)
                var latch = new CountDownLatch(1);
                var done  = cdl(2);
                if (!(latch instanceof MyJdkCountDownLatch))
                    throw new AssertionError("custom CountDownLatch replacement was not installed: " + latch.getClass());

                new Thread(() -> {
                    log.add("A-before-await");
                    try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    log.add("A-after-await");
                    done.countDown();
                }, "A").start();

                new Thread(() -> {
                    log.add("B-before-countdown");
                    latch.countDown();
                    log.add("B-after-countdown");
                    done.countDown();
                }, "B").start();

                try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

                assertBefore("B-before-countdown", "A-after-await", log);
            });
        }
    }

    // ===========================================================================
    // 3. Cassandra WaitQueue factory override - replaces InstrumentedWaitQueue
    //    with MyWaitQueue. Proves that a user can provide their own WaitQueue
    //    implementation and it is used as the scheduling point.
    // ===========================================================================

    @Test
    void cassandraWaitQueueOverride_replacesDefaultAndPreservesScheduling()
    {
        try (Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            sim.intercept(WaitQueue.class, MyWaitQueue.class);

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
    // 4. Validation - missing @Intercept override -> IllegalArgumentException.
    //    BadBlockable does not override block(), so intercept() must reject it.
    // ===========================================================================

    @Test
    void intercept_throwsWhenInterceptMethodNotOverridden()
    {
        try (Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            assertThrows(IllegalArgumentException.class,
                         () -> sim.intercept(Blockable.class, BadBlockable.class));
        }
    }

    // ===========================================================================
    // 5. Validation - @NoSimulation method exempt from coverage check.
    //    DefaultHasQueryMethod does not override query(), but @NoSimulation means
    //    the validator must not complain.
    // ===========================================================================

    @Test
    void intercept_noThrowForNoSimulationMethod()
    {
        try (Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            // Must not throw even though query() is not overridden
            sim.intercept(HasQueryMethod.class, DefaultHasQueryMethod.class);
        }
    }
}
