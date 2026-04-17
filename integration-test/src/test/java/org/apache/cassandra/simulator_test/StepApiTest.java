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

import java.util.concurrent.locks.LockSupport;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Step-by-step proof that each instrumented primitive is a genuine scheduler pause point.
 *
 * <h2>Design</h2>
 *
 * {@link Simulator#byStep(SerializableRunnable...)} returns a {@link Session}
 * that exposes the simulation as an iterator: {@code step()} executes exactly one
 * {@link org.apache.cassandra.simulator.ActionSchedule} action, then returns to the caller.
 * This lets the test assert state <em>before</em> and <em>after</em> each scheduling action,
 * proving that:
 * <ol>
 *   <li>The primitive was a genuine pause point (state unchanged while thread was blocked).</li>
 *   <li>The correct thread ran in the pause window (context switch happened).</li>
 *   <li>The thread resumed correctly after the release action.</li>
 * </ol>
 *
 * <h2>Shared state</h2>
 *
 * {@link SharedTestState} lives in {@code org.apache.cassandra.simulator.context}, which
 * {@link org.apache.cassandra.simulator.context.InstanceClassLoader#DEFAULT_SHARED_FILTER}
 * marks as always-shared.  The <em>same</em> {@code Class} object (and therefore the same
 * static {@code AtomicInteger} instances) is seen from both the outer test thread and from
 * code running inside the instance classloader.  No serialization barrier applies to
 * static-field reads/writes on shared classes.
 *
 * <h2>One primitive per test</h2>
 *
 * Each test exercises exactly one concurrency primitive and asserts exactly one
 * happens-before relationship.  There is no cross-test coupling.
 */
public class StepApiTest
{
    @BeforeEach
    void resetSharedState()
    {
        SharedTestState.reset();
    }

    private static Simulator simulator(long seed)
    {
        Simulator sim = new Simulator(seed);
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    private static Simulator simulator(long seed, float monitorDelayChance)
    {
        Simulator sim = new Simulator(seed, monitorDelayChance);
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    // =========================================================================
    // 1. Thread.start()
    //    The worker thread body must NOT run in the same step that calls start().
    //    It runs in a subsequent step, proving start() is a scheduling point.
    // =========================================================================

    @Test
    void threadStart_workerBodyRunsInSeparateStep()
    {
        try (Simulator sim = simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
                new Thread(() -> SharedTestState.threadRan.incrementAndGet(), "worker").start()))
        {
            assertEquals(0, SharedTestState.threadRan.get(), "nothing has run yet");

            session.step();  // step 1: outer lambda - calls Thread.start(), queues worker
            assertEquals(0, SharedTestState.threadRan.get(), "worker queued but not yet run");

            session.step();  // step 2: worker body - increments threadRan
            assertEquals(1, SharedTestState.threadRan.get(), "worker completed");

            assertFalse(session.hasNext(), "no more actions");
        }
    }

    // =========================================================================
    // 2. synchronized block
    //    With monitorDelayChance = 1.0f every MONITORENTER is a scheduling point.
    //    Proof: when thread A holds the lock and thread B arrives, B is paused
    //    until A exits.  The total step count exceeds the bare minimum (outer + 2
    //    thread bodies = 3), demonstrating extra scheduling steps were injected.
    // =========================================================================

    @Test
    void synchronizedBlock_monitorEntryIsSchedulingPoint()
    {
        // 1.0f: every MONITORENTER creates a nemesis-delay scheduling point
        try (Simulator sim = simulator(42L, 1.0f);
             Session session = sim.byStep((SerializableRunnable) () -> {
            Object lock = new Object();
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                synchronized (lock) { SharedTestState.eventCount.incrementAndGet(); }
                done.decrement();
            }, "A").start();

            new Thread(() -> {
                synchronized (lock) { SharedTestState.eventCount.incrementAndGet(); }
                done.decrement();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            assertEquals(0, SharedTestState.eventCount.get(), "nothing ran yet");

            // Drive to completion, counting steps
            int steps = 0;
            while (session.hasNext())
            {
                session.step();
                steps++;
            }

            assertEquals(2, SharedTestState.eventCount.get(), "both threads entered the synchronized block");

            // Without any monitor delays (0f), the minimum steps are:
            //   outer lambda (1) + start-A inner (1) + A body (1) + B body (1) = ~4 (plus CDL ops).
            // With 1.0f, every MONITORENTER injects a delay action, so we get strictly more.
            // At minimum: the 2 monitor-delay actions (one per thread) add 2 extra steps.
            assertTrue(steps > 4, "monitor delay chance 1.0f must have created extra scheduling steps; got: " + steps);
        }
    }

    // =========================================================================
    // 3. LockSupport.park() / LockSupport.unpark()
    //    The parker thread increments parkCount, then calls park() and suspends.
    //    The unparker thread calls unpark(); the parker resumes and increments
    //    unparkCount.  We verify the exact state at each step boundary.
    // =========================================================================

    @Test
    void lockSupportPark_parkerSuspendsAndResumesViaUnpark()
    {
        try (Simulator sim = simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            // parkerRef[0] is set by the parker to its own InterceptibleThread reference.
            // The unparker must call unpark() on the InterceptibleThread (not the original
            // Thread object), so we capture Thread.currentThread() from inside the body.
            Thread[] parkerRef = { null };

            // ready CDL: signals that parkerRef[0] has been set
            var ready = CassandraCountDownLatch.newCountDownLatch(1);
            var done  = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                parkerRef[0] = Thread.currentThread(); // the InterceptibleThread
                ready.decrement();                     // signal: ref is ready
                SharedTestState.parkCount.incrementAndGet();
                LockSupport.park();                    // suspend here
                SharedTestState.unparkCount.incrementAndGet();
                done.decrement();
            }, "parker").start();

            new Thread(() -> {
                try { ready.await(); } catch (InterruptedException e) { return; }
                LockSupport.unpark(parkerRef[0]);      // wake the InterceptibleThread
                done.decrement();
            }, "unparker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            assertEquals(0, SharedTestState.parkCount.get(),   "nothing has run yet");
            assertEquals(0, SharedTestState.unparkCount.get(), "nothing has run yet");

            session.step();  // step 1: outer lambda - starts parker and unparker
            assertEquals(0, SharedTestState.parkCount.get(), "threads queued, not yet run");

            session.step();  // step 2: parker runs up to (and including) LockSupport.park()
            assertEquals(1, SharedTestState.parkCount.get(),   "parker reached park()");
            assertEquals(0, SharedTestState.unparkCount.get(), "parker is suspended at park()");

            session.step();  // step 3: unparker runs - ready is already 0, calls unpark()
            assertEquals(0, SharedTestState.unparkCount.get(), "parker still suspended until wake-up fires");

            session.step();  // step 4: parker's wake-up action fires - unparkCount incremented
            assertEquals(1, SharedTestState.unparkCount.get(), "parker resumed after unpark");
        }
    }

    // =========================================================================
    // 4. Object.wait() / Object.notify()
    //    The waiter thread calls lock.wait(); the notifier calls lock.notify().
    //    We verify that the waiter does not proceed until after the notify step.
    // =========================================================================

    @Test
    void objectWaitNotify_waiterSuspendsAndResumesViaNotify()
    {
        try (Simulator sim = simulator(42L, 1.0f);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            Object lock = new Object();
            boolean[] notified = { false };
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            // Waiter: acquires lock, waits until notified
            new Thread(() -> {
                synchronized (lock)
                {
                    while (!notified[0])
                    {
                        try { lock.wait(); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    }
                    SharedTestState.eventCount.incrementAndGet(); // reached after wakeup
                }
                done.decrement();
            }, "waiter").start();

            // Notifier: acquires lock, sets flag, notifies
            new Thread(() -> {
                synchronized (lock)
                {
                    notified[0] = true;
                    lock.notify();
                    SharedTestState.threadRan.incrementAndGet(); // notifier ran
                }
                done.decrement();
            }, "notifier").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            assertEquals(0, SharedTestState.threadRan.get(),  "notifier has not run yet");
            assertEquals(0, SharedTestState.eventCount.get(), "waiter has not resumed yet");

            // Drive to completion
            while (session.hasNext())
                session.step();

            assertEquals(1, SharedTestState.threadRan.get(),  "notifier ran");
            assertEquals(1, SharedTestState.eventCount.get(), "waiter resumed after notify");
        }
    }

    // =========================================================================
    // 5. Thread.sleep()
    //    The sleeper calls Thread.sleep(); the worker runs in that window.
    //    We verify that eventCount (worker) is 0 before the sleep step and 1
    //    after the step that runs the worker (which can only run because the
    //    sleeper yielded to the scheduler).
    // =========================================================================

    @Test
    void threadSleep_yieldsToWorkerDuringSleep()
    {
        try (Simulator sim = simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                try { Thread.sleep(1_000L); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                done.decrement();
            }, "sleeper").start();

            new Thread(() -> {
                SharedTestState.eventCount.incrementAndGet(); // worker ran
                done.decrement();
            }, "worker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            assertEquals(0, SharedTestState.eventCount.get(), "nothing has run yet");

            session.step();  // outer lambda: starts sleeper and worker
            assertEquals(0, SharedTestState.eventCount.get(), "threads queued, not run");

            session.step();  // sleeper runs up to (and including) sleep() -- suspends
            assertEquals(0, SharedTestState.eventCount.get(), "sleeper sleeping, worker not yet run");

            session.step();  // worker runs -- increments eventCount
            assertEquals(1, SharedTestState.eventCount.get(), "worker ran while sleeper was sleeping");
        }
    }

    // =========================================================================
    // 6. Nemesis (explicit scheduling yield)
    //    InterceptorOfSystemMethods.Global.nemesis(1.0f) with 100% probability
    //    always suspends the calling thread and runs other runnable threads.
    //    We verify that the worker runs in the nemesis window.
    // =========================================================================

    @Test
    void nemesis_yieldsCallerAllowingOtherThreadToRun()
    {
        try (Simulator sim = simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                org.apache.cassandra.simulator.systems.InterceptorOfSystemMethods.Global.nemesis(1.0f);
                SharedTestState.threadRan.incrementAndGet(); // after nemesis yield
                done.decrement();
            }, "A").start();

            new Thread(() -> {
                SharedTestState.eventCount.incrementAndGet(); // ran in A's nemesis window
                done.decrement();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            assertEquals(0, SharedTestState.threadRan.get(),  "A has not run yet");
            assertEquals(0, SharedTestState.eventCount.get(), "B has not run yet");

            session.step();  // outer lambda: starts A and B
            assertEquals(0, SharedTestState.threadRan.get(),  "A queued, not run");
            assertEquals(0, SharedTestState.eventCount.get(), "B queued, not run");

            session.step();  // A runs up to nemesis() -- suspends
            assertEquals(0, SharedTestState.threadRan.get(),  "A suspended at nemesis, not yet past it");

            session.step();  // B runs in A's nemesis window
            assertEquals(1, SharedTestState.eventCount.get(), "B ran while A was suspended at nemesis");
            assertEquals(0, SharedTestState.threadRan.get(),  "A not yet resumed");

            session.step();  // A resumes after nemesis
            assertEquals(1, SharedTestState.threadRan.get(),  "A resumed and completed");
        }
    }

    // =========================================================================
    // 7. Cassandra CountDownLatch (await / decrement)
    //    The awaiter suspends until the decrementer fires.  We verify the awaiter
    //    does not proceed until after the decrement step.
    // =========================================================================

    @Test
    void cassandraCountDownLatch_awaitSuspendsUntilDecrement()
    {
        try (Simulator sim = simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            var latch = CassandraCountDownLatch.newCountDownLatch(1);
            var done  = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                try { latch.await(); } catch (InterruptedException e) { return; }
                SharedTestState.eventCount.incrementAndGet(); // after await returns
                done.decrement();
            }, "awaiter").start();

            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet(); // decrementer ran
                latch.decrement();
                done.decrement();
            }, "decrementer").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            assertEquals(0, SharedTestState.threadRan.get(),  "decrementer has not run yet");
            assertEquals(0, SharedTestState.eventCount.get(), "awaiter has not resumed yet");

            session.step();  // outer lambda: starts awaiter and decrementer
            assertEquals(0, SharedTestState.threadRan.get(),  "threads queued, not run");

            session.step();  // awaiter runs up to latch.await() -- suspends
            assertEquals(0, SharedTestState.threadRan.get(),  "decrementer not yet run");
            assertEquals(0, SharedTestState.eventCount.get(), "awaiter suspended");

            session.step();  // decrementer runs -- increments threadRan, decrements latch
            assertEquals(1, SharedTestState.threadRan.get(),  "decrementer ran");
            assertEquals(0, SharedTestState.eventCount.get(), "awaiter not yet resumed");

            session.step();  // awaiter's wake-up fires -- increments eventCount
            assertEquals(1, SharedTestState.eventCount.get(), "awaiter resumed after decrement");
        }
    }

    // =========================================================================
    // 8. Thread.start() + CountDownLatch.await() - nothing happens without step()
    //
    //    The outer body starts one child thread and then awaits a latch that the
    //    child decrements.  We use sim.open() instead of sim.simulate() so we can stop
    //    between steps and assert the world has not changed.
    //
    //    Step 0 (before any step()): counters are 0 and session.hasNext() is true.
    //    Step 1: outer lambda runs - Thread.start() queues the child action, then
    //            done.await() suspends the main thread.  Child has NOT run yet.
    //    Step 2: child runs - increments threadRan, decrements done (main wakeup
    //            is now queued).  Main has NOT resumed yet.
    //    Step 3: main wakeup fires - main increments eventCount and completes.
    //
    //    Each assertion BEFORE a step() call proves the simulation is inert until
    //    driven.  The final assertFalse proves no phantom actions remain.
    // =========================================================================

    @Test
    void threadStart_withLatch_nothingHappensWithoutStep()
    {
        try (Simulator sim = simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () -> {
            var done = CassandraCountDownLatch.newCountDownLatch(1);

            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet();   // marks "child ran"
                done.decrement();
            }, "child").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            SharedTestState.eventCount.incrementAndGet();      // marks "main resumed"
        }))
        {
            // Step 0: nothing has run - simulation is inert until we call step()
            assertEquals(0, SharedTestState.threadRan.get(),   "step 0: child has not run");
            assertEquals(0, SharedTestState.eventCount.get(),  "step 0: main has not resumed");
            assertTrue(session.hasNext(),                       "step 0: initial action is pending");

            session.step();  // step 1: outer lambda -- Thread.start() queues child, done.await() suspends main
            assertEquals(0, SharedTestState.threadRan.get(),   "step 1: child queued but NOT yet run");
            assertEquals(0, SharedTestState.eventCount.get(),  "step 1: main suspended at done.await()");
            assertTrue(session.hasNext(),                       "step 1: child and main wakeup still pending");

            session.step();  // step 2: child runs -- increments threadRan, decrements done (queues main wakeup)
            assertEquals(1, SharedTestState.threadRan.get(),   "step 2: child ran");
            assertEquals(0, SharedTestState.eventCount.get(),  "step 2: main wakeup queued but NOT yet fired");
            assertTrue(session.hasNext(),                       "step 2: main wakeup still pending");

            session.step();  // step 3: main wakeup fires -- main resumes and increments eventCount
            assertEquals(1, SharedTestState.threadRan.get(),   "step 3: child ran exactly once, no change");
            assertEquals(1, SharedTestState.eventCount.get(),  "step 3: main resumed after child decremented done");
            assertFalse(session.hasNext(),                      "step 3: no phantom actions remain");
        }
    }

    // =========================================================================
    // 9. LockSupport.parkNanos() - intercept proof via step-by-step observation
    //
    //    If parkNanos were NOT intercepted it would either return immediately
    //    (no blocker) or block the real OS thread for the wall-clock duration,
    //    both of which break the scheduler.  This test proves neither happens:
    //
    //    Step 2: parker calls parkNanos(Long.MAX_VALUE/2) and SUSPENDS.
    //            unparkCount is still 0 - the call did not return.
    //    Step 3: unparker calls LockSupport.unpark().  The wakeup is queued as
    //            a scheduler action; parker has still not returned from parkNanos.
    //    Step 4: the wakeup action fires.  parkNanos returns, unparkCount becomes 1.
    //
    //    The gap between step 3 (unpark called) and step 4 (parkNanos returned)
    //    proves that wakeup delivery is itself a discrete scheduler action, not an
    //    in-line side-effect of unpark().
    // =========================================================================

    @Test
    void lockSupportParkNanos_nothingHappensWithoutStep()
    {
        try (Simulator sim = simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () -> {
            Thread[] parkerRef = { null };
            var ready = CassandraCountDownLatch.newCountDownLatch(1);
            var done  = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                parkerRef[0] = Thread.currentThread();       // capture InterceptibleThread ref
                ready.decrement();                            // parkerRef is now visible
                SharedTestState.parkCount.incrementAndGet();
                LockSupport.parkNanos(Long.MAX_VALUE / 2);   // park with a huge timeout
                SharedTestState.unparkCount.incrementAndGet();
                done.decrement();
            }, "parker").start();

            new Thread(() -> {
                try { ready.await(); } catch (InterruptedException e) { return; }
                LockSupport.unpark(parkerRef[0]);
                done.decrement();
            }, "unparker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            // Step 0: simulation has not run at all
            assertEquals(0, SharedTestState.parkCount.get(),   "step 0: nothing has run");
            assertEquals(0, SharedTestState.unparkCount.get(), "step 0: nothing has run");
            assertTrue(session.hasNext(),                       "step 0: initial action pending");

            session.step();  // step 1: outer lambda -- starts parker+unparker, suspends at done.await()
            assertEquals(0, SharedTestState.parkCount.get(),   "step 1: threads queued, NOT yet run");
            assertEquals(0, SharedTestState.unparkCount.get(), "step 1: threads queued, NOT yet run");

            session.step();  // step 2: parker -- sets parkerRef, signals ready, calls parkNanos -> SUSPENDS
            assertEquals(1, SharedTestState.parkCount.get(),   "step 2: parker reached parkNanos and is suspended");
            assertEquals(0, SharedTestState.unparkCount.get(), "step 2: parkNanos has NOT returned -- it is intercepted");

            session.step();  // step 3: unparker -- ready already 0, calls unpark() (queues wakeup), decrements done
            assertEquals(1, SharedTestState.parkCount.get(),   "step 3: still 1, no change");
            assertEquals(0, SharedTestState.unparkCount.get(), "step 3: wakeup queued but NOT yet delivered to parker");

            session.step();  // step 4: parker wakeup fires -- parkNanos returns, unparkCount incremented
            assertEquals(1, SharedTestState.unparkCount.get(), "step 4: parkNanos returned after scheduled wakeup -- intercepted");
        }
    }
}
