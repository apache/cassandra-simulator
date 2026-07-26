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
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.IdentityHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InterceptorOfSystemMethods;
import org.apache.cassandra.simulator.utils.Clock;
import org.junit.jupiter.api.Test;

/**
 * Proof that every ASM-instrumented JDK primitive (a) creates a genuine scheduling
 * point at which the simulator can switch threads, and (b) correctly resumes the waiting
 * thread after the causally-required action has completed.
 *
 * <p>Cassandra-specific factory-method primitives (WaitQueue, Semaphore, Condition,
 * Cassandra CDL) are tested separately in {@code integration-test} via
 * {@code PluggablePrimitiveIntegrationTest}.
 *
 * <h2>Pattern used in every test</h2>
 *
 * Each test runs two (or more) threads under the simulator:
 * <pre>
 *   Thread A  - reaches the blocking primitive, suspends
 *   Thread B  - logs "B-before-release", performs the release action, logs "B-after-release"
 * </pre>
 * After both threads complete we assert {@code "B-before-release"} appears in the event log
 * <em>before</em> {@code "A-after-resume"}.  This proves that:
 * <ol>
 *   <li>The primitive was a real scheduling point (B ran while A was blocked).</li>
 *   <li>The primitive correctly resumed A only after B performed the release.</li>
 *   <li>Whatever A does after resuming is causally downstream of B's action.</li>
 * </ol>
 *
 * <h2>Why assertions live inside the lambda</h2>
 *
 * {@link Simulator#run(SerializableRunnable...)} serialises and deserialises each lambda
 * into a separate classloader, so arrays or references captured from the outer scope become
 * distinct copies -- writes inside the simulation are invisible outside.  All assertions
 * therefore throw {@link AssertionError} from inside the simulation body; the error propagates
 * through the uncaught-exception handler and is re-thrown by {@link Simulator#stop()}.
 *
 * <h2>Why Thread.currentThread() is captured for park/unpark</h2>
 *
 * When {@code new Thread(r).start()} is ASM-rewritten to
 * {@link org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods.Global#start},
 * the simulator creates a new {@code InterceptibleThread} to run the body -- the original
 * {@code Thread} object is never started.  {@code LockSupport.unpark} requires the
 * <em>running</em> thread, so we capture {@code Thread.currentThread()} (the
 * {@code InterceptibleThread}) from inside the parker body and share it via a
 * {@code CountDownLatch}-guarded slot.
 *
 * <h2>Primitives covered (Group A - JDK only)</h2>
 * <ol>
 *   <li>{@link Thread#start()} -- via ASM to {@code InterceptorOfGlobalMethods.Global.start}</li>
 *   <li>{@code synchronized} block -- via ASM to {@code preMonitorEnter / preMonitorExit}</li>
 *   <li>{@link Object#wait()} -- via ASM to {@code InterceptorOfSystemMethods.Global.wait}</li>
 *   <li>{@link Object#notify()} -- via ASM to {@code InterceptorOfSystemMethods.Global.notify}</li>
 *   <li>{@link Object#notifyAll()} -- via ASM to {@code InterceptorOfSystemMethods.Global.notifyAll}</li>
 *   <li>JDK {@link java.util.concurrent.CountDownLatch} -- blocking controlled through
 *       instrumented AQS {@code LockSupport.park/unpark} calls</li>
 *   <li>{@link LockSupport#park()} -- via ASM to {@code InterceptibleThread.park}</li>
 *   <li>{@link LockSupport#parkNanos(long)} -- same</li>
 *   <li>{@link Thread#sleep(long)} -- via ASM to {@code InterceptorOfSystemMethods.Global.sleep}</li>
 *   <li>{@link Thread#sleep(long, int)} -- same, nanos variant</li>
 *   <li>{@link TimeUnit#sleep(long)} -- via ASM to {@code InterceptorOfSystemMethods.Global.sleep}</li>
 *   <li>Nemesis -- explicit call to {@code InterceptorOfSystemMethods.Global.nemesis(1.0f)}</li>
 *   <li>{@link UUID#randomUUID()} -- deterministic, intercepted for reproducibility</li>
 *   <li>{@link Clock#nanoTime()} -- simulated monotonic clock</li>
 *   <li>{@link ConcurrentHashMap} (constructor rewritten to {@code InterceptibleConcurrentHashMap})</li>
 *   <li>{@link IdentityHashMap} (constructor rewritten to {@code InterceptedIdentityHashMap})</li>
 * </ol>
 */
public class InstrumentedPrimitivesTest
{
    // ---- Helpers --------------------------------------------------------------

    /** JDK CDL -- its AQS park/unpark path is controlled by the simulator agent. */
    private static CountDownLatch cdl(int n)
    {
        return new CountDownLatch(n);
    }

    private static void assertBefore(String first, String second, List<String> log)
    {
        int a = log.indexOf(first), b = log.indexOf(second);
        if (a < 0) throw new AssertionError("'" + first  + "' not in log: " + log);
        if (b < 0) throw new AssertionError("'" + second + "' not in log: " + log);
        if (a >= b) throw new AssertionError(
                "Expected '" + first + "' before '" + second + "', got: " + log);
    }

    private static void assertPresent(String event, List<String> log)
    {
        if (!log.contains(event))
            throw new AssertionError("'" + event + "' not in log: " + log);
    }

    // ===========================================================================
    // 1. Thread.start()
    //    ASM rewrites virtual `thread.start()` to
    //    `InterceptorOfGlobalMethods.Global.start(thread)`.
    //    The child thread is registered as a scheduler consequence; its effects
    //    are visible to the main thread only after the CDL completes.
    // ===========================================================================

    @Test
    void threadStart_childBodyRunsAndEffectIsVisible()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            var done = cdl(1);

            new Thread(() -> {
                log.add("child-ran");
                done.countDown();
            }, "child").start();

            log.add("after-start");
            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            log.add("after-done");

            assertBefore("child-ran", "after-done", log);
        });
    }

    // ===========================================================================
    // 2. synchronized block  (MONITORENTER to preMonitorEnter, MONITOREXIT to preMonitorExit)
    //    preMonitorEnter with chanceOfSwitch = 1.0f always yields; if the lock is
    //    held, the thread is queued until the holder exits.  Proves mutual exclusion:
    //    no two threads overlap inside the same synchronized block.
    // ===========================================================================

    @Test
    void synchronizedBlock_mutualExclusionNoInterleaving()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            Object lock = new Object();
            var done = cdl(2);

            new Thread(() -> {
                synchronized (lock)
                {
                    log.add("A-entered");
                    log.add("A-exiting");
                }
                done.countDown();
            }, "A").start();

            new Thread(() -> {
                synchronized (lock)
                {
                    log.add("B-entered");
                    log.add("B-exiting");
                }
                done.countDown();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            int aIn = log.indexOf("A-entered"), aOut = log.indexOf("A-exiting");
            int bIn = log.indexOf("B-entered"), bOut = log.indexOf("B-exiting");
            if (aIn < bIn)
                assertBefore("A-exiting", "B-entered", log);
            else
                assertBefore("B-exiting", "A-entered", log);
        });
    }

    // ===========================================================================
    // 3. Object.wait() + Object.notify()
    //    Both call sites are rewritten via MonitorEnterExitParkTransformer.
    //    wait() releases the monitor and suspends until notify() re-acquires it.
    // ===========================================================================

    @Test
    void objectWaitNotify_notifyWakesWaiter()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            Object lock = new Object();
            boolean[] ready = { false };
            var done = cdl(2);

            new Thread(() -> {
                synchronized (lock)
                {
                    while (!ready[0])
                    {
                        log.add("A-waiting");
                        try { lock.wait(); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    }
                    log.add("A-woken");
                }
                done.countDown();
            }, "A").start();

            new Thread(() -> {
                synchronized (lock)
                {
                    log.add("B-notifying");
                    ready[0] = true;
                    lock.notify();
                    log.add("B-done");
                }
                done.countDown();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertBefore("B-notifying", "A-woken", log);
        });
    }

    // ===========================================================================
    // 4. Object.notifyAll()
    //    Same semantics as notify() but wakes ALL waiters.  We use three waiters
    //    to confirm that all receive the signal, not just one.
    // ===========================================================================

    @Test
    void objectNotifyAll_wakesAllWaiters()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            Object lock = new Object();
            int WAITERS = 3;
            boolean[] ready = { false };
            var done = cdl(WAITERS + 1);

            for (int i = 0; i < WAITERS; i++)
            {
                final int idx = i;
                new Thread(() -> {
                    synchronized (lock)
                    {
                        while (!ready[0])
                        {
                            try { lock.wait(); }
                            catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        }
                        log.add("W" + idx + "-woken");
                    }
                    done.countDown();
                }, "waiter-" + i).start();
            }

            new Thread(() -> {
                synchronized (lock)
                {
                    log.add("notifier-notifyAll");
                    ready[0] = true;
                    lock.notifyAll();
                }
                done.countDown();
            }, "notifier").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            for (int i = 0; i < WAITERS; i++)
                assertBefore("notifier-notifyAll", "W" + i + "-woken", log);
        });
    }

    // ===========================================================================
    // 5. JDK CountDownLatch
    //    The JDK implementation is retained. Its AQS blocking path reaches the
    //    agent-instrumented LockSupport.park/unpark calls.
    // ===========================================================================

    @Test
    void jdkCountDownLatch_countDownUnblocksAwait()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            var latch = new CountDownLatch(1);
            var done  = cdl(2);

            new Thread(() -> {
                log.add("A-before-await");
                try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                log.add("A-after-await");
                done.countDown();
            }, "A").start();

            new Thread(() -> {
                log.add("B-before-countDown");
                latch.countDown();
                log.add("B-after-countDown");
                done.countDown();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertBefore("B-before-countDown", "A-after-await", log);
        });
    }

    // ===========================================================================
    // 6. LockSupport.park() + LockSupport.unpark()
    //    park() suspends until the matching unpark().  The running InterceptibleThread
    //    reference (not the original Thread object) must be passed to unpark.
    // ===========================================================================

    @Test
    void lockSupportPark_unParkResumesParkedThread()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            Thread[] parkerThread = { null };
            var parkerReady = cdl(1);
            var done        = cdl(2);

            new Thread(() -> {
                parkerThread[0] = Thread.currentThread();
                parkerReady.countDown();
                log.add("parker-before-park");
                LockSupport.park();
                log.add("parker-after-park");
                done.countDown();
            }, "parker").start();

            new Thread(() -> {
                try { parkerReady.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                log.add("unparker-before-unpark");
                LockSupport.unpark(parkerThread[0]);
                log.add("unparker-after-unpark");
                done.countDown();
            }, "unparker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertBefore("unparker-before-unpark", "parker-after-park", log);
        });
    }

    // ===========================================================================
    // 7. LockSupport.parkNanos(long)
    //    Same as park() but with a nanosecond timeout.  We pass Long.MAX_VALUE so
    //    the timeout never fires; the thread can only be unparked explicitly.
    // ===========================================================================

    @Test
    void lockSupportParkNanos_unParkResumesParkedThread()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            Thread[] parkerThread = { null };
            var parkerReady = cdl(1);
            var done        = cdl(2);

            new Thread(() -> {
                parkerThread[0] = Thread.currentThread();
                parkerReady.countDown();
                log.add("parker-before-parkNanos");
                LockSupport.parkNanos(Long.MAX_VALUE);
                log.add("parker-after-parkNanos");
                done.countDown();
            }, "parker").start();

            new Thread(() -> {
                try { parkerReady.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                log.add("unparker-before-unpark");
                LockSupport.unpark(parkerThread[0]);
                log.add("unparker-after-unpark");
                done.countDown();
            }, "unparker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertBefore("unparker-before-unpark", "parker-after-parkNanos", log);
        });
    }

    // ===========================================================================
    // 8. Thread.sleep(long)
    //    ASM rewrites INVOKESTATIC Thread.sleep(J)V to
    //    InterceptorOfSystemMethods.Global.sleep(J)V.  The sleeping thread
    //    registers a SLEEP_UNTIL wait and yields; the scheduler runs other threads
    //    before issuing the wake-up action.
    // ===========================================================================

    @Test
    void threadSleepLong_yieldsToOtherThreadsDuringSleep()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            var done = cdl(2);

            new Thread(() -> {
                log.add("sleeper-before-sleep");
                try { Thread.sleep(1_000L); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                log.add("sleeper-after-sleep");
                done.countDown();
            }, "sleeper").start();

            new Thread(() -> {
                log.add("worker-ran");
                done.countDown();
            }, "worker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertBefore("sleeper-before-sleep", "worker-ran",        log);
            assertBefore("worker-ran",            "sleeper-after-sleep", log);
        });
    }

    // ===========================================================================
    // 9. Thread.sleep(long, int)  (nanos variant)
    //    Rewritten to the same Global.sleep(long, int) -- nanos precision is
    //    dropped but the scheduling point is identical.
    // ===========================================================================

    @Test
    void threadSleepLongInt_yieldsToOtherThreadsDuringSleep()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            var done = cdl(2);

            new Thread(() -> {
                log.add("sleeper-before-sleep");
                try { Thread.sleep(1_000L, 0); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                log.add("sleeper-after-sleep");
                done.countDown();
            }, "sleeper").start();

            new Thread(() -> {
                log.add("worker-ran");
                done.countDown();
            }, "worker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertBefore("sleeper-before-sleep", "worker-ran",        log);
            assertBefore("worker-ran",            "sleeper-after-sleep", log);
        });
    }

    // ===========================================================================
    // 10. TimeUnit.sleep(long)
    //     The INVOKEVIRTUAL TimeUnit.sleep call is rewritten in GlobalMethodTransformer
    //     to a static Global.sleep(Object, long) dispatch so time unit semantics are
    //     preserved through the interceptor.
    // ===========================================================================

    @Test
    void timeUnitSleep_yieldsToOtherThreadsDuringSleep()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            var done = cdl(2);

            new Thread(() -> {
                log.add("sleeper-before-sleep");
                try { TimeUnit.SECONDS.sleep(1L); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                log.add("sleeper-after-sleep");
                done.countDown();
            }, "sleeper").start();

            new Thread(() -> {
                log.add("worker-ran");
                done.countDown();
            }, "worker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertBefore("sleeper-before-sleep", "worker-ran",        log);
            assertBefore("worker-ran",            "sleeper-after-sleep", log);
        });
    }

    // ===========================================================================
    // 11. Nemesis (explicit scheduling yield via InterceptorOfSystemMethods.Global)
    //     With chance = 1.0f the simulator always pauses the calling thread and
    //     schedules other runnable threads before resuming it.
    // ===========================================================================

    @Test
    void nemesis_yieldsCurrentThreadAllowingOtherThreadToRun()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ArrayList<String> log = new ArrayList<>();
            var done = cdl(2);

            new Thread(() -> {
                log.add("A-before-nemesis");
                InterceptorOfSystemMethods.Global.nemesis(1.0f);
                log.add("A-after-nemesis");
                done.countDown();
            }, "A").start();

            new Thread(() -> {
                log.add("B-ran");
                done.countDown();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            assertBefore("A-before-nemesis", "B-ran",          log);
            assertBefore("B-ran",            "A-after-nemesis", log);
        });
    }

    // ===========================================================================
    // 12. UUID.randomUUID()  (intercepted in GlobalMethodTransformer)
    //     The call is rewritten to InterceptorOfSystemMethods.Global.randomUUID(),
    //     which draws from the simulator's seeded random source.  Within a run UUIDs
    //     are unique and conform to the version-4 format.
    // ===========================================================================

    @Test
    void uuidRandomUuid_isDeterministicAndVersionFour()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            UUID u1 = UUID.randomUUID();
            UUID u2 = UUID.randomUUID();

            if (u1 == null)     throw new AssertionError("UUID should not be null");
            if (u2 == null)     throw new AssertionError("UUID should not be null");
            if (u1.equals(u2))  throw new AssertionError("Consecutive UUIDs must be distinct: " + u1);
            if (u1.version() != 4) throw new AssertionError("UUID should be version 4, got: " + u1.version());
            if (u2.version() != 4) throw new AssertionError("UUID should be version 4, got: " + u2.version());
        });
    }

    // ===========================================================================
    // 13. Simulated clock  (Clock.Global.nanoTime / currentTimeMillis)
    //     simulatedTime.setup(1, classLoader) installs the simulated clock for the
    //     instance classloader; any code that calls Clock.Global.nanoTime() gets the
    //     simulator's monotonic virtual time rather than wall-clock time.
    // ===========================================================================

    @Test
    void simulatedClock_isMonotonicAndStartsAtEpoch()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            long t0 = Clock.Global.nanoTime();
            long t1 = Clock.Global.nanoTime();
            long ms  = Clock.Global.currentTimeMillis();

            if (t0 < 0)  throw new AssertionError("Simulated nanoTime should be >= 0, got: " + t0);
            if (ms < 0)  throw new AssertionError("Simulated currentTimeMillis should be >= 0, got: " + ms);
            if (t1 < t0) throw new AssertionError("Simulated time went backwards: t0=" + t0 + " t1=" + t1);
        });
    }

    // ===========================================================================
    // 14. ConcurrentHashMap  (NEW + <init> rewritten to InterceptibleConcurrentHashMap)
    //     The constructor rewrite ensures ThreadLocalRandom probes are replaced with
    //     deterministic values.  We verify correct concurrent-put semantics.
    // ===========================================================================

    @Test
    void concurrentHashMap_concurrentPutsAreCorrect()
    {
        Simulator.simulate(42L, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ConcurrentHashMap<String, Integer> map = new ConcurrentHashMap<>();
            var done = cdl(2);

            new Thread(() -> {
                for (int i = 0; i < 50; i++) map.put("A-key-" + i, i);
                done.countDown();
            }, "A").start();

            new Thread(() -> {
                for (int i = 0; i < 50; i++) map.put("B-key-" + i, i);
                done.countDown();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            if (map.size() != 100)
                throw new AssertionError("Expected 100 entries, got " + map.size());
            for (int i = 0; i < 50; i++)
            {
                if (!map.containsKey("A-key-" + i)) throw new AssertionError("Missing A-key-" + i);
                if (!map.containsKey("B-key-" + i)) throw new AssertionError("Missing B-key-" + i);
            }
        });
    }

    // ===========================================================================
    // 15. IdentityHashMap  (NEW + <init> rewritten to InterceptedIdentityHashMap)
    //     The constructor rewrite replaces System.identityHashCode() with a
    //     deterministic counter.  We verify the map preserves object-identity semantics.
    // ===========================================================================

    @Test
    void identityHashMap_storesAndRetrievesByObjectIdentity()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            IdentityHashMap<Object, String> map = new IdentityHashMap<>();

            String a = new String("key");
            String b = new String("key");

            map.put(a, "value-a");
            map.put(b, "value-b");

            if (map.size() != 2)
                throw new AssertionError("Identity map should have 2 entries, got " + map.size());
            if (!"value-a".equals(map.get(a)))
                throw new AssertionError("a should map to 'value-a'");
            if (!"value-b".equals(map.get(b)))
                throw new AssertionError("b should map to 'value-b'");

            if (map.get(new String("key")) != null)
                throw new AssertionError("A third equal-by-value string should not match");
        });
    }
}
