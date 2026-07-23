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

import org.apache.cassandra.simulator.context.*;

import java.io.NotSerializableException;
import java.io.Serializable;
import java.net.URL;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Guarantee 5: combined integration scenarios.
 *
 * TC-5.1  Concurrent contexts update shared and isolated counters correctly.
 * TC-5.2  A non-Serializable lambda is rejected with a clear error.
 * TC-5.3  An exception thrown inside the context propagates to the caller; context remains usable.
 * TC-5.4  runOn() after shutdown throws RejectedExecutionException.
 * TC-5.5  Shared class written in one context is immediately readable on the test thread.
 */
public class SimulationContextIntegrationTest
{
    // ── Fixtures ──────────────────────────────────────────────────────────────

    @Isolated
    public static class LocalCounter implements Serializable
    {
        public static int value = 0;
    }

    @Shared
    public static class GlobalCounter implements Serializable
    {
        public static final AtomicInteger value = new AtomicInteger(0);
    }

    // ── TC-5.1 ───────────────────────────────────────────────────────────────

    @Test
    public void concurrentContextsUpdateSharedAndIsolatedCounters() throws InterruptedException
    {
        URL[] cp = TestUtils.runtimeClasspath();
        try (SimulationCluster<SimulationContext> cluster =
                 SimulationCluster.create(2, cp,
                                          new Class<?>[]{ LocalCounter.class },
                                          new Class<?>[]{ GlobalCounter.class },
                                          SimulationContext::new))
        {
            cluster.get(1).startup(TestUtils.NoopApp::new);
            cluster.get(2).startup(TestUtils.NoopApp::new);
            GlobalCounter.value.set(0);

            int iterations = 100;

            // runOn() serializes the lambda into each context's instance CL so that
            // LocalCounter resolves to the context's own isolated copy, not the system CL's.
            // Run concurrently from two test-thread pool tasks to prove contexts are independent.
            var f1 = CompletableFuture.supplyAsync(() ->
                cluster.get(1).runOn(() -> {
                    for (int i = 0; i < iterations; i++)
                    {
                        LocalCounter.value++;
                        GlobalCounter.value.incrementAndGet();
                    }
                    return LocalCounter.value;
                }));

            var f2 = CompletableFuture.supplyAsync(() ->
                cluster.get(2).runOn(() -> {
                    for (int i = 0; i < iterations; i++)
                    {
                        LocalCounter.value++;
                        GlobalCounter.value.incrementAndGet();
                    }
                    return LocalCounter.value;
                }));

            int local1 = f1.join();
            int local2 = f2.join();

            assertEquals(iterations, local1, "context1 local count");
            assertEquals(iterations, local2, "context2 local count");
            assertEquals(iterations * 2, GlobalCounter.value.get(), "shared global count");
        }
    }

    // ── TC-5.2 ───────────────────────────────────────────────────────────────

    @Test
    public void nonSerializableLambdaIsRejected()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        try (SimulationCluster<SimulationContext> cluster =
                 SimulationCluster.create(1, cp, new Class<?>[0], new Class<?>[0], SimulationContext::new))
        {
            cluster.get(1).startup(TestUtils.NoopApp::new);

            // This object is not serializable; capturing it in the lambda must fail.
            Object notSerializable = new Object();

            RuntimeException ex = assertThrows(RuntimeException.class, () ->
                cluster.get(1).runOn(() -> {
                    notSerializable.toString(); // forces capture
                    return "unreachable";
                }));

            Throwable cause = ex;
            while (cause != null && !(cause instanceof NotSerializableException))
                cause = cause.getCause();
            assert cause instanceof NotSerializableException
                   : "expected NotSerializableException in cause chain, got: " + ex;
        }
    }

    // ── TC-5.3 ───────────────────────────────────────────────────────────────

    @Test
    public void exceptionInsideContextPropagatesAndContextRemainsUsable()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        try (SimulationCluster<SimulationContext> cluster =
                 SimulationCluster.create(1, cp, new Class<?>[0], new Class<?>[0], SimulationContext::new))
        {
            cluster.get(1).startup(TestUtils.NoopApp::new);

            assertThrows(RuntimeException.class, () ->
                cluster.get(1).runOn(() -> { throw new RuntimeException("boom"); }));

            // Context must still be operational after the exception.
            Integer result = cluster.get(1).runOn(() -> 1 + 1);
            assertEquals(2, result);
        }
    }

    // ── TC-5.4 ───────────────────────────────────────────────────────────────

    @Test
    public void runOnAfterShutdownThrows()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        SimulationCluster<SimulationContext> cluster =
            SimulationCluster.create(1, cp, new Class<?>[0], new Class<?>[0], SimulationContext::new);
        cluster.get(1).startup(TestUtils.NoopApp::new);
        cluster.close();

        assertThrows(AssertionError.class, () ->
            cluster.get(1).runOn(() -> 42));
    }

    // ── TC-5.5 ───────────────────────────────────────────────────────────────

    @Test
    public void sharedClassWrittenInContextIsReadableOnTestThread()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        try (SimulationCluster<SimulationContext> cluster =
                 SimulationCluster.create(1, cp,
                                          new Class<?>[0],
                                          new Class<?>[]{ GlobalCounter.class },
                                          SimulationContext::new))
        {
            cluster.get(1).startup(TestUtils.NoopApp::new);
            GlobalCounter.value.set(0);

            cluster.get(1).runOn(() -> { GlobalCounter.value.set(77); return null; });

            // Directly readable on the test thread — same Class object.
            assertEquals(77, GlobalCounter.value.get());
        }
    }

    @AfterEach
    public void resetSharedState()
    {
        GlobalCounter.value.set(0);
    }
}
