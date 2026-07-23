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

import java.io.Serializable;
import java.net.URL;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Guarantee 1: isolated classes are owned by the context's classloader.
 *
 * TC-1.1  Static fields are independent between contexts.
 * TC-1.2  Host and context see different static state for an isolated class.
 * TC-1.3  Objects created inside a context report IsolatedClassLoader as their class's loader.
 * TC-1.4  Each context has a distinct classloader.
 * TC-1.5  The executor thread's CCL matches the instance classloader.
 */
public class SimulationContextClassLoaderOwnershipTest
{
    // ── Fixture ───────────────────────────────────────────────────────────────

    /** Force-isolated counter — each context gets a separate copy with its own static field. */
    @Isolated
    public static class IsolatedCounter implements Serializable
    {
        public static int value = 0;
    }

    private SimulationCluster<SimulationContext> cluster;

    @BeforeEach
    public void setup()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        cluster  = SimulationCluster.create(2, cp,
                                            new Class<?>[]{ IsolatedCounter.class },
                                            new Class<?>[0],
                                            SimulationContext::new);
        cluster.get(1).startup(TestUtils.NoopApp::new);
        cluster.get(2).startup(TestUtils.NoopApp::new);
        IsolatedCounter.value = 0;
    }

    @AfterEach
    public void teardown()
    {
        cluster.close();
    }

    // ── TC-1.1 ───────────────────────────────────────────────────────────────

    @Test
    public void staticFieldsAreIndependent()
    {
        cluster.get(1).runOn(() -> { IsolatedCounter.value = 1; return null; });
        cluster.get(2).runOn(() -> { IsolatedCounter.value = 2; return null; });

        int v1 = cluster.get(1).runOn(() -> IsolatedCounter.value);
        int v2 = cluster.get(2).runOn(() -> IsolatedCounter.value);

        assertEquals(1, v1, "context1 should see its own value");
        assertEquals(2, v2, "context2 should see its own value");
    }

    // ── TC-1.2 ───────────────────────────────────────────────────────────────

    @Test
    public void hostAndContextSeeDifferentStaticState()
    {
        IsolatedCounter.value = 11;

        cluster.get(1).runOn(() -> { IsolatedCounter.value = 21; return null; });
        int v1 = cluster.get(1).runOn(() -> IsolatedCounter.value);
        int v2 = cluster.get(2).runOn(() -> IsolatedCounter.value);

        assertEquals(11, IsolatedCounter.value, "host must keep its own isolated static state");
        assertEquals(21, v1, "context1 must keep its own isolated static state");
        assertEquals(0, v2, "context2 must keep its own isolated static state");
    }

    // ── TC-1.3 ───────────────────────────────────────────────────────────────

    @Test
    public void objectsCreatedInsideContextReportIsolatedClassLoader()
    {
        String loaderName = cluster.get(1).runOn(() ->
            new IsolatedCounter().getClass().getClassLoader().toString()
        );

        assertTrue(loaderName.contains("IsolatedClassLoader"),
                   "class should be loaded by IsolatedClassLoader, got: " + loaderName);
        assertTrue(loaderName.contains("id=1"),
                   "loader should identify context 1, got: " + loaderName);
    }

    // ── TC-1.4 ───────────────────────────────────────────────────────────────

    @Test
    public void eachContextHasDistinctClassLoader()
    {
        String cl1 = cluster.get(1).runOn(() -> IsolatedCounter.class.getClassLoader().toString());
        String cl2 = cluster.get(2).runOn(() -> IsolatedCounter.class.getClassLoader().toString());

        assertNotEquals(cl1, cl2, "contexts should have distinct classloaders");
    }

    // ── TC-1.5 ───────────────────────────────────────────────────────────────

    @Test
    public void executorThreadCCLMatchesIsolatedClassLoader()
    {
        String threadCL  = cluster.get(1).runOn(() -> Thread.currentThread().getContextClassLoader().toString());
        String instanceCL = cluster.get(1).instanceClassLoader().toString();

        assertEquals(instanceCL, threadCL,
                     "executor thread CCL must equal the instance classloader");
    }
}
