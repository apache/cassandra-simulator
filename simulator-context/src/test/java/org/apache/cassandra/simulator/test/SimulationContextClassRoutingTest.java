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

import org.apache.cassandra.simulator.context.*;

import java.io.Serializable;
import java.net.URL;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Guarantee 4: the class routing predicate correctly partitions classes.
 *
 * TC-4.1  Force-isolated class is owned by the instance CL.
 * TC-4.2  Force-isolated class has a distinct loader in each context.
 * TC-4.3  Force-shared class is owned by the same (shared) CL in every context.
 * TC-4.4  Overlap between isolatedClasses[] and sharedClasses[] is detected at construction time.
 * TC-4.5  A class annotated @Isolated but listed in sharedClasses[] is detected at construction time.
 */
public class SimulationContextClassRoutingTest
{
    // ── Fixtures ──────────────────────────────────────────────────────────────

    public static class ForceIsolated implements Serializable {}

    public static class ForceShared   implements Serializable {}

    @Isolated
    public static class AnnotatedIsolated implements Serializable {}

    private SimulationCluster<SimulationContext> cluster;

    @BeforeEach
    public void setup()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        cluster  = SimulationCluster.create(2, cp,
                                            new Class<?>[]{ ForceIsolated.class },
                                            new Class<?>[]{ ForceShared.class },
                                            SimulationContext::new);
        cluster.get(1).startup(TestUtils.NoopApp::new);
        cluster.get(2).startup(TestUtils.NoopApp::new);
    }

    @AfterEach
    public void teardown()
    {
        cluster.close();
    }

    // ── TC-4.1 ───────────────────────────────────────────────────────────────

    @Test
    public void forceIsolatedClassIsInInstanceCL()
    {
        String loaderName = cluster.get(1).runOn(() -> ForceIsolated.class.getClassLoader().toString());

        assertTrue(loaderName.contains("IsolatedClassLoader"),
                   "ForceIsolated must be loaded by IsolatedClassLoader, got: " + loaderName);
    }

    // ── TC-4.2 ───────────────────────────────────────────────────────────────

    @Test
    public void forceIsolatedClassHasDistinctLoaderPerContext()
    {
        String cl1 = cluster.get(1).runOn(() -> ForceIsolated.class.getClassLoader().toString());
        String cl2 = cluster.get(2).runOn(() -> ForceIsolated.class.getClassLoader().toString());

        assertNotEquals(cl1, cl2,
                        "ForceIsolated must have a different loader in each context");
    }

    // ── TC-4.3 ───────────────────────────────────────────────────────────────

    @Test
    public void forceSharedClassHasSameLoaderInAllContexts()
    {
        int hc1 = cluster.get(1).runOn(() -> System.identityHashCode(ForceShared.class));
        int hc2 = cluster.get(2).runOn(() -> System.identityHashCode(ForceShared.class));

        // Same identity hash → same Class object → same classloader.
        assertTrue(hc1 == hc2,
                   "ForceShared must be the same Class object in all contexts");
    }

    // ── TC-4.4 ───────────────────────────────────────────────────────────────

    @Test
    public void overlapBetweenIsolatedAndSharedListsIsRejected()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        AssertionError ex = assertThrows(AssertionError.class, () ->
            SimulationCluster.create(1, cp,
                                     new Class<?>[]{ ForceIsolated.class },
                                     new Class<?>[]{ ForceIsolated.class },  // same class in both lists
                                     SimulationContext::new));

        assertTrue(ex.getMessage().contains(ForceIsolated.class.getName()));
    }

    // ── TC-4.5 ───────────────────────────────────────────────────────────────

    @Test
    public void annotatedIsolatedClassListedInSharedIsRejected()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        assertThrows(AssertionError.class, () ->
            SimulationCluster.create(1, cp,
                                     new Class<?>[0],
                                     new Class<?>[]{ AnnotatedIsolated.class },  // @Isolated in sharedClasses[]
                                     SimulationContext::new));
    }
}
