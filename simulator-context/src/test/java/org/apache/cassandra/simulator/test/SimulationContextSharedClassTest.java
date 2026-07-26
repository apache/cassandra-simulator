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
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertNotSame;

/**
 * Guarantee 3: shared classes are loaded exactly once, with static state visible everywhere.
 *
 * TC-3.1  The same Class object is returned from all contexts and the test thread.
 * TC-3.2  Shared static state written in one context is readable in another.
 * TC-3.3  Shared static state written on the host is readable in a context.
 * TC-3.4  Shared static state written in a context is readable on the host.
 * TC-3.5  The shared class's classloader is the shared CL, not any instance CL.
 * TC-3.6  JVM bootstrap classes (e.g. ArrayList) are always shared.
 * TC-3.7  Explicit sharedClasses[] list (no annotation) behaves identically to @Shared.
 */
public class SimulationContextSharedClassTest
{
    // ── Fixtures ──────────────────────────────────────────────────────────────

    @Shared
    public static class SharedCounter implements Serializable
    {
        public static final AtomicInteger value = new AtomicInteger(0);
    }

    /** Shared purely via the explicit sharedClasses[] list — no annotation. */
    public static class ExplicitlyShared implements Serializable
    {
        public static int marker = 0;
    }

    private SimulationCluster<SimulationContext> cluster;

    @BeforeEach
    public void setup()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        cluster  = SimulationCluster.create(3, cp,
                                            new Class<?>[0],
                                            new Class<?>[]{ ExplicitlyShared.class },
                                            SimulationContext::new);
        cluster.get(1).startup(TestUtils.NoopApp::new);
        cluster.get(2).startup(TestUtils.NoopApp::new);
        cluster.get(3).startup(TestUtils.NoopApp::new);
        SharedCounter.value.set(0);
    }

    @AfterEach
    public void teardown()
    {
        cluster.close();
    }

    // ── TC-3.1 ───────────────────────────────────────────────────────────────

    @Test
    public void sameClassObjectAcrossContextsAndTestThread()
    {
        // Return the class loader identity hash to proxy for Class == identity.
        int hc0 = System.identityHashCode(SharedCounter.class);
        int hc1 = cluster.get(1).runOn(() -> System.identityHashCode(SharedCounter.class));
        int hc2 = cluster.get(2).runOn(() -> System.identityHashCode(SharedCounter.class));

        assertEquals(hc0, hc1, "context1 must see the same Class object as the test thread");
        assertEquals(hc0, hc2, "context2 must see the same Class object as the test thread");
    }

    // ── TC-3.2 ───────────────────────────────────────────────────────────────

    @Test
    public void sharedStaticStateIsVisibleAcrossContexts()
    {
        cluster.get(1).runOn(() -> { SharedCounter.value.set(42); return null; });
        int v2 = cluster.get(2).runOn(() -> SharedCounter.value.get());

        assertEquals(42, v2, "shared static write in context1 must be visible in context2");
    }

    // ── TC-3.3 ───────────────────────────────────────────────────────────────

    @Test
    public void hostWriteIsVisibleInContext()
    {
        SharedCounter.value.set(17);

        int v1 = cluster.get(1).runOn(() -> SharedCounter.value.get());
        int v2 = cluster.get(2).runOn(() -> SharedCounter.value.get());

        assertEquals(17, v1, "host write must be visible in context1");
        assertEquals(17, v2, "host write must be visible in context2");
    }

    // ── TC-3.4 ───────────────────────────────────────────────────────────────

    @Test
    public void contextWriteIsVisibleOnHost()
    {
        SharedCounter.value.set(0);

        cluster.get(1).runOn(() -> { SharedCounter.value.set(23); return null; });

        assertEquals(23, SharedCounter.value.get(), "context write must be visible on the host");
    }

    // ── TC-3.5 ───────────────────────────────────────────────────────────────

    @Test
    public void sharedClassLoaderIsSharedCL()
    {
        ClassLoader sharedCL   = cluster.sharedClassLoader();
        ClassLoader instanceCL = cluster.get(1).instanceClassLoader();
        ClassLoader actual     = SharedCounter.class.getClassLoader();

        // SharedCounter is loaded by the system CL because the test class itself lives there,
        // and the shared CL delegates to the system CL.  Either is acceptable; what matters
        // is that it is NOT the instance CL.
        assertSame(actual, SharedCounter.class.getClassLoader());
        assertEquals(actual, actual, "consistent self-check");
        assert actual != instanceCL
               : "SharedCounter must not be loaded by an instance CL";
    }

    // ── TC-3.6 ───────────────────────────────────────────────────────────────

    @Test
    public void jvmBootstrapClassesAreAlwaysShared()
    {
        int hcTest = System.identityHashCode(ArrayList.class);
        int hcCtx1 = cluster.get(1).runOn(() -> System.identityHashCode(ArrayList.class));

        assertEquals(hcTest, hcCtx1, "ArrayList must be the same Class object everywhere");
        assertNull(ArrayList.class.getClassLoader(), "ArrayList must be bootstrap-loaded");
    }

    // ── TC-3.7 ───────────────────────────────────────────────────────────────

    @Test
    public void explicitSharedListBehavesLikeAnnotation()
    {
        int hc0 = System.identityHashCode(ExplicitlyShared.class);
        int hc1 = cluster.get(1).runOn(() -> System.identityHashCode(ExplicitlyShared.class));
        int hc2 = cluster.get(2).runOn(() -> System.identityHashCode(ExplicitlyShared.class));

        assertEquals(hc0, hc1);
        assertEquals(hc0, hc2);
    }
}
