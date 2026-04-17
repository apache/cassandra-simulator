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

package org.apache.cassandra.simulator.tests;

import org.apache.cassandra.simulator.context.*;

import java.io.Serializable;
import java.net.URL;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;

/**
 * Guarantee 2: return values from runOn() arrive in the caller's classloader.
 *
 * TC-2.1  Serializable return values are usable on the test thread without ClassCastException.
 * TC-2.2  Return value's classloader is NOT the instance classloader.
 * TC-2.3  Primitives and Strings pass through cleanly.
 * TC-2.4  A shared class returned from runOn() is not re-wrapped — the same Class is visible.
 * TC-2.5  Nested Serializable graphs are fully re-owned by the caller's classloader.
 */
public class SimulationContextReturnTransferTest
{
    // ── Fixtures ──────────────────────────────────────────────────────────────

    @Isolated
    public static class Box implements Serializable
    {
        public final int    value;
        public final Box    inner;

        public Box(int value)               { this.value = value; this.inner = null; }
        public Box(int value, Box inner)    { this.value = value; this.inner = inner; }
    }

    @Shared
    public static class SharedHelper implements Serializable
    {
        public int ping() { return 42; }
    }

    private SimulationCluster<SimulationContext> cluster;

    @BeforeEach
    public void setup()
    {
        URL[] cp = TestUtils.runtimeClasspath();
        cluster  = SimulationCluster.create(1, cp,
                                            new Class<?>[]{ Box.class },
                                            new Class<?>[]{ SharedHelper.class },
                                            SimulationContext::new);
        cluster.get(1).startup(TestUtils.NoopApp::new);
    }

    @AfterEach
    public void teardown()
    {
        cluster.close();
    }

    // ── TC-2.1 ───────────────────────────────────────────────────────────────

    @Test
    public void returnValueIsUsableOnTestThread()
    {
        Box result = cluster.get(1).runOn(() -> new Box(42));

        assertNotNull(result);
        assertEquals(42, result.value);
    }

    // ── TC-2.2 ───────────────────────────────────────────────────────────────

    @Test
    public void returnValueClassLoaderIsNotInstanceClassLoader()
    {
        Box result    = cluster.get(1).runOn(() -> new Box(7));
        ClassLoader instanceCL = cluster.get(1).instanceClassLoader();

        assertNotSame(instanceCL, result.getClass().getClassLoader(),
                      "return value must not still be owned by the instance CL");
    }

    // ── TC-2.3 ───────────────────────────────────────────────────────────────

    @Test
    public void primitivesAndStringsPassThrough()
    {
        String s = cluster.get(1).runOn(() -> "hello");
        Integer i = cluster.get(1).runOn(() -> 3);

        assertEquals("hello", s);
        assertEquals(3, i);
    }

    // ── TC-2.4 ───────────────────────────────────────────────────────────────

    @Test
    public void sharedClassReturnedWithoutClassCastException()
    {
        SharedHelper h = cluster.get(1).runOn(SharedHelper::new);

        // If SharedHelper were isolated this would throw ClassCastException.
        assertEquals(42, h.ping());
    }

    // ── TC-2.5 ───────────────────────────────────────────────────────────────

    @Test
    public void nestedSerializableGraphIsReownedByCallerCL()
    {
        Box outer = cluster.get(1).runOn(() -> new Box(1, new Box(99)));

        assertNotNull(outer.inner);
        assertEquals(outer.getClass().getClassLoader(),
                     outer.inner.getClass().getClassLoader(),
                     "inner and outer Box must be owned by the same (caller) classloader");
    }
}
