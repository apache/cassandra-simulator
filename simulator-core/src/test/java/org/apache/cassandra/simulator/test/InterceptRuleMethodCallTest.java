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

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.testutils.SharedTestState;
import org.apache.cassandra.simulator.utils.Intercept;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class InterceptRuleMethodCallTest
{
    @BeforeEach
    void reset()
    {
        SharedTestState.reset();
    }

    @Test
    void redirectsInstanceMethodAndPassesOriginalReceiver()
    {
        try (Simulator simulator = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            simulator.interceptMethods(Source.class, Redirects.class);
            simulator.simulate((SerializableRunnable) () -> {
                Source source = new Source(37);
                SharedTestState.value1.set(source.add(5));
            });
        }

        assertEquals(37, SharedTestState.value2.get(), "redirect did not receive the source receiver");
        assertEquals(42, SharedTestState.value1.get(), "redirect result was not returned to the caller");
        assertEquals(1, SharedTestState.eventCount.get(), "source method ran instead of the redirect");
    }

    @Test
    void rejectsNonStaticRedirect()
    {
        try (Simulator simulator = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            assertThrows(IllegalArgumentException.class,
                         () -> simulator.interceptMethods(Source.class, InvalidRedirect.class));
        }
    }

    public static class Source
    {
        private final int base;

        public Source(int base)
        {
            this.base = base;
        }

        public int add(int value)
        {
            SharedTestState.eventCount.set(-100);
            return -100;
        }
    }

    public static class Redirects
    {
        @Intercept
        public static int add(Object receiver, int value)
        {
            Source source = (Source) receiver;
            SharedTestState.value2.set(source.base);
            SharedTestState.eventCount.incrementAndGet();
            return source.base + value;
        }
    }

    public static class InvalidRedirect
    {
        @Intercept
        public int add(Source receiver, int value)
        {
            return receiver.base + value;
        }
    }
}
