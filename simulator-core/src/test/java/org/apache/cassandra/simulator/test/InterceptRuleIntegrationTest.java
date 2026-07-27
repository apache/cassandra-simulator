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

public class InterceptRuleIntegrationTest
{
    @BeforeEach
    void reset()
    {
        SharedTestState.reset();
    }

    @Test
    void factoryMethodRuleRedirectsFactoryInvocation()
    {
        try (Simulator simulator = new Simulator(42L, "org/apache/cassandra/simulator/test/"))
        {
            simulator.intercept(ValueFactory.class, RedirectedValue.class);
            simulator.simulate((SerializableRunnable) () ->
                SharedTestState.value1.set(ValueFactory.create(41).value()));
        }

        assertEquals(42, SharedTestState.value1.get());
    }

    @Test
    void constructorRuleRedirectsAllocationAndInitialization()
    {
        try (Simulator simulator = new Simulator(42L, "org/apache/cassandra/simulator/test/"))
        {
            simulator.intercept(OriginalValue.class, RedirectedConstructorValue.class);
            simulator.simulate((SerializableRunnable) () ->
                SharedTestState.value1.set(new OriginalValue(41).value()));
        }

        assertEquals(42, SharedTestState.value1.get());
    }

    public interface ValueFactory
    {
        @Intercept
        static ValueFactory create(int value)
        {
            return new OriginalFactoryValue(value);
        }

        int value();
    }

    public static class OriginalFactoryValue implements ValueFactory
    {
        private final int value;

        public OriginalFactoryValue(int value)
        {
            this.value = value;
        }

        @Override
        public int value()
        {
            return value;
        }
    }

    public static class RedirectedValue implements ValueFactory
    {
        private final int value;

        public RedirectedValue(int value)
        {
            this.value = value;
        }

        @Override
        public int value()
        {
            return value + 1;
        }
    }

    public static class OriginalValue
    {
        private final int value;

        public OriginalValue(int value)
        {
            this.value = value;
        }

        public int value()
        {
            return value;
        }
    }

    public static class RedirectedConstructorValue extends OriginalValue
    {
        public RedirectedConstructorValue(int value)
        {
            super(value);
        }

        @Override
        public int value()
        {
            return super.value() + 1;
        }
    }
}
