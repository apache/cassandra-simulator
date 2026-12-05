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
import org.junit.jupiter.api.Test;

/**
 * Runs synchronized methods that take parameters under the simulator, so their classes are loaded with the
 * MONITORS transformation applied and must pass bytecode verification.
 * The instance and static methods live in separate classes so that each is verified on its own.
 */
public class SynchronizedMethodTest
{
    static class Counter
    {
        private long total;

        synchronized long add(String label, long delta, int times)
        {
            for (int i = 0; i < times; i++)
                total += delta;
            return total + label.length();
        }
    }

    static class Concat
    {
        static synchronized String concat(String prefix, double value, Object suffix)
        {
            return prefix + value + suffix;
        }
    }

    @Test
    void synchronizedInstanceMethodWithParameters()
    {
        try (Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            sim.simulate((SerializableRunnable) () -> {
                long added = new Counter().add("abc", 2L, 3);
                if (added != 9L)
                    throw new AssertionError("unexpected result: " + added);
            });
        }
    }

    @Test
    void synchronizedStaticMethodWithParameters()
    {
        try (Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            sim.simulate((SerializableRunnable) () -> {
                String concatenated = Concat.concat("x", 1.5d, "y");
                if (!concatenated.equals("x1.5y"))
                    throw new AssertionError("unexpected result: " + concatenated);
            });
        }
    }
}
