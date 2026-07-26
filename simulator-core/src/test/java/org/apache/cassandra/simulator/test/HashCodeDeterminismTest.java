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

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class HashCodeDeterminismTest
{
    private static final String RESULT_PROPERTY = HashCodeDeterminismTest.class.getName() + ".result";

    static class HashCodeBase
    {
    }

    static final class HashCodeChild extends HashCodeBase
    {
    }

    @Test
    void inheritedHashCodeIsDeterministicAcrossSimulationRuns()
    {
        String expected = null;
        try
        {
            for (int i = 0; i < 10; i++)
            {
                System.clearProperty(RESULT_PROPERTY);
                Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
                    HashCodeChild instance = new HashCodeChild();
                    int hashCode = instance.hashCode();
                    if (hashCode != instance.hashCode())
                        throw new AssertionError("hashCode changed within one simulation");
                    System.setProperty(RESULT_PROPERTY, Integer.toString(hashCode));
                });

                String actual = System.getProperty(RESULT_PROPERTY);
                assertNotNull(actual, "simulation did not publish its hashCode");
                if (expected == null)
                    expected = actual;
                else
                    assertEquals(expected, actual, "hashCode changed between simulation runs");
            }
        }
        finally
        {
            System.clearProperty(RESULT_PROPERTY);
        }
    }
}
