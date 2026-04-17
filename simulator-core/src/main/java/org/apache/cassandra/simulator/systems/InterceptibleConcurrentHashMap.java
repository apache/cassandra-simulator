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

package org.apache.cassandra.simulator.systems;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A {@link ConcurrentHashMap} subclass used by the ASM transformer as a drop-in
 * replacement when transforming user code under simulation.
 *
 * <p>The ASM transformer ({@code GlobalMethodTransformer}) rewrites every
 * {@code new ConcurrentHashMap(...)} in instrumented classes to
 * {@code new InterceptibleConcurrentHashMap(...)} so that:
 * <ol>
 *   <li>{@code ThreadLocalRandom} probe calls inside the map are replaced with
 *       deterministic zero-probes (handled at the call-site level by the same
 *       transformer's {@code DETERMINISTIC} flag).</li>
 *   <li>The map instance is tagged as belonging to this simulation run, enabling
 *       future extensions (e.g. recording access patterns, injecting faults).</li>
 * </ol>
 *
 * <p>In the standalone simulator the class is intentionally minimal: it simply
 * delegates to the parent constructors.  The determinism guarantee comes from the
 * ASM rewriting of {@code ThreadLocalRandom.getProbe()} to {@code 0} that happens
 * at the call site (see {@code GlobalMethodTransformer.visitMethodInsn}), not from
 * any override in this class.
 */
@SuppressWarnings("unused")
public class InterceptibleConcurrentHashMap<K, V> extends ConcurrentHashMap<K, V>
{
    public InterceptibleConcurrentHashMap()
    {
        super();
    }

    public InterceptibleConcurrentHashMap(int initialCapacity)
    {
        super(initialCapacity);
    }

    public InterceptibleConcurrentHashMap(int initialCapacity, float loadFactor)
    {
        super(initialCapacity, loadFactor);
    }

    public InterceptibleConcurrentHashMap(int initialCapacity, float loadFactor, int concurrencyLevel)
    {
        super(initialCapacity, loadFactor, concurrencyLevel);
    }

    public InterceptibleConcurrentHashMap(Map<? extends K, ? extends V> m)
    {
        super(m);
    }
}
