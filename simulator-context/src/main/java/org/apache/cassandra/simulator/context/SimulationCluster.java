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

package org.apache.cassandra.simulator.context;

import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Creates and manages a group of {@link SimulationContext} instances.
 *
 * All contexts share one parent classloader for explicitly-shared and default-shared classes.
 * Each context gets its own {@link InstanceClassLoader} for isolated classes.
 * Contexts are numbered 1..n.
 *
 * @param <C> context type
 */
public class SimulationCluster<C extends SimulationContext> implements AutoCloseable
{
    /** Factory for constructing a context given its id, classloader, and thread group. */
    @FunctionalInterface
    public interface ContextFactory<C extends SimulationContext>
    {
        C create(int id, InstanceClassLoader classLoader, ThreadGroup threadGroup);
    }

    private final List<C> contexts;
    private final ClassLoader sharedClassLoader;
    private final ThreadGroup clusterThreadGroup = new ThreadGroup(UUID.randomUUID().toString());

    private SimulationCluster(List<C> contexts, ClassLoader sharedClassLoader)
    {
        this.contexts          = Collections.unmodifiableList(contexts);
        this.sharedClassLoader = sharedClassLoader;
    }

    // ── Factory ───────────────────────────────────────────────────────────────

    /**
     * Creates a cluster of {@code n} isolated contexts.
     *
     * @param n               number of contexts (1-based ids 1..n)
     * @param classpath       URLs available to each instance classloader
     * @param isolatedClasses classes that must be loaded in each instance CL (in addition to @Isolated)
     * @param sharedClasses   classes that must be loaded in the shared CL (in addition to @Shared)
     * @param factory         context constructor
     */
    public static <C extends SimulationContext> SimulationCluster<C> create(int n,
                                                                             URL[] classpath,
                                                                             Class<?>[] isolatedClasses,
                                                                             Class<?>[] sharedClasses,
                                                                             ContextFactory<C> factory)
    {
        assert n >= 1          : "cluster must have at least 1 context";
        assert classpath != null && classpath.length > 0 : "classpath must not be empty";

        validateNoOverlap(isolatedClasses, sharedClasses);

        // Shared CL sits between the system CL and each instance CL.
        ClassLoader sharedClassLoader = new URLClassLoader(classpath, ClassLoader.getSystemClassLoader());

        Set<String> isolatedNames = classNames(isolatedClasses);
        Set<String> sharedNames   = classNames(sharedClasses);

        // Incorporate the default filter so that explicit isolation always wins over
        // package-prefix defaults.  Order of precedence:
        //   1. isolatedClasses[] / @Isolated → never shared
        //   2. sharedClasses[]   / @Shared   → always shared
        //   3. DEFAULT_SHARED_FILTER         → JVM + framework defaults
        //   4. anything else                 → isolated (own copy per context)
        Predicate<String> defaultFilter = InstanceClassLoader.getDefaultSharedFilter();
        Predicate<String> loadShared = name -> {
            if (isolatedNames.contains(name)) return false;
            if (sharedNames.contains(name))   return true;
            return defaultFilter.test(name);
        };

        List<C> mutable = new ArrayList<>();
        ThreadGroup clusterGroup = new ThreadGroup(UUID.randomUUID().toString());

        for (int i = 1; i <= n; i++)
        {
            int id = i;
            ThreadGroup threadGroup = new ThreadGroup(clusterGroup, "context" + id);
            InstanceClassLoader cl  = new InstanceClassLoader(1, id, classpath, sharedClassLoader, loadShared, null);
            mutable.add(factory.create(id, cl, threadGroup));
        }

        SimulationCluster<C> result = new SimulationCluster<>(Collections.unmodifiableList(mutable), sharedClassLoader);

        assert result.contexts.size() == n;
        assert result.contexts.stream()
                              .map(SimulationContext::instanceClassLoader)
                              .distinct()
                              .count() == n
               : "each context must have its own distinct InstanceClassLoader";

        return result;
    }

    // ── Access ────────────────────────────────────────────────────────────────

    /** Returns the context with the given 1-based id. */
    public C get(int id)
    {
        assert id >= 1 && id <= contexts.size()
               : "context id " + id + " out of range [1.." + contexts.size() + "]";
        return contexts.get(id - 1);
    }

    public int size()
    {
        return contexts.size();
    }

    public ClassLoader sharedClassLoader()
    {
        return sharedClassLoader;
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    @Override
    public void close()
    {
        // Shut down in reverse order.
        for (int i = contexts.size() - 1; i >= 0; i--)
        {
            C context = contexts.get(i);
            if (context.state() != SimulationContext.State.STOPPED)
            {
                IsolatedExecutor.waitOn(context.shutdown());
                assert context.state() == SimulationContext.State.STOPPED
                       : "context " + context.id + " did not reach STOPPED after close()";
            }
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static Set<String> classNames(Class<?>[] classes)
    {
        return Arrays.stream(classes).map(Class::getName).collect(Collectors.toSet());
    }

    private static void validateNoOverlap(Class<?>[] isolatedClasses, Class<?>[] sharedClasses)
    {
        Set<String> isolated = classNames(isolatedClasses);
        Set<String> shared   = classNames(sharedClasses);
        Set<String> overlap  = new HashSet<>(isolated);
        overlap.retainAll(shared);
        assert overlap.isEmpty()
               : "classes appear in both isolatedClasses and sharedClasses: " + overlap;

        for (Class<?> c : sharedClasses)
            assert c.getAnnotation(Isolated.class) == null
                   : "class " + c.getName() + " is annotated @Isolated but listed in sharedClasses[]";
    }
}
