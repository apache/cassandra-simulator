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

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Shared-vs-isolated classloading policy for IsolatedClassLoader.
 *
 * Precedence:
 * 1. explicit isolated override
 * 2. explicit shared override
 * 3. @Isolated annotation
 * 4. @Shared annotation
 * 5. default shared filter
 * 6. otherwise isolated
 */
public final class ClassLoadingPolicy
{
    public enum Decision { SHARED, ISOLATED }

    private final ClassLoader sharedClassLoader;
    private final Set<String> explicitShared;
    private final Set<String> explicitIsolated;
    private final Predicate<String> defaultShared;
    private ClassLoadingPolicy(ClassLoader sharedClassLoader,
                               Set<String> explicitShared,
                               Set<String> explicitIsolated,
                               Predicate<String> defaultShared)
    {
        this.sharedClassLoader = sharedClassLoader;
        this.explicitShared = explicitShared;
        this.explicitIsolated = explicitIsolated;
        this.defaultShared = defaultShared;
    }

    public Decision decide(String className)
    {
        return computeDecision(className);
    }

    public boolean isShared(String className)
    {
        return decide(className) == Decision.SHARED;
    }

    private Decision computeDecision(String className)
    {
        if (explicitIsolated.contains(className)) return Decision.ISOLATED;
        if (explicitShared.contains(className)) return Decision.SHARED;

        Class<?> maybeShared = tryLoadOnSharedSide(className);
        if (maybeShared != null)
        {
            if (maybeShared.getAnnotation(Isolated.class) != null)
                return Decision.ISOLATED;
            if (maybeShared.getAnnotation(Shared.class) != null)
                return Decision.SHARED;
        }

        return defaultShared.test(className) ? Decision.SHARED : Decision.ISOLATED;
    }

    private Class<?> tryLoadOnSharedSide(String className)
    {
        try
        {
            return Class.forName(className, false, sharedClassLoader);
        }
        catch (ClassNotFoundException | LinkageError e)
        {
            return null;
        }
    }

    public static Builder builder(ClassLoader sharedClassLoader)
    {
        return new Builder(sharedClassLoader);
    }

    public static final class Builder
    {
        private final ClassLoader sharedClassLoader;
        private final Set<String> explicitShared = new LinkedHashSet<>();
        private final Set<String> explicitIsolated = new LinkedHashSet<>();
        private Predicate<String> defaultShared = name -> false;

        private Builder(ClassLoader sharedClassLoader)
        {
            this.sharedClassLoader = sharedClassLoader;
        }

        public Builder withSharedClasses(Set<String> classNames)
        {
            explicitShared.addAll(classNames);
            return this;
        }

        public Builder withIsolatedClasses(Set<String> classNames)
        {
            explicitIsolated.addAll(classNames);
            return this;
        }

        public Builder withDefaultSharedFilter(Predicate<String> defaultShared)
        {
            this.defaultShared = defaultShared;
            return this;
        }

        public ClassLoadingPolicy build()
        {
            Set<String> overlap = new LinkedHashSet<>(explicitShared);
            overlap.retainAll(explicitIsolated);
            if (!overlap.isEmpty())
                throw new IllegalArgumentException("classes appear in both shared and isolated sets: " + overlap);

            return new ClassLoadingPolicy(sharedClassLoader,
                                          Collections.unmodifiableSet(new LinkedHashSet<>(explicitShared)),
                                          Collections.unmodifiableSet(new LinkedHashSet<>(explicitIsolated)),
                                          defaultShared);
        }
    }
}
