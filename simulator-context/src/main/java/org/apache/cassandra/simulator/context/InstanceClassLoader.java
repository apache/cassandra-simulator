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

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.function.Predicate;

/**
 * Per-context classloader that isolates application classes from other contexts and from
 * the host JVM.
 *
 * Application classes are loaded independently from {@code urls} and passed through the
 * ASM transformer, giving each context its own copy with independent static state and
 * rewritten call sites.
 *
 * JDK classes, the simulator framework ({@code org.apache.cassandra.simulator.context.*}),
 * and logging classes are excluded: they are delegated to {@code sharedClassLoader} and
 * reach the JVM unmodified, so every context and the host thread share a single
 * {@code Class} object for them.
 *
 * {@link #getDefaultSharedFilter()} enumerates the packages that are always shared.
 */
public class InstanceClassLoader extends URLClassLoader
{
    /** Generation counter — incremented on context restart so restarted contexts get a fresh loader. */
    public final int generation;

    /** 1-based context identifier. */
    public final int id;

    private final ClassLoader sharedClassLoader;
    private final Predicate<String> loadShared;
    private final IClassTransformer transformer;

    // Packages that are always loaded from the shared/bootstrap classloader.
    private static final Predicate<String> DEFAULT_SHARED_FILTER = name ->
        name.startsWith("java.")
        || name.startsWith("javax.")
        || name.startsWith("jdk.")
        || name.startsWith("sun.")
        || name.startsWith("com.sun.")
        || name.startsWith("org.xml.")
        || name.startsWith("org.w3c.")
        // simulator framework classes must be shared so cross-CL method calls work
        || name.startsWith("org.apache.cassandra.simulator.context.")
        // logging is shared so output goes to one place
        || name.startsWith("org.slf4j.")
        || name.startsWith("ch.qos.logback.");

    public InstanceClassLoader(int generation, int id, URL[] urls,
                               ClassLoader sharedClassLoader,
                               Predicate<String> loadShared,
                               IClassTransformer transformer)
    {
        super(urls, null /* no parent — we route explicitly */);

        assert urls != null && urls.length > 0 : "InstanceClassLoader for context " + id + " has empty classpath";
        assert sharedClassLoader != null        : "sharedClassLoader must not be null";
        assert generation >= 0                  : "generation must be non-negative, got " + generation;
        assert id >= 1                          : "context id must be 1-based, got " + id;

        this.generation       = generation;
        this.id               = id;
        this.sharedClassLoader = sharedClassLoader;
        this.loadShared       = loadShared;
        this.transformer      = transformer;
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException
    {
        synchronized (getClassLoadingLock(name))
        {
            Class<?> cached = findLoadedClass(name);
            if (cached != null)
                return cached;

            // Delegate to the shared classloader when the predicate says so.
            // The predicate already incorporates DEFAULT_SHARED_FILTER; explicit
            // isolation always takes priority over package-prefix defaults.
            if (loadShared.test(name))
            {
                Class<?> c = sharedClassLoader.loadClass(name);
                assert isSharedOrBootstrap(c)
                       : "class '" + name + "' routed to shared CL but loaded by " + c.getClassLoader();
                return c;
            }

            // Load from our own URLs, applying optional bytecode transformation.
            Class<?> c = findAndDefine(name);
            assert c.getClassLoader() == this
                   : "class '" + name + "' routed to instance CL but loaded by " + c.getClassLoader();

            if (resolve)
                resolveClass(c);
            return c;
        }
    }

    private Class<?> findAndDefine(String name) throws ClassNotFoundException
    {
        if (transformer == null)
            return super.findClass(name);

        String resourceName = name.replace('.', '/') + ".class";
        URL resource = findResource(resourceName);
        if (resource == null)
            throw new ClassNotFoundException(name);

        try (InputStream in = resource.openStream())
        {
            byte[] bytes = in.readAllBytes();
            byte[] transformed = transformer.transform(name, bytes);
            if (transformed == null)
                transformed = bytes;
            return defineClass(name, transformed, 0, transformed.length);
        }
        catch (IOException e)
        {
            throw new ClassNotFoundException(name, e);
        }
    }

    /** Returns true if {@code c} was loaded by the shared or a bootstrap/platform classloader. */
    private boolean isSharedOrBootstrap(Class<?> c)
    {
        ClassLoader cl = c.getClassLoader();
        return cl == null                                    // bootstrap
               || cl == ClassLoader.getPlatformClassLoader()
               || cl == ClassLoader.getSystemClassLoader()
               || cl == sharedClassLoader;
    }

    /**
     * Returns the predicate that is always applied before the caller-supplied one.
     * Covers JVM internals and the simulator framework itself.
     */
    public static Predicate<String> getDefaultSharedFilter()
    {
        return DEFAULT_SHARED_FILTER;
    }

    @Override
    public String toString()
    {
        return "InstanceClassLoader{id=" + id + ", generation=" + generation + "}";
    }
}
