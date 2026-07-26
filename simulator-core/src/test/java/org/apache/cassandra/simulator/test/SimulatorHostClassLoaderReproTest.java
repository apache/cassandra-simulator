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

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Arrays;

import org.apache.cassandra.simulator.Simulator;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that Simulator rejects construction from a non-system host classloader.
 *
 * Expected behavior: constructing Simulator through a non-system URLClassLoader fails
 * immediately with an IllegalStateException.
 *
 * Failure criterion: invoking Probe.constructSimulator() via a non-system URLClassLoader
 * throws IllegalStateException with a message that mentions the system classloader
 * requirement.
 */
public class SimulatorHostClassLoaderReproTest
{
    @Test
    void simulatorConstructionFromNonSystemLoaderIsRejected() throws Exception
    {
        try (URLClassLoader loader = new ChildFirstURLClassLoader(runtimeClasspath(), ClassLoader.getPlatformClassLoader()))
        {
            Class<?> probeClass = Class.forName(Probe.class.getName(), true, loader);
            Method probeMethod = probeClass.getMethod("constructSimulator");

            // TRIGGER: run Simulator from a non-system host classloader.
            assertNotSame(Probe.class, probeClass, "probe must be loaded through the custom host loader");
            assertSame(loader, probeClass.getClassLoader(), "probe must come from the custom host loader");

            // HARNESS: reflectively invoke a child-loaded helper that constructs Simulator.
            // ORACLE: this must fail fast with IllegalStateException instead of silently accepting
            // an unsupported classloader configuration.
            Throwable failure = invokeAndCapture(probeMethod);
            assertEquals(IllegalStateException.class, failure.getClass());
            assertTrue(failure.getMessage().contains("Simulator must be loaded by the system classloader"),
                       "unexpected message: " + failure.getMessage());
        }
    }

    public static final class Probe
    {
        public static void constructSimulator()
        {
            new Simulator(42L, "org/apache/cassandra/simulator/test/").close();
        }
    }

    private static Throwable invokeAndCapture(Method probeMethod) throws Exception
    {
        try
        {
            probeMethod.invoke(null);
            throw new AssertionError("expected simulator construction to fail");
        }
        catch (InvocationTargetException e)
        {
            return e.getCause();
        }
    }

    private static final class ChildFirstURLClassLoader extends URLClassLoader
    {
        private ChildFirstURLClassLoader(URL[] urls, ClassLoader parent)
        {
            super(urls, parent);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException
        {
            synchronized (getClassLoadingLock(name))
            {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null && shouldLoadChildFirst(name))
                {
                    try
                    {
                        loaded = findClass(name);
                    }
                    catch (ClassNotFoundException ignored)
                    {
                    }
                }
                if (loaded == null)
                    loaded = super.loadClass(name, false);
                if (resolve)
                    resolveClass(loaded);
                return loaded;
            }
        }

        private boolean shouldLoadChildFirst(String name)
        {
            return name.startsWith("org.apache.cassandra.simulator.")
                   || name.startsWith("org.apache.cassandra.simulator_test.");
        }
    }

    private static URL[] runtimeClasspath()
    {
        return Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                     .map(path -> {
                         try
                         {
                             return new File(path).toURI().toURL();
                         }
                         catch (MalformedURLException e)
                         {
                             throw new RuntimeException(e);
                         }
                     })
                     .toArray(URL[]::new);
    }
}
