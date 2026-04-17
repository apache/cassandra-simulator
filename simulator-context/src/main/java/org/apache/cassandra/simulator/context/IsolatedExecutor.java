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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.io.Serializable;
import java.net.URLClassLoader;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.SECONDS;

public class IsolatedExecutor implements IIsolatedExecutor
{
    final ExecutorService isolatedExecutor;
    private final String name;
    final ClassLoader classLoader;
    private final DynamicFunction<Serializable> transfer;
    private final ShutdownExecutor shutdownExecutor;

    public static final ShutdownExecutor DEFAULT_SHUTDOWN_EXECUTOR = (name, classLoader, shuttingDown, onTermination) -> {
        /* Use a core pool size of zero so the thread terminates as soon as possible
         ** once the context classloader is no longer needed.
         */
        ThreadFactory threadFactory = r -> {
            Thread t = new Thread(r, name + "_shutdown");
            t.setDaemon(true);
            return t;
        };

        ExecutorService shutdownExecutor = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 0, SECONDS,
                                                                  new LinkedBlockingQueue<>(), threadFactory);
        return shutdownExecutor.submit(() -> {
            try
            {
                shuttingDown.awaitTermination(60, TimeUnit.SECONDS);
                return onTermination.call();
            }
            finally
            {
                shutdownExecutor.shutdownNow();
            }
        });
    };

    public IsolatedExecutor(String name, ClassLoader classLoader, ExecutorService executorService)
    {
        this(name, classLoader, executorService, DEFAULT_SHUTDOWN_EXECUTOR);
    }

    IsolatedExecutor(String name, ClassLoader classLoader, ExecutorService executorService, ShutdownExecutor shutdownExecutor)
    {
        this.name             = name;
        this.isolatedExecutor = executorService;
        this.classLoader      = classLoader;
        this.transfer         = transferTo(classLoader);
        this.shutdownExecutor = shutdownExecutor;
    }

    protected IsolatedExecutor(IsolatedExecutor from, ExecutorService executor)
    {
        this.name             = from.name;
        this.isolatedExecutor = executor;
        this.classLoader      = from.classLoader;
        this.transfer         = from.transfer;
        this.shutdownExecutor = from.shutdownExecutor;
    }

    public IIsolatedExecutor with(ExecutorService executor)
    {
        return new IsolatedExecutor(this, executor);
    }

    public Future<Void> shutdown()
    {
        isolatedExecutor.shutdown();
        return shutdownExecutor.shutdown(name, classLoader, isolatedExecutor, () -> {
            // Close the classloader after the executor has drained so any
            // error-handling code that loads extra classes still works.
            ((URLClassLoader) classLoader).close();
            return null;
        });
    }

    public <O> Supplier<Future<O>>        supplyAsync(SerializableSupplier<O> call) { return () -> isolatedExecutor.submit(call::get); }
    public <O> Supplier<O>                supplySync(SerializableSupplier<O> call)  { return () -> waitOn(supplyAsync(call).get()); }

    public <O> CallableNoExcept<Future<O>> async(CallableNoExcept<O> call) { return () -> isolatedExecutor.submit(call); }
    public <O> CallableNoExcept<O>         sync(CallableNoExcept<O> call)  { return () -> waitOn(async(call).call()); }

    public CallableNoExcept<Future<?>> async(Runnable run) { return () -> isolatedExecutor.submit(run); }
    public Runnable                    sync(Runnable run)  { return () -> waitOn(async(run).call()); }

    public <I>      Function<I, Future<?>>        async(Consumer<I> consumer)             { return (a)       -> isolatedExecutor.submit(() -> consumer.accept(a)); }
    public <I>      Consumer<I>                   sync(Consumer<I> consumer)              { return (a)       -> waitOn(async(consumer).apply(a)); }

    public <I1, I2> BiFunction<I1, I2, Future<?>> async(BiConsumer<I1, I2> consumer)     { return (a, b)    -> isolatedExecutor.submit(() -> consumer.accept(a, b)); }
    public <I1, I2> BiConsumer<I1, I2>            sync(BiConsumer<I1, I2> consumer)      { return (a, b)    -> waitOn(async(consumer).apply(a, b)); }

    public <I1, I2, I3> TriFunction<I1, I2, I3, Future<?>> async(TriConsumer<I1, I2, I3> consumer) { return (a, b, c) -> isolatedExecutor.submit(() -> consumer.accept(a, b, c)); }
    public <I1, I2, I3> TriConsumer<I1, I2, I3>            sync(TriConsumer<I1, I2, I3> consumer)  { return (a, b, c) -> waitOn(async(consumer).apply(a, b, c)); }

    public <I, O>      Function<I, Future<O>>          async(Function<I, O> f)             { return (a)       -> isolatedExecutor.submit(() -> f.apply(a)); }
    public <I, O>      Function<I, O>                  sync(Function<I, O> f)              { return (a)       -> waitOn(async(f).apply(a)); }

    public <I1, I2, O> BiFunction<I1, I2, Future<O>>   async(BiFunction<I1, I2, O> f)     { return (a, b)    -> isolatedExecutor.submit(() -> f.apply(a, b)); }
    public <I1, I2, O> BiFunction<I1, I2, O>           sync(BiFunction<I1, I2, O> f)      { return (a, b)    -> waitOn(async(f).apply(a, b)); }

    public <I1, I2, I3, O>         TriFunction<I1, I2, I3, Future<O>>          async(TriFunction<I1, I2, I3, O> f)             { return (a, b, c)    -> isolatedExecutor.submit(() -> f.apply(a, b, c)); }
    public <I1, I2, I3, O>         TriFunction<I1, I2, I3, O>                  sync(TriFunction<I1, I2, I3, O> f)              { return (a, b, c)    -> waitOn(async(f).apply(a, b, c)); }

    public <I1, I2, I3, I4, O>     QuadFunction<I1, I2, I3, I4, Future<O>>     async(QuadFunction<I1, I2, I3, I4, O> f)        { return (a, b, c, d)    -> isolatedExecutor.submit(() -> f.apply(a, b, c, d)); }
    public <I1, I2, I3, I4, O>     QuadFunction<I1, I2, I3, I4, O>             sync(QuadFunction<I1, I2, I3, I4, O> f)         { return (a, b, c, d)    -> waitOn(async(f).apply(a, b, c, d)); }

    public <I1, I2, I3, I4, I5, O> QuintFunction<I1, I2, I3, I4, I5, Future<O>> async(QuintFunction<I1, I2, I3, I4, I5, O> f) { return (a, b, c, d, e) -> isolatedExecutor.submit(() -> f.apply(a, b, c, d, e)); }
    public <I1, I2, I3, I4, I5, O> QuintFunction<I1, I2, I3, I4, I5, O>         sync(QuintFunction<I1, I2, I3, I4, I5, O> f)  { return (a, b, c, d, e) -> waitOn(async(f).apply(a, b, c, d, e)); }

    public Executor executor()
    {
        return isolatedExecutor;
    }

    public <T extends Serializable> T transfer(T in)
    {
        return transfer.apply(in);
    }

    // ── Cross-classloader transfer ────────────────────────────────────────────

    /**
     * Returns a function that serializes an object and deserializes it using {@code classLoader},
     * so the resulting object's class is owned by that classloader.
     *
     * This is the primary mechanism for crossing classloader boundaries.  A custom
     * {@link ObjectInputStream} is used to ensure classes are resolved via the target
     * classloader rather than whichever loader happens to be on the call stack.
     */
    public static DynamicFunction<Serializable> transferTo(ClassLoader classLoader)
    {
        return new DynamicFunction<Serializable>()
        {
            @SuppressWarnings("unchecked")
            public <T extends Serializable> T apply(T in)
            {
                byte[] bytes = serializeOneObject(in);
                return (T) deserializeOneObjectWithClassLoader(bytes, classLoader);
            }
        };
    }

    public static <T extends Serializable> T transferAdhoc(T object, ClassLoader classLoader)
    {
        byte[] bytes = serializeOneObject(object);
        Object result = deserializeOneObjectWithClassLoader(bytes, classLoader);
        if (result.getClass().getClassLoader() != classLoader && !isJvmClass(result.getClass()))
            throw new IllegalStateException(result + " from wrong classloader: "
                                            + result.getClass().getClassLoader() + ", expected " + classLoader);
        return (T) result;
    }

    /**
     * Deserializes {@code bytes} resolving classes via {@code classLoader}.
     * The resulting object's class is owned by {@code classLoader}.
     */
    public static Object deserializeOneObjectWithClassLoader(byte[] bytes, ClassLoader classLoader)
    {
        assert bytes != null && bytes.length > 0 : "cannot deserialize empty byte array";

        try (ByteArrayInputStream bais = new ByteArrayInputStream(bytes))
        {
            ObjectInputStream ois = new ObjectInputStream(bais)
            {
                @Override
                protected Class<?> resolveClass(ObjectStreamClass desc) throws IOException, ClassNotFoundException
                {
                    try
                    {
                        return classLoader.loadClass(desc.getName());
                    }
                    catch (ClassNotFoundException e)
                    {
                        return super.resolveClass(desc);
                    }
                }
            };
            Object result = ois.readObject();

            assert result == null
                   || isJvmClass(result.getClass())
                   || result.getClass().getClassLoader() == classLoader
                   : "deserialized object '" + result.getClass().getName()
                     + "' loaded by " + result.getClass().getClassLoader()
                     + " but expected " + classLoader;

            return result;
        }
        catch (IOException | ClassNotFoundException e)
        {
            throw new RuntimeException(e);
        }
    }

    /**
     * Deserializes {@code bytes} using the calling thread's context classloader.
     * Used to decode a return value that was serialized inside an instance CL.
     */
    public static Object deserializeOneObjectOnCallerCL(byte[] bytes)
    {
        assert bytes != null && bytes.length > 0 : "cannot deserialize empty byte array";

        ClassLoader ccl = Thread.currentThread().getContextClassLoader();
        return deserializeOneObjectWithClassLoader(bytes, ccl != null ? ccl : ClassLoader.getSystemClassLoader());
    }

    public static byte[] serializeOneObject(Object object)
    {
        // null is a valid return value; ObjectOutputStream handles it correctly.
        assert object == null || object instanceof Serializable
               : "object crossing classloader boundary must be Serializable: "
                 + (object != null ? object.getClass() : "null");

        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(baos))
        {
            oos.writeObject(object);
            oos.close();
            return baos.toByteArray();
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    public static <T> T waitOn(Future<T> f)
    {
        try
        {
            return f.get();
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        catch (ExecutionException e)
        {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) throw (RuntimeException) cause;
            if (cause instanceof Error)             throw (Error)           cause;
            throw new RuntimeException(cause);
        }
    }

    /** Returns true for classes loaded by the bootstrap, platform, or system classloader. */
    static boolean isJvmClass(Class<?> c)
    {
        ClassLoader cl = c.getClassLoader();
        return cl == null
               || cl == ClassLoader.getPlatformClassLoader()
               || cl == ClassLoader.getSystemClassLoader();
    }
}
