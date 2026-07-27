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

import java.io.Serializable;
import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Execution interface for a classloader-isolated context.
 *
 * All {@code sync} and {@code async} methods accept serializable functional types.
 * The callable is serialized on the calling thread, deserialized inside the
 * context's classloader, and executed on the context's thread pool.
 */
@Shared
public interface IIsolatedExecutor
{
    // ── Functional type aliases ──────────────────────────────────────────────

    interface CallableNoExcept<V>                                                                                  extends Callable<V>, Serializable { V call(); }
    interface SerializableRunnable                                                                                 extends Runnable, Serializable {}
    interface SerializableCallable<V>                                                                             extends Callable<V>, Serializable {}
    interface SerializableSupplier<V>                                                                             extends Supplier<V>, Serializable {}
    interface SerializableConsumer<I>                                                                             extends Consumer<I>, Serializable {}
    interface SerializableBiConsumer<I1, I2>                                                                      extends BiConsumer<I1, I2>, Serializable {}
    interface SerializableFunction<I, O>                                                                          extends Function<I, O>, Serializable {}
    interface SerializableBiFunction<I1, I2, O>                                                                   extends BiFunction<I1, I2, O>, Serializable {}
    interface TriConsumer<I1, I2, I3>                                                                             { void accept(I1 i1, I2 i2, I3 i3); }
    interface SerializableTriConsumer<I1, I2, I3>                                                                 extends TriConsumer<I1, I2, I3>, Serializable {}
    interface TriFunction<I1, I2, I3, O>                                                                          { O apply(I1 i1, I2 i2, I3 i3); }
    interface SerializableTriFunction<I1, I2, I3, O>                                                             extends TriFunction<I1, I2, I3, O>, Serializable {}
    interface QuadFunction<I1, I2, I3, I4, O>                                                                     { O apply(I1 i1, I2 i2, I3 i3, I4 i4); }
    interface SerializableQuadFunction<I1, I2, I3, I4, O>                                                        extends QuadFunction<I1, I2, I3, I4, O>, Serializable {}
    interface QuintFunction<I1, I2, I3, I4, I5, O>                                                               { O apply(I1 i1, I2 i2, I3 i3, I4 i4, I5 i5); }
    interface SerializableQuintFunction<I1, I2, I3, I4, I5, O>                                                   extends QuintFunction<I1, I2, I3, I4, I5, O>, Serializable {}

    /** Wraps a value that can be dynamically cast; used by the transfer mechanism. */
    interface DynamicFunction<T> { <R extends T> R apply(R in); }
    interface SerializableDynamicFunction<T>                                                                      extends DynamicFunction<T>, Serializable {}

    interface UncheckedSerializableRunnable extends SerializableRunnable {
        default void run()
        {
            try
            {
                runThrowing();
            }
            catch (Throwable e)
            {
                throw new RuntimeException(e);
            }
        }

        void runThrowing() throws Throwable;
    }

    interface UncheckedRunnable extends Runnable {
        default void run()
        {
            try
            {
                runThrowing();
            }
            catch (Throwable e)
            {
                throw new RuntimeException(e);
            }
        }

        void runThrowing() throws Throwable;
    }
    // ── Execution ────────────────────────────────────────────────────────────

    <O> Supplier<Future<O>>        supplyAsync(SerializableSupplier<O> call);
    <O> Supplier<O>                supplySync(SerializableSupplier<O> call);

    <O> CallableNoExcept<Future<O>> async(CallableNoExcept<O> call);
    <O> CallableNoExcept<O>         sync(CallableNoExcept<O> call);

    CallableNoExcept<Future<?>> async(Runnable run);
    Runnable                    sync(Runnable run);

    <I>      Function<I, Future<?>>       async(Consumer<I> consumer);
    <I>      Consumer<I>                  sync(Consumer<I> consumer);

    <I1, I2> BiFunction<I1, I2, Future<?>> async(BiConsumer<I1, I2> consumer);
    <I1, I2> BiConsumer<I1, I2>            sync(BiConsumer<I1, I2> consumer);

    <I1, I2, I3> TriFunction<I1, I2, I3, Future<?>> async(TriConsumer<I1, I2, I3> consumer);
    <I1, I2, I3> TriConsumer<I1, I2, I3>             sync(TriConsumer<I1, I2, I3> consumer);

    <I, O>       Function<I, Future<O>>        async(Function<I, O> f);
    <I, O>       Function<I, O>                sync(Function<I, O> f);

    <I1, I2, O>  BiFunction<I1, I2, Future<O>> async(BiFunction<I1, I2, O> f);
    <I1, I2, O>  BiFunction<I1, I2, O>         sync(BiFunction<I1, I2, O> f);

    <I1, I2, I3, O>         TriFunction<I1, I2, I3, Future<O>>          async(TriFunction<I1, I2, I3, O> f);
    <I1, I2, I3, O>         TriFunction<I1, I2, I3, O>                  sync(TriFunction<I1, I2, I3, O> f);

    <I1, I2, I3, I4, O>     QuadFunction<I1, I2, I3, I4, Future<O>>     async(QuadFunction<I1, I2, I3, I4, O> f);
    <I1, I2, I3, I4, O>     QuadFunction<I1, I2, I3, I4, O>             sync(QuadFunction<I1, I2, I3, I4, O> f);

    <I1, I2, I3, I4, I5, O> QuintFunction<I1, I2, I3, I4, I5, Future<O>> async(QuintFunction<I1, I2, I3, I4, I5, O> f);
    <I1, I2, I3, I4, I5, O> QuintFunction<I1, I2, I3, I4, I5, O>         sync(QuintFunction<I1, I2, I3, I4, I5, O> f);

    Executor executor();

    /** Transfers {@code in} into this context's classloader via serialization round-trip. */
    <T extends Serializable> T transfer(T in);

    Future<Void> shutdown();

    IIsolatedExecutor with(ExecutorService executor);
}
