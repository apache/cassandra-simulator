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

import java.io.Serializable;
import java.lang.Thread.UncaughtExceptionHandler;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.simulator.context.IIsolatedExecutor;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableBiFunction;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableCallable;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableQuadFunction;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableSupplier;
import org.apache.cassandra.simulator.context.IsolatedExecutor;
import org.apache.cassandra.simulator.systems.InterceptibleThreadFactory.ConcreteInterceptibleThreadFactory;
import org.apache.cassandra.simulator.systems.InterceptibleThreadFactory.PlainThreadFactory;
import org.apache.cassandra.simulator.systems.InterceptingExecutor.DiscardingSequentialExecutor;
import org.apache.cassandra.simulator.systems.InterceptingExecutor.InterceptingLocalAwareSequentialExecutor;
import org.apache.cassandra.simulator.systems.InterceptingExecutor.InterceptingPooledExecutor;
import org.apache.cassandra.simulator.systems.InterceptingExecutor.InterceptingPooledLocalAwareExecutor;
import org.apache.cassandra.simulator.systems.InterceptingExecutor.InterceptingSequentialExecutor;
import org.apache.cassandra.simulator.systems.InterceptorOfExecution.InterceptExecution;
import org.apache.cassandra.simulator.systems.SimulatedTime.LocalTime;
import org.apache.cassandra.simulator.utils.Closeable;
import org.apache.cassandra.simulator.utils.concurrent.Condition;
import org.apache.cassandra.simulator.utils.UncheckedInterruptedException;

import io.netty.util.concurrent.FastThreadLocal;

import static org.apache.cassandra.simulator.systems.SimulatedAction.Kind.INFINITE_LOOP;
import static org.apache.cassandra.simulator.systems.SimulatedAction.Kind.SCHEDULED_DAEMON;
import static org.apache.cassandra.simulator.systems.SimulatedAction.Kind.THREAD;
import static org.apache.cassandra.simulator.utils.concurrent.Condition.newOneTimeCondition;

public class InterceptingExecutorFactory implements Closeable
{
    // Enums previously in ExecutorFactory
    public enum SimulatorSemantics { NORMAL, DISCARD }
    public enum SimulatorThreadTag { JOB, DAEMON, INFINITE_LOOP }
    public enum SystemThreadTag    { DAEMON, NON_DAEMON }

    // ---------------------------------------------------------------------------
    // Inlined from deleted org.apache.cassandra.concurrent.Interruptible
    // ---------------------------------------------------------------------------

    public interface Interruptible extends Shutdownable
    {
        enum State { NORMAL, INTERRUPTED, SHUTTING_DOWN }

        class TerminateException extends InterruptedException {}

        interface Task
        {
            void run(State state) throws InterruptedException;

            static Task from(SimpleTask simpleTask)
            {
                return state -> { if (state == State.NORMAL) simpleTask.run(); };
            }
        }

        interface SimpleTask
        {
            void run() throws InterruptedException;
        }

        void interrupt();
    }

    // ---------------------------------------------------------------------------
    // Inlined from deleted org.apache.cassandra.concurrent.Shutdownable
    // ---------------------------------------------------------------------------

    public interface Shutdownable
    {
        void shutdown();
        default void shutdownGracefully() { shutdown(); }
    }

    // ---------------------------------------------------------------------------
    // Inlined from deleted org.apache.cassandra.concurrent.InfiniteLoopExecutor
    // ---------------------------------------------------------------------------

    public static class InfiniteLoopExecutor implements Interruptible
    {
        public enum InternalState { SHUTTING_DOWN_NOW, TERMINATED }
        public enum SimulatorSafe  { SAFE, UNSAFE }
        public enum Interrupts     { SYNCHRONIZED, UNSYNCHRONIZED }

        private static final AtomicReferenceFieldUpdater<InfiniteLoopExecutor, Object> stateUpdater =
                AtomicReferenceFieldUpdater.newUpdater(InfiniteLoopExecutor.class, Object.class, "state");

        private final Thread thread;
        private final Interruptible.Task task;
        private volatile Object state = Interruptible.State.NORMAL;
        private final Consumer<Thread> interruptHandler;
        private final Condition isTerminated = newOneTimeCondition();

        public InfiniteLoopExecutor(BiFunction<String, Runnable, Thread> threadStarter, String name, Interruptible.Task task, Interrupts interrupts)
        {
            this.task = task;
            this.thread = threadStarter.apply(name, this::loop);
            this.interruptHandler = interrupts == Interrupts.SYNCHRONIZED ? interruptHandler(task) : Thread::interrupt;
        }

        private static Consumer<Thread> interruptHandler(final Object monitor)
        {
            return thread -> { synchronized (monitor) { thread.interrupt(); } };
        }

        private void loop()
        {
            boolean interrupted = false;
            try
            {
                while (true)
                {
                    try
                    {
                        Object cur = state;
                        if (cur == InternalState.SHUTTING_DOWN_NOW) break;
                        interrupted |= Thread.interrupted();
                        if (cur == Interruptible.State.NORMAL && interrupted) cur = Interruptible.State.INTERRUPTED;
                        task.run((Interruptible.State) cur);
                        interrupted = false;
                        if (cur == Interruptible.State.SHUTTING_DOWN) break;
                    }
                    catch (Interruptible.TerminateException ignore) { break; }
                    catch (UncheckedInterruptedException | InterruptedException ignore) { interrupted = true; }
                    catch (Throwable t) {}
                }
            }
            finally
            {
                state = InternalState.TERMINATED;
                isTerminated.signal();
            }
        }

        public void interrupt() { interruptHandler.accept(thread); }

        public void shutdown()
        {
            stateUpdater.updateAndGet(this, cur ->
                    cur != InternalState.TERMINATED && cur != InternalState.SHUTTING_DOWN_NOW ? InternalState.SHUTTING_DOWN_NOW : cur);
            interrupt();
        }
    }

    // ---------------------------------------------------------------------------
    // Simple builder - replaces the deleted ExecutorBuilder/ExecutorBuilderFactory
    // ---------------------------------------------------------------------------

    class SimpleExecutorBuilder<E extends ExecutorService>
    {
        ThreadGroup threadGroup;
        UncaughtExceptionHandler uncaughtExceptionHandler;

        final String name;
        final SerializableBiFunction<InterceptorOfExecution, ThreadFactory, E> factory;

        SimpleExecutorBuilder(String name, SerializableBiFunction<InterceptorOfExecution, ThreadFactory, E> factory)
        {
            this.factory = factory;
            this.name = name;
        }

        public SimpleExecutorBuilder<E> withUncaughtExceptionHandler(UncaughtExceptionHandler uncaughtExceptionHandler)
        {
            this.uncaughtExceptionHandler = uncaughtExceptionHandler;
            return this;
        }

        public SimpleExecutorBuilder<E> withThreadGroup(ThreadGroup threadGroup)
        {
            this.threadGroup = threadGroup;
            return this;
        }

        public E build()
        {
            return transferToInstance.apply(factory).apply(simulatedExecution, factory(name, null, threadGroup, uncaughtExceptionHandler));
        }
    }

    // ---------------------------------------------------------------------------
    // Fields
    // ---------------------------------------------------------------------------

    final SimulatedExecution simulatedExecution;
    final InterceptorOfGlobalMethods interceptorOfGlobalMethods;
    final ClassLoader classLoader;
    final ThreadGroup threadGroup;
    final IIsolatedExecutor.DynamicFunction<Serializable> transferToInstance;
    final Supplier<Long> idSupplier;
    volatile boolean isClosed;

    InterceptingExecutorFactory(SimulatedExecution simulatedExecution, InterceptorOfGlobalMethods interceptorOfGlobalMethods, ClassLoader classLoader, ThreadGroup threadGroup, Supplier<Long> idSupplier)
    {
        this.simulatedExecution = simulatedExecution;
        this.interceptorOfGlobalMethods = interceptorOfGlobalMethods;
        this.classLoader = classLoader;
        this.threadGroup = threadGroup;
        this.transferToInstance = IsolatedExecutor.transferTo(classLoader);
        this.idSupplier = idSupplier;
    }

    public InterceptibleThreadFactory factory(String name)
    {
        return factory(name, null);
    }

    InterceptibleThreadFactory factory(String name, Object extraInfo)
    {
        return factory(name, extraInfo, threadGroup);
    }

    InterceptibleThreadFactory factory(String name, Object extraInfo, ThreadGroup threadGroup)
    {
        return factory(name, extraInfo, threadGroup, null);
    }

    InterceptibleThreadFactory factory(String name, Object extraInfo, ThreadGroup threadGroup, UncaughtExceptionHandler uncaughtExceptionHandler)
    {
        return factory(name, extraInfo, threadGroup, uncaughtExceptionHandler, ConcreteInterceptibleThreadFactory::new);
    }

    ThreadFactory plainFactory(String name, Object extraInfo, ThreadGroup threadGroup, UncaughtExceptionHandler uncaughtExceptionHandler)
    {
        return factory(name, extraInfo, threadGroup, uncaughtExceptionHandler, PlainThreadFactory::new);
    }

    <F extends ThreadFactory> F factory(String name, Object extraInfo, ThreadGroup threadGroup, UncaughtExceptionHandler uncaughtExceptionHandler, InterceptibleThreadFactory.MetaFactory<F> factory)
    {
        if (uncaughtExceptionHandler == null)
            uncaughtExceptionHandler = transferToInstance.apply((SerializableSupplier<UncaughtExceptionHandler>)() -> InterceptorOfGlobalMethods.Global::uncaughtException).get();

        if (threadGroup == null) threadGroup = this.threadGroup;
        else if (!this.threadGroup.parentOf(threadGroup)) throw new IllegalArgumentException();
        Runnable onTermination = transferToInstance.apply((SerializableRunnable)FastThreadLocal::removeAll);
        LocalTime time;
        try { time = transferToInstance.apply((SerializableCallable<LocalTime>) SimulatedTime.Global::current).call(); }
        catch (Exception e) { throw new RuntimeException(e); }
        return factory.create(name, Thread.NORM_PRIORITY, classLoader, uncaughtExceptionHandler, threadGroup, onTermination, time, this, extraInfo, idSupplier);
    }

    public SimpleExecutorBuilder<? extends ScheduledExecutorService> configureSequential(String name)
    {
        return new SimpleExecutorBuilder<>(name, (interceptSupplier, threadFactory) -> new InterceptingSequentialExecutor(interceptSupplier, threadFactory, new TaskFactory.Standard()));
    }

    public SimpleExecutorBuilder<? extends ExecutorService> configurePooled(String name, int threads)
    {
        return new SimpleExecutorBuilder<>(name, (interceptSupplier, threadFactory) -> new InterceptingPooledExecutor(interceptSupplier, threads, threadFactory, new TaskFactory.Standard()));
    }

    public ExecutorService sequential(String name)
    {
        return configureSequential(name).build();
    }

    public ExecutorService pooled(String name, int threads)
    {
        if (threads == 1)
            return configureSequential(name).build();
        return configurePooled(name, threads).build();
    }

    public SimpleExecutorBuilder<? extends ScheduledExecutorService> localAwareConfigureSequential(String name)
    {
        return new SimpleExecutorBuilder<>(name, (interceptSupplier, threadFactory) -> new InterceptingLocalAwareSequentialExecutor(interceptSupplier, threadFactory, new TaskFactory.LocalAware()));
    }

    public SimpleExecutorBuilder<? extends ExecutorService> localAwareConfigurePooled(String name, int threads)
    {
        return new SimpleExecutorBuilder<>(name, (interceptSupplier, threadFactory) -> new InterceptingPooledLocalAwareExecutor(interceptSupplier, threads, threadFactory, new TaskFactory.LocalAware()));
    }

    public ScheduledExecutorService scheduled(boolean executeOnShutdown, String name, int priority, SimulatorSemantics simulatorSemantics)
    {
        switch (simulatorSemantics)
        {
            default: throw new AssertionError();
            case NORMAL:
                return transferToInstance.apply((SerializableBiFunction<InterceptorOfExecution, ThreadFactory, ScheduledExecutorService>) (interceptSupplier, threadFactory) -> new InterceptingSequentialExecutor(interceptSupplier, threadFactory, new TaskFactory.Standard())).apply(simulatedExecution, factory(name));
            case DISCARD:
                return transferToInstance.apply((SerializableSupplier<ScheduledExecutorService>) DiscardingSequentialExecutor::new).get();
        }
    }

    public Thread startThread(String name, Runnable runnable, SystemThreadTag systemTag, SimulatorThreadTag simulatorTag)
    {
        SimulatedAction.Kind kind;
        switch (simulatorTag)
        {
            default: throw new IllegalArgumentException("Unhandled enum value: " + simulatorTag);
            case INFINITE_LOOP: kind = INFINITE_LOOP; break;
            case JOB: kind = THREAD; break;
            case DAEMON: kind = SCHEDULED_DAEMON; break;
        }

        return simulatedExecution.intercept().start(kind, factory(name)::newThread, runnable);
    }

    @VisibleForTesting
    public InterceptedExecution.InterceptedThreadStart startParked(String name, Runnable run)
    {
        return new InterceptedExecution.InterceptedThreadStart(factory(name)::newThread,
                                                               run,
                                                               SimulatedAction.Kind.THREAD);
    }

    public Interruptible infiniteLoop(String name, Interruptible.Task task, InfiniteLoopExecutor.SimulatorSafe simulatorSafe, SystemThreadTag systemTag, InfiniteLoopExecutor.Interrupts interrupts)
    {
        if (simulatorSafe != InfiniteLoopExecutor.SimulatorSafe.SAFE)
        {
            // avoid use rewritten classes here (so use system class loader's ILE), as we cannot fully control the thread's execution
            return new InfiniteLoopExecutor((n, t) -> {
                Thread thread = plainFactory(n, t, threadGroup, null).newThread(t);
                thread.start();
                return thread;
            }, name, task, interrupts);
        }

        InterceptExecution interceptor = simulatedExecution.intercept();
        return transferToInstance.apply((SerializableQuadFunction<BiFunction<String, Runnable, Thread>, String, Interruptible.Task, InfiniteLoopExecutor.Interrupts, Interruptible>)InfiniteLoopExecutor::new)
                                 .apply((n, r) -> interceptor.start(INFINITE_LOOP, factory(n, task)::newThread, r), name, task, interrupts);
    }

    public ThreadGroup newThreadGroup(String name)
    {
        return new ThreadGroup(threadGroup, name);
    }

    public void close()
    {
        isClosed = true;
        forEach(threadGroup, thread -> {
            thread.trapInterrupts(false);
            thread.interrupt();
        });
        threadGroup.interrupt();
    }

    public void interrupt()
    {
        threadGroup.interrupt();
    }

    private static void forEach(ThreadGroup threadGroup, Consumer<InterceptibleThread> consumer)
    {
        Thread[] threads;
        ThreadGroup[] groups;
        synchronized (threadGroup)
        {
            threads = new Thread[threadGroup.activeCount()];
            threadGroup.enumerate(threads, false);
            groups = new ThreadGroup[threadGroup.activeGroupCount()];
            threadGroup.enumerate(groups, false);
        }
        for (Thread thread : threads)
        {
            if (thread instanceof InterceptibleThread)
                consumer.accept((InterceptibleThread) thread);
        }
        for (ThreadGroup group : groups) forEach(group, consumer);
    }
}
