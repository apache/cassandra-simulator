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
import java.util.concurrent.Callable;

import org.apache.cassandra.simulator.utils.WithResources;
import org.apache.cassandra.simulator.utils.concurrent.RunnableFuture;

public interface TaskFactory
{
    Runnable toExecute(Runnable runnable);
    <T> RunnableFuture<T> toSubmit(Runnable runnable);
    <T> RunnableFuture<T> toSubmit(Runnable runnable, T result);
    <T> RunnableFuture<T> toSubmit(Callable<T> callable);

    Runnable toExecute(WithResources withResources, Runnable runnable);
    <T> RunnableFuture<T> toSubmit(WithResources withResources, Runnable runnable);
    <T> RunnableFuture<T> toSubmit(WithResources withResources, Runnable runnable, T result);
    <T> RunnableFuture<T> toSubmit(WithResources withResources, Callable<T> callable);

    /** Marker for task factories that are safe to use inside the simulator. */
    interface Intercepting extends TaskFactory {}

    class Standard implements TaskFactory, Intercepting, Serializable
    {
        protected Standard() {}

        @Override
        public Runnable toExecute(Runnable runnable) { return runnable; }

        @Override
        public <T> RunnableFuture<T> toSubmit(Runnable runnable) { return newTask(toCallable(runnable, null)); }
        @Override
        public <T> RunnableFuture<T> toSubmit(Runnable runnable, T result) { return newTask(toCallable(runnable, result)); }
        @Override
        public <T> RunnableFuture<T> toSubmit(Callable<T> callable) { return newTask(callable); }

        @Override
        public Runnable toExecute(WithResources withResources, Runnable runnable) { return toExecute(runnable); }
        @Override
        public <T> RunnableFuture<T> toSubmit(WithResources withResources, Runnable runnable)
        {
            return withResources.isNoOp() ? toSubmit(runnable) : newTask(withResources, runnable, null);
        }
        @Override
        public <T> RunnableFuture<T> toSubmit(WithResources withResources, Runnable runnable, T result)
        {
            return withResources.isNoOp() ? toSubmit(runnable, result) : newTask(withResources, runnable, result);
        }
        @Override
        public <T> RunnableFuture<T> toSubmit(WithResources withResources, Callable<T> callable)
        {
            return withResources.isNoOp() ? toSubmit(callable) : newTask(withResources, callable);
        }

        protected <T> RunnableFuture<T> newTask(Callable<T> call) { return new SyncFutureTask<>(call); }
        protected <T> RunnableFuture<T> newTask(WithResources withResources, Callable<T> call) { return new SyncFutureTask<>(withResources, call); }
        protected <T> RunnableFuture<T> newTask(WithResources withResources, Runnable run, T result) { return new SyncFutureTask<>(withResources, toCallable(run, result)); }
    }

    class LocalAware extends Standard
    {
        protected LocalAware() {}
    }

    @SuppressWarnings("unchecked")
    static <T> Callable<T> toCallable(Runnable run, T result)
    {
        return () -> { run.run(); return result; };
    }
}
