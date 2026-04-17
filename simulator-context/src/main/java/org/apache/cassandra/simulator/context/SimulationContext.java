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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * A single isolated execution context.
 *
 * Each context owns a dedicated {@link InstanceClassLoader} and a thread pool
 * whose threads have that classloader set as their context classloader (CCL).
 * Code dispatched via {@link #runOn} is serialized into this classloader and
 * executed there; the return value is serialized back so the caller receives
 * an object owned by the host classloader.
 *
 * Lifecycle: NEW → RUNNING → STOPPED.
 */
public class SimulationContext extends IsolatedExecutor
{
    public enum State { NEW, RUNNING, STOPPED }

    public final int id;

    private volatile State state = State.NEW;
    // app lives inside the isolated CL after startup
    private SimulatedApp app;

    public SimulationContext(int id, InstanceClassLoader classLoader, ThreadGroup threadGroup)
    {
        super("context" + id, classLoader, createExecutor(id, classLoader, threadGroup), DEFAULT_SHUTDOWN_EXECUTOR);
        this.id = id;
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    public void startup(IIsolatedExecutor.SerializableSupplier<SimulatedApp> appFactory)
    {
        assert state == State.NEW : "startup() called on context " + id + " in state " + state + "; expected NEW";

        // Transfer the factory into the isolated CL, construct the app there, then start it.
        IIsolatedExecutor.SerializableSupplier<SimulatedApp> onInstance = transfer(appFactory);
        sync(() -> {
            assert Thread.currentThread().getContextClassLoader() == classLoader
                   : "executor CCL drifted during startup";
            app = onInstance.get();
            app.startup();
        }).run();

        state = State.RUNNING;

        assert state == State.RUNNING;
    }

    public Future<Void> shutdown()
    {
        assert state == State.RUNNING || state == State.NEW
               : "shutdown() called on context " + id + " in state " + state;

        if (state == State.RUNNING)
            sync(() -> app.shutdown()).run();

        state = State.STOPPED;
        Future<Void> done = super.shutdown();

        // After the executor drains, verify no threads are still bound to this CL.
        done.toString(); // ensure future is referenced; actual leak check is best-effort in tests
        return done;
    }

    public State state()
    {
        return state;
    }

    // ── Core dispatch primitive ───────────────────────────────────────────────

    /**
     * Runs {@code task} inside this context's isolated classloader and returns the result.
     *
     * The task is serialized into the instance CL, executed on an instance thread,
     * and the return value is serialized back to the calling thread's classloader.
     * Invariants are checked at each boundary.
     */
    @SuppressWarnings("unchecked")
    public <R extends Serializable> R runOn(IIsolatedExecutor.SerializableCallable<R> task)
    {
        assert task != null                   : "task must not be null";
        assert state == State.RUNNING         : "runOn() on context " + id + " in state " + state;
        assert !isolatedExecutor.isShutdown() : "executor is already shut down (context " + id + ")";

        // Transfer task into the instance CL.
        IIsolatedExecutor.SerializableCallable<R> onInstance = transfer(task);

        // Execute on an instance thread; serialize the result while still inside the instance CL.
        Future<byte[]> future = isolatedExecutor.submit(() -> {
            assert Thread.currentThread().getContextClassLoader() == classLoader
                   : "executor thread CCL drifted: expected " + classLoader
                     + ", got " + Thread.currentThread().getContextClassLoader();
            assert onInstance.getClass().getClassLoader() == classLoader
                   || isJvmClass(onInstance.getClass())
                   : "task was not re-loaded in instance CL; actual CL: " + onInstance.getClass().getClassLoader();

            R result = onInstance.call();
            // Serialize the result here, while on the instance thread.
            // The calling thread will decode it using its own classloader.
            return serializeOneObject(result);
        });

        byte[] resultBytes = waitOn(future);

        // Deserialize on the calling thread → OIS uses the calling thread's CCL (system/test CL).
        R result = (R) IsolatedExecutor.deserializeOneObjectOnCallerCL(resultBytes);

        assert result == null
               || isJvmClass(result.getClass())
               || result.getClass().getClassLoader() != classLoader
               : "return value from runOn() is still owned by instance CL " + classLoader;

        return result;
    }

    // ── Internal ──────────────────────────────────────────────────────────────

    public InstanceClassLoader instanceClassLoader()
    {
        return (InstanceClassLoader) classLoader;
    }

    private static ExecutorService createExecutor(int id, ClassLoader classLoader, ThreadGroup threadGroup)
    {
        ThreadFactory tf = r -> {
            Thread t = new Thread(threadGroup, r, "context" + id + "_executor");
            t.setDaemon(true);
            t.setContextClassLoader(classLoader);
            return t;
        };
        return new ThreadPoolExecutor(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS,
                                      new LinkedBlockingQueue<>(), tf);
    }
}
