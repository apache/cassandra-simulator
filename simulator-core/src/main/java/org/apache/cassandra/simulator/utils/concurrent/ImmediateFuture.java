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

package org.apache.cassandra.simulator.utils.concurrent;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public class ImmediateFuture<V> implements Future<V>
{
    private final V value;
    private final Throwable cause;
    private final boolean cancelled;

    private ImmediateFuture(V value, Throwable cause, boolean cancelled)
    {
        this.value = value;
        this.cause = cause;
        this.cancelled = cancelled;
    }

    public static <V> ImmediateFuture<V> success(V value) { return new ImmediateFuture<>(value, null, false); }
    public static <V> ImmediateFuture<V> failure(Throwable cause) { return new ImmediateFuture<>(null, cause, false); }
    public static <V> ImmediateFuture<V> cancelled() { return new ImmediateFuture<>(null, null, true); }

    public boolean isSuccess() { return cause == null && !cancelled; }
    public Throwable cause() { return cause; }
    public boolean cancel(boolean b) { return false; }
    public boolean isCancelled() { return cancelled; }
    public boolean isDone() { return true; }

    public V get() throws ExecutionException
    {
        if (cancelled) throw new java.util.concurrent.CancellationException();
        if (cause != null) throw new ExecutionException(cause);
        return value;
    }

    public V get(long l, TimeUnit u) throws ExecutionException { return get(); }

    public boolean awaitUntil(long d) throws InterruptedException { return true; }
    public boolean awaitUntilThrowUncheckedOnInterrupt(long d) { return true; }
    public boolean awaitUntilUninterruptibly(long d) { return true; }
    public boolean await(long t, TimeUnit u) throws InterruptedException { return true; }
    public boolean awaitThrowUncheckedOnInterrupt(long t, TimeUnit u) { return true; }
    public boolean awaitUninterruptibly(long t, TimeUnit u) { return true; }
    public Future<V> await() throws InterruptedException { return this; }
    public Future<V> awaitThrowUncheckedOnInterrupt() { return this; }
    public Future<V> awaitUninterruptibly() { return this; }
}
