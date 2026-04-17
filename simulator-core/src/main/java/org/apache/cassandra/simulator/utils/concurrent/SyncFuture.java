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

import org.apache.cassandra.simulator.utils.UncheckedInterruptedException;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/**
 * Minimal stub of SyncFuture for the simulator.
 */
public class SyncFuture<V> implements RunnableFuture<V>
{
    private static final Object UNSET = new Object();
    private static final Object CANCELLED = new Object();

    private static final AtomicReferenceFieldUpdater<SyncFuture, Object> resultUpdater =
        AtomicReferenceFieldUpdater.newUpdater(SyncFuture.class, Object.class, "result");

    private volatile Object result = UNSET;

    public boolean trySuccess(V value)
    {
        if (resultUpdater.compareAndSet(this, UNSET, value))
        {
            synchronized (this) { notifyAll(); }
            return true;
        }
        return false;
    }

    public boolean tryFailure(Throwable cause)
    {
        if (resultUpdater.compareAndSet(this, UNSET, new FailureHolder(cause)))
        {
            synchronized (this) { notifyAll(); }
            return true;
        }
        return false;
    }

    public boolean setUncancellable() { return result == UNSET; }

    public boolean isSuccess() { Object r = result; return r != UNSET && r != CANCELLED && !(r instanceof FailureHolder); }
    public Throwable cause() { Object r = result; return r instanceof FailureHolder ? ((FailureHolder) r).cause : null; }

    public boolean cancel(boolean b)
    {
        if (resultUpdater.compareAndSet(this, UNSET, CANCELLED))
        {
            synchronized (this) { notifyAll(); }
            return true;
        }
        return false;
    }

    public boolean isCancelled() { return result == CANCELLED; }
    public boolean isDone() { return result != UNSET; }

    @SuppressWarnings("unchecked")
    public V get() throws InterruptedException, ExecutionException
    {
        synchronized (this) { while (result == UNSET) wait(); }
        Object r = result;
        if (r == CANCELLED) throw new java.util.concurrent.CancellationException();
        if (r instanceof FailureHolder) throw new ExecutionException(((FailureHolder) r).cause);
        return (V) r;
    }

    public V get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, java.util.concurrent.TimeoutException
    {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        synchronized (this)
        {
            while (result == UNSET)
            {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) throw new java.util.concurrent.TimeoutException();
                wait(TimeUnit.NANOSECONDS.toMillis(remaining) + 1);
            }
        }
        return get();
    }

    public void run() { throw new UnsupportedOperationException(); }

    public boolean awaitUntil(long nanoTimeDeadline) throws InterruptedException
    {
        synchronized (this)
        {
            while (result == UNSET)
            {
                long remaining = nanoTimeDeadline - System.nanoTime();
                if (remaining <= 0) return false;
                wait(TimeUnit.NANOSECONDS.toMillis(remaining) + 1);
            }
        }
        return true;
    }

    public boolean awaitUntilThrowUncheckedOnInterrupt(long d) throws UncheckedInterruptedException
    {
        try { return awaitUntil(d); } catch (InterruptedException e) { throw new UncheckedInterruptedException(e); }
    }

    public boolean awaitUntilUninterruptibly(long nanoTimeDeadline)
    {
        boolean interrupted = false;
        try { while (true) { try { return awaitUntil(nanoTimeDeadline); } catch (InterruptedException e) { interrupted = true; } } }
        finally { if (interrupted) Thread.currentThread().interrupt(); }
    }

    public boolean await(long time, TimeUnit units) throws InterruptedException
    {
        return awaitUntil(System.nanoTime() + units.toNanos(time));
    }

    public boolean awaitThrowUncheckedOnInterrupt(long t, TimeUnit u) throws UncheckedInterruptedException
    {
        try { return await(t, u); } catch (InterruptedException e) { throw new UncheckedInterruptedException(e); }
    }

    public boolean awaitUninterruptibly(long t, TimeUnit u)
    {
        return awaitUntilUninterruptibly(System.nanoTime() + u.toNanos(t));
    }

    public synchronized Future<V> await() throws InterruptedException { while (result == UNSET) wait(); return this; }
    public Future<V> awaitThrowUncheckedOnInterrupt() throws UncheckedInterruptedException { try { return await(); } catch (InterruptedException e) { throw new UncheckedInterruptedException(e); } }
    public synchronized Future<V> awaitUninterruptibly() { boolean i = false; try { while (result == UNSET) { try { wait(); } catch (InterruptedException e) { i = true; } } return this; } finally { if (i) Thread.currentThread().interrupt(); } }

    private static class FailureHolder
    {
        final Throwable cause;
        FailureHolder(Throwable cause) { this.cause = cause; }
    }
}
