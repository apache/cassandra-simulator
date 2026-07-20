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

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.apache.cassandra.simulator.systems.InterceptingAwaitable.InterceptingSignal;
import org.apache.cassandra.utils.concurrent.WaitQueue;

import static org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods.Global.ifIntercepted;

@PerClassLoader
public class InstrumentedWaitQueue extends WaitQueue.Standard implements WaitQueue
{
    public static final String REGISTER = "cassandra.wait_queue.register";
    public static final String SIGNAL = "cassandra.wait_queue.signal";
    public static final String SIGNAL_ALL = "cassandra.wait_queue.signal_all";
    public static final String CANCEL = "cassandra.wait_queue.cancel";

    final Queue<InstrumentedSignal<?>> interceptible = new ConcurrentLinkedQueue<>();

    public InstrumentedWaitQueue()
    {
    }

    @PerClassLoader
    static class InstrumentedSignal<V> extends InterceptingSignal<V> implements WaitQueue.Signal
    {
        InstrumentedSignal() { super(); }
        InstrumentedSignal(V supplyOnDone, Consumer<V> receiveOnDone) { super(supplyOnDone, receiveOnDone); }

        @Override
        public void cancel()
        {
            InterceptorOfObservations.observeCurrentCustom(CANCEL, null, null);
            super.cancel();
        }
    }

    public Signal register()
    {
        if (ifIntercepted() == null)
            return super.register();

        InstrumentedSignal<?> signal = new InstrumentedSignal<>();
        interceptible.add(signal);
        InterceptorOfObservations.observeCurrentCustom(REGISTER, null, Integer.toString(getWaiting()));
        return signal;
    }

    public <V> Signal register(V value, Consumer<V> consumer)
    {
        if (ifIntercepted() == null)
            return super.register(value, consumer);

        InstrumentedSignal<V> signal = new InstrumentedSignal<>(value, consumer);
        interceptible.add(signal);
        InterceptorOfObservations.observeCurrentCustom(REGISTER, null, Integer.toString(getWaiting()));
        return signal;
    }

    public boolean signal()
    {
        InterceptorOfObservations.observeCurrentCustom(SIGNAL, null, Integer.toString(getWaiting()));
        return consumeUntil(InstrumentedSignal::doSignal) || super.signal();
    }

    public void signalAll()
    {
        InterceptorOfObservations.observeCurrentCustom(SIGNAL_ALL, null, Integer.toString(getWaiting()));
        consumeUntil(s -> {
            s.signal();
            return false;
        });
        super.signalAll();
    }

    public boolean hasWaiters()
    {
        if (super.hasWaiters())
            return true;
        if (interceptible.isEmpty())
            return false;

        return !interceptible.stream().allMatch(Signal::isSet);
    }

    private boolean consumeUntil(Predicate<InstrumentedSignal<?>> consumeUntil)
    {
        InstrumentedSignal<?> signal;
        while (null != (signal = interceptible.poll()))
        {
            if (consumeUntil.test(signal))
                return true;
        }
        return false;
    }

    public int getWaiting()
    {
        return super.getWaiting() + (int)interceptible.stream().filter(s -> !s.isSet()).count();
    }
}
