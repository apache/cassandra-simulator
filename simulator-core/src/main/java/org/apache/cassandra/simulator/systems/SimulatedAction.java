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

import java.util.ArrayList;
import java.util.List;

import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.simulator.Action;
import org.apache.cassandra.simulator.ActionList;
import org.apache.cassandra.simulator.Actions;
import org.apache.cassandra.simulator.Debug;
import org.apache.cassandra.simulator.OrderOn;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.ObservableActions;
import org.apache.cassandra.simulator.systems.InterceptedWait.Trigger;
import org.apache.cassandra.simulator.systems.InterceptedWait.TriggerListener;
import org.apache.cassandra.simulator.utils.LazyToString;
import org.apache.cassandra.simulator.utils.Shared;

import static org.apache.cassandra.simulator.Action.Modifiers.NONE;
import static org.apache.cassandra.simulator.Action.Modifiers.START_DAEMON_TASK;
import static org.apache.cassandra.simulator.Action.Modifiers.START_INFINITE_LOOP;
import static org.apache.cassandra.simulator.Action.Modifiers.START_SCHEDULED_TASK;
import static org.apache.cassandra.simulator.Action.Modifiers.START_TASK;
import static org.apache.cassandra.simulator.Action.Modifiers.START_THREAD;
import static org.apache.cassandra.simulator.Action.Modifiers.START_TIMEOUT_TASK;
import static org.apache.cassandra.simulator.Action.Modifiers.WAKE_UP_THREAD;
import static org.apache.cassandra.simulator.Debug.Info.LOG;
import static org.apache.cassandra.simulator.systems.InterceptedWait.Kind.UNBOUNDED_WAIT;
import static org.apache.cassandra.simulator.systems.InterceptedWait.Trigger.SIGNAL;
import static org.apache.cassandra.simulator.systems.InterceptedWait.Trigger.TIMEOUT;
import static org.apache.cassandra.simulator.utils.LazyToString.lazy;
import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;

/**
 * This class is the nexus of simulation, as this is where we translate intercepted system events
 * into Action events.
 */
public abstract class SimulatedAction extends Action implements InterceptorOfConsequences
{
    @Shared(scope = SIMULATION)
    public enum Kind
    {
        TASK(START_TASK, NONE, WAKE_UP_THREAD),
        SCHEDULED_TASK(START_SCHEDULED_TASK, NONE, WAKE_UP_THREAD),
        SCHEDULED_TIMEOUT(START_TIMEOUT_TASK, NONE, WAKE_UP_THREAD),
        SCHEDULED_DAEMON(START_DAEMON_TASK, NONE, WAKE_UP_THREAD),
        THREAD(START_THREAD, NONE, WAKE_UP_THREAD),
        INFINITE_LOOP(START_INFINITE_LOOP, NONE, WAKE_UP_THREAD);

        public final Modifiers self, transitive, signal;
        Kind(Modifiers self, Modifiers transitive, Modifiers signal)
        {
            this.self = self;
            this.transitive = transitive;
            this.signal = signal;
        }

        public boolean logWakeups()
        {
            return this == TASK || this == SCHEDULED_TASK;
        }
    }

    class Signal extends Action implements TriggerListener
    {
        final InterceptedWait wakeup;
        final Trigger trigger;
        boolean signalling;

        // note that we do not inherit from the parent thread's self, as anything relevantly heritable by continuations is likely already transitive
        protected Signal(Object description, Modifiers self, InterceptedWait wakeup, Trigger trigger, long deadlineNanos)
        {
            super(description, self.inheritIfContinuation(SimulatedAction.this.self()), NONE);
            this.wakeup = wakeup;
            this.trigger = trigger;
            assert deadlineNanos < 0 || trigger == TIMEOUT;
            if (deadlineNanos >= 0)
                setDeadline(time, deadlineNanos);
            assert !wakeup.isTriggered();
            wakeup.addListener(this);
        }

        // provide the parameters to send to SimulatedAction.this
        @Override
        protected ActionList performed(ActionList consequences, boolean isStart, boolean isFinish)
        {
            assert !isStart;
            ActionList restored = super.performed(ActionList.empty(), true, true);
            consequences = SimulatedAction.this.performed(consequences, false, isFinish);
            if (!restored.isEmpty()) consequences = consequences.andThen(restored);
            return consequences;
        }

        @Override
        protected ActionList performAndRegister()
        {
            assert !wakeup.isTriggered();
            assert !isFinished();

            if (SimulatedAction.this.isFinished())
                return super.performed(ActionList.empty(), true, true);
            assert !realThreadHasTerminated;

            signalling = true;
            return performed(performSimple(), false, realThreadHasTerminated);
        }

        @Override
        protected ActionList performSimple()
        {
            observe(trigger == TIMEOUT || wakeup.kind() == InterceptedWait.Kind.SLEEP_UNTIL
                    ? ObservableAction.Kind.TIMEOUT_FIRED
                    : ObservableAction.Kind.WAKEUP_FIRED,
                    wakeup.waiting(), trigger.name());
            return simulate(() -> wakeup.triggerAndAwaitDone(SimulatedAction.this, trigger));
        }

        @Override
        public void onTrigger(InterceptedWait triggered)
        {
            if (!signalling)
                cancel();
        }
    }

    protected final SimulatedAction.Kind kind;
    protected final SimulatedTime time;
    protected final Debug debug;
    private final ObservableActions observableActions;

    private InterceptibleThread realThread; // unset until first simulation

    private List<Action> consequences; // valid only for one round of simulation, until paused
    private @Nullable InterceptedWait pausedOn;
    private boolean realThreadHasTerminated;

    public SimulatedAction(Object description, Modifiers self, Modifiers transitive, SimulatedTime time, Debug debug, ObservableActions observableActions)
    {
        this(description, Kind.TASK, OrderOn.NONE, self, transitive, time, debug, observableActions);
    }

    public SimulatedAction(Object description, Kind kind, OrderOn orderOn, Modifiers self, Modifiers transitive, SimulatedTime time, Debug debug, ObservableActions observableActions)
    {
        super(description, orderOn, self, transitive);
        Preconditions.checkNotNull(kind);
        Preconditions.checkNotNull(time);
        Preconditions.checkNotNull(debug);
        this.kind = kind;
        this.time = time;
        this.debug = debug;
        this.observableActions = Preconditions.checkNotNull(observableActions);
    }

    @Override
    public void observe(ObservableAction.Kind kind, @Nullable Thread target, @Nullable String detail)
    {
        observableActions.emit(kind, target, detail);
    }

    @Override
    public void observeCustom(String name, @Nullable Thread target, @Nullable String detail)
    {
        observableActions.emitCustom(name, target, detail);
    }

    @Override
    public void interceptWakeup(InterceptedWait wakeup, Trigger trigger, InterceptorOfConsequences waitWasInterceptedBy)
    {
        SimulatedAction action = (SimulatedAction) waitWasInterceptedBy;
        action.applyToWakeup(consequences, wakeup, trigger);
    }

    @Override
    public void interceptExecution(InterceptedExecution invoke, OrderOn orderOn)
    {
        if (invoke.kind() == Kind.SCHEDULED_TIMEOUT && transitive().is(Modifier.RELIABLE) && transitive().is(Modifier.NO_THREAD_TIMEOUTS))
            invoke.cancel();
        else
            consequences.add(applyToExecution(invoke, orderOn));
    }

    @Override
    public void interceptWait(@Nullable InterceptedWait wakeupWith)
    {
        pausedOn = wakeupWith;
    }

    @Override
    public void interceptTermination(boolean isThreadTermination)
    {
        realThreadHasTerminated = true;
    }

    private ActionList simulate(Runnable simulate)
    {
        try
        {
            try
            {
                simulate.run();
            }
            catch (Throwable t)
            {
                if (consequences != null)
                    consequences.forEach(Action::invalidate);
                throw t;
            }

            InterceptedWait wakeUpWith = pausedOn;
            if (wakeUpWith != null && wakeUpWith.kind() != UNBOUNDED_WAIT)
            {
                applyToWait(consequences, wakeUpWith);
            }
            else if (wakeUpWith != null && kind.logWakeups() && !isFinished())
            {
                if (debug.isOn(LOG))
                    consequences.add(Actions.empty(Modifiers.INFO, lazy(() -> "Waiting[" + wakeUpWith + "] " + realThread)));
            }

            for (int i = consequences.size() - 1; i >= 0 ; --i)
            {
                // a scheduled future might be cancelled by the same action that creates it
                if (consequences.get(i).isCancelled())
                    consequences.remove(i);
            }
            return ActionList.of(consequences);
        }
        finally
        {
            this.consequences = null;
            this.pausedOn = null;
        }
    }

    protected abstract InterceptedExecution task();

    protected ActionList performAndRegister()
    {
        return performed(performSimple(), true, realThreadHasTerminated);
    }

    @Override
    protected ActionList performSimple()
    {
        return simulate(() -> task().invokeAndAwaitPause(this));
    }

    @Override
    public void beforeInvocation(InterceptibleThread realThread)
    {
        this.consequences = new ArrayList<>();
        this.realThread = realThread;
    }

    void applyToWait(List<Action> out, InterceptedWait wakeupWith)
    {
        switch (wakeupWith.kind())
        {
            case WAIT_UNTIL:
                applyToSignal(out, START_TIMEOUT_TASK, "Timeout", wakeupWith, TIMEOUT, wakeupWith.waitTime());
                break;
            case NEMESIS:
            case PRE_IO:
            default:
                applyToSignal(out, WAKE_UP_THREAD, wakeupWith.kind().toString(), wakeupWith, SIGNAL, -1L);
                break;
        }
    }

    void applyToWakeup(List<Action> out, InterceptedWait wakeup, Trigger trigger)
    {
        applyToSignal(out, lazy(() -> "Wakeup " + wakeup.waiting()), kind.signal, wakeup, trigger, -1);
    }

    void applyToSignal(List<Action> out, Modifiers self, String kind, InterceptedWait wakeup, Trigger trigger, long deadlineNanos)
    {
        applyToSignal(out, lazy(() -> kind + ' ' + realThread), self, wakeup, trigger, deadlineNanos);
    }

    void applyToSignal(List<Action> out, LazyToString id, Modifiers self, InterceptedWait wakeup, Trigger trigger, long deadlineNanos)
    {
        if (deadlineNanos >= 0 && !self.is(Modifier.THREAD_TIMEOUT))
            throw new IllegalStateException();

        out.add(new Signal(id, self, wakeup, trigger, deadlineNanos));
    }

    Action applyToExecution(InterceptedExecution invoke, OrderOn orderOn)
    {
        Action result = applyTo(lazy(() -> String.format("Invoke %s", invoke)),
                                invoke.kind(), orderOn, invoke.kind().self, invoke);
        switch (invoke.kind())
        {
            case SCHEDULED_DAEMON:
            case SCHEDULED_TASK:
            case SCHEDULED_TIMEOUT:
                result.setDeadline(time, invoke.deadlineNanos());
        }

        return result;
    }

    Action applyTo(Object description, Kind kind, OrderOn orderOn, Modifiers self, InterceptedExecution task)
    {
        return new SimulatedActionTask(description, kind, orderOn, self, NONE, time, debug, task, observableActions);
    }

    public Object description()
    {
        return realThread == null ? super.description() : super.description() + " on " + realThread;
    }
}
