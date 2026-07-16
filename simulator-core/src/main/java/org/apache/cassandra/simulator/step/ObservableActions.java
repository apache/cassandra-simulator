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

package org.apache.cassandra.simulator.step;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import javax.annotation.Nullable;

import org.apache.cassandra.simulator.utils.Shared;

import static org.apache.cassandra.simulator.utils.Shared.Recursive.ALL;
import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;

/**
 * Session-local observation channel used by simulator runtime emission sites.
 *
 * The disabled path is a single volatile read and null check. Event objects are
 * only allocated after a session explicitly installs a sink.
 */
@Shared(scope = SIMULATION, ancestors = ALL, members = ALL)
public final class ObservableActions
{
    private static volatile Sink sink;

    private ObservableActions()
    {
    }

    public static void enable(Sink sink)
    {
        ObservableActions.sink = sink;
    }

    public static void disable()
    {
        sink = null;
    }

    public static boolean isEnabled()
    {
        return sink != null;
    }

    public static void emit(ObservableAction.Kind kind)
    {
        Sink sink = ObservableActions.sink;
        if (sink != null)
            sink.emit(kind, null, Thread.currentThread(), null, null);
    }

    public static void emit(ObservableAction.Kind kind, @Nullable Thread target, @Nullable String detail)
    {
        Sink sink = ObservableActions.sink;
        if (sink != null)
            sink.emit(kind, null, Thread.currentThread(), target, detail);
    }

    public static void emitCustom(String name, @Nullable Thread target, @Nullable String detail)
    {
        Sink sink = ObservableActions.sink;
        if (sink != null)
            sink.emit(ObservableAction.Kind.CUSTOM, Objects.requireNonNull(name, "name"),
                      Thread.currentThread(), target, detail);
    }

    public static final class Sink
    {
        private final AtomicLong nextSequence = new AtomicLong();
        private final List<ObservableAction> actions = new ArrayList<>();
        private int drained;

        public void emit(ObservableAction.Kind kind, @Nullable String name, Thread thread,
                         @Nullable Thread target, @Nullable String detail)
        {
            List<StackTraceElement> stackTrace = Collections.unmodifiableList(Arrays.asList(thread.getStackTrace()));
            Action action = new Action(nextSequence.getAndIncrement(), kind, name,
                                       thread.getName(), thread.getId(),
                                       target == null ? null : target.getId(),
                                       target == null ? null : target.getName(),
                                       stackTrace, detail);
            synchronized (actions)
            {
                actions.add(action);
            }
        }

        public Optional<ObservableAction> lastAction()
        {
            synchronized (actions)
            {
                return actions.isEmpty() ? Optional.empty() : Optional.of(actions.get(actions.size() - 1));
            }
        }

        public List<ObservableAction> drainObservedActions()
        {
            synchronized (actions)
            {
                if (drained == actions.size())
                    return java.util.Collections.emptyList();

                List<ObservableAction> result = new ArrayList<>(actions.subList(drained, actions.size()));
                drained = actions.size();
                return result;
            }
        }
    }

    private static final class Action implements ObservableAction
    {
        private final long sequence;
        private final Kind kind;
        private final String name;
        private final String threadName;
        private final long threadId;
        private final Long targetThreadId;
        private final String targetThreadName;
        private final List<StackTraceElement> stackTrace;
        private final String detail;

        private Action(long sequence, Kind kind, @Nullable String name, String threadName, long threadId,
                       Long targetThreadId, String targetThreadName,
                       List<StackTraceElement> stackTrace, String detail)
        {
            this.sequence = sequence;
            this.kind = kind;
            this.name = name;
            this.threadName = threadName;
            this.threadId = threadId;
            this.targetThreadId = targetThreadId;
            this.targetThreadName = targetThreadName;
            this.stackTrace = stackTrace;
            this.detail = detail;
        }

        public long sequence() { return sequence; }
        public Kind kind() { return kind; }
        public String name() { return name; }
        public String threadName() { return threadName; }
        public long threadId() { return threadId; }
        public Long targetThreadId() { return targetThreadId; }
        public String targetThreadName() { return targetThreadName; }
        public List<StackTraceElement> stackTrace() { return stackTrace; }
        public String detail() { return detail; }

        @Override
        public String toString()
        {
            return "ObservableAction{" +
                   "sequence=" + sequence +
                   ", kind=" + kind +
                   ", name='" + name + '\'' +
                   ", threadName='" + threadName + '\'' +
                   ", threadId=" + threadId +
                   ", targetThreadId=" + targetThreadId +
                   ", targetThreadName='" + targetThreadName + '\'' +
                   ", stackTrace=" + stackTrace +
                   ", detail='" + detail + '\'' +
                   '}';
        }
    }
}
