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

package org.apache.cassandra.simulator;

import java.lang.System.Logger;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.apache.cassandra.simulator.systems.SimulatedTime;

import static org.apache.cassandra.simulator.Action.Modifier.INFO;
import static org.apache.cassandra.simulator.Action.Modifier.WAKEUP;
import static org.apache.cassandra.simulator.ActionListener.recursive;
import static org.apache.cassandra.simulator.Debug.EventType.CLUSTER;
import static org.apache.cassandra.simulator.Debug.EventType.PARTITION;
import static org.apache.cassandra.simulator.Debug.Info.LOG;
import static org.apache.cassandra.simulator.Debug.Level.PLANNED;

// TODO (feature): move logging to a depth parameter
// TODO (feature): log only deltas for schema/cluster data
public class Debug
{
    private static class LoggerHandle
    {
        private static final Logger logger = System.getLogger(Debug.class.getName());
    }

    private static Logger logger()
    {
        return LoggerHandle.logger;
    }

    public enum EventType { PARTITION, CLUSTER }
    public enum Level
    {
        PLANNED,
        CONSEQUENCES,
        ALL;

        private static final Level[] LEVELS = values();
    }
    public enum Info
    {
        LOG(EventType.values());

        public final EventType[] defaultEventTypes;

        Info(EventType ... defaultEventTypes)
        {
            this.defaultEventTypes = defaultEventTypes;
        }
    }

    public static class Levels
    {
        private final EnumMap<EventType, Level> levels;

        public Levels(EnumMap<EventType, Level> levels)
        {
            this.levels = levels;
        }

        public Levels(Level level, EventType ... types)
        {
            this.levels = new EnumMap<>(EventType.class);
            for (EventType type : types)
                this.levels.put(type, level);
        }

        public Levels(int partition, int cluster)
        {
            this.levels = new EnumMap<>(EventType.class);
            if (partition > 0) this.levels.put(PARTITION, Level.LEVELS[partition - 1]);
            if (cluster > 0) this.levels.put(CLUSTER, Level.LEVELS[cluster - 1]);
        }

        Level get(EventType type)
        {
            return levels.get(type);
        }

        boolean anyMatch(Predicate<Level> test)
        {
            return levels.values().stream().anyMatch(test);
        }
    }

    private final EnumMap<Info, Levels> levels;
    public final int[] primaryKeys;

    public Debug()
    {
        this(new EnumMap<>(Info.class), null);
    }

    public Debug(Map<Info, Levels> levels, int[] primaryKeys)
    {
        this.levels = new EnumMap<>(levels);
        this.primaryKeys = primaryKeys;
    }

    public boolean isOn(Info info)
    {
        return isOn(info, PLANNED);
    }

    public boolean isOn(Info info, Level level)
    {
        Levels levels = this.levels.get(info);
        if (levels == null) return false;
        return levels.anyMatch(test -> level.compareTo(test) >= 0);
    }

    @SuppressWarnings("UnnecessaryToStringCall")
    private static class LogOne implements ActionListener
    {
        final SimulatedTime time;
        final boolean logConsequences;
        private LogOne(SimulatedTime time, boolean logConsequences)
        {
            this.time = time;
            this.logConsequences = logConsequences;
        }

        @Override
        public void before(Action action, Before before)
        {
            if (logger().isLoggable(Logger.Level.WARNING)) // invoke toString() eagerly to ensure we have the task's description
                logger().log(Logger.Level.WARNING, String.format("%6ds %s %s", TimeUnit.NANOSECONDS.toSeconds(time.nanoTime()), before, action));
        }

        @Override
        public void consequences(ActionList consequences)
        {
            if (logConsequences && !consequences.isEmpty() && logger().isLoggable(Logger.Level.WARNING))
                logger().log(Logger.Level.WARNING, String.format("%6ds Next: %s", TimeUnit.NANOSECONDS.toSeconds(time.nanoTime()), consequences));
        }
    }

    private static class LogTermination extends ActionListener.Wrapped
    {
        public LogTermination(ActionListener wrap)
        {
            super(wrap);
        }

        @Override
        public void transitivelyAfter(Action finished)
        {
            logger().log(Logger.Level.WARNING, "Terminated {0}", finished);
        }
    }

    public static Consumer<Action> ignoreWakeupAndLogEvents(Consumer<Action> consumer)
    {
        return action -> {
            if (!action.is(WAKEUP) && !action.is(INFO))
                consumer.accept(action);
        };
    }

    public static Consumer<Action> ignoreLogEvents(Consumer<Action> consumer)
    {
        return action -> {
            if (!action.is(INFO))
                consumer.accept(action);
        };
    }

    public ActionListener logListener(EventType type, SimulatedTime time)
    {
        Levels ls = levels.get(LOG);
        if (ls == null) return null;
        Level level = ls.get(type);
        if (level == null) return null;

        switch (level)
        {
            default: throw new AssertionError();
            case PLANNED:     return type == CLUSTER ? new LogTermination(new LogOne(time, false)) : new LogOne(time, false);
            case CONSEQUENCES:
            case ALL:         return type == CLUSTER ? new LogTermination(recursive(new LogOne(time, true))) : recursive(new LogOne(time, true));
        }
    }
}
