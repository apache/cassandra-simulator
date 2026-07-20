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

import org.apache.cassandra.simulator.ActionList;
import org.apache.cassandra.simulator.Debug;
import org.apache.cassandra.simulator.OrderOn;
import org.apache.cassandra.simulator.step.ObservableActions;
import org.apache.cassandra.simulator.utils.Throwables;

import static org.apache.cassandra.simulator.systems.SimulatedAction.Kind.TASK;

public class SimulatedActionTask extends SimulatedAction implements Runnable
{
    InterceptedExecution task;

    public SimulatedActionTask(Object description, Modifiers self, Modifiers transitive, SimulatedTime time, Debug debug, InterceptedExecution task, ObservableActions observableActions)
    {
        this(description, TASK, OrderOn.NONE, self, transitive, time, debug, task, observableActions);
    }

    public SimulatedActionTask(Object description, Kind kind, OrderOn orderOn, Modifiers self, Modifiers transitive, SimulatedTime time, Debug debug, InterceptedExecution task, ObservableActions observableActions)
    {
        super(description, kind, orderOn, self, transitive, time, debug, observableActions);
        this.task = task;
        task.onCancel(this);
    }

    @Override
    protected InterceptedExecution task()
    {
        return task;
    }

    @Override
    protected ActionList performAndRegister()
    {
        try
        {
            return super.performAndRegister();
        }
        finally
        {
            task = null;
        }
    }

    @Override
    protected Throwable safeInvalidate(boolean isCancellation)
    {
        try
        {
            if (task != null)
            {
                task.onCancel(null);
                task.cancel();
                task = null;
            }

            return super.safeInvalidate(isCancellation);
        }
        catch (Throwable t)
        {
            return Throwables.merge(t, super.safeInvalidate(isCancellation));
        }
    }

    @Override
    public void run()
    {
        // cancellation invoked on the task by the application
        task = null;
        super.cancel();
    }
}
