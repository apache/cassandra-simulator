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

package org.apache.cassandra.simulator.test;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.ObservableActions;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ObservableActionsTest
{
    @Test
    void channelsAreIndependent()
    {
        ObservableActions first = new ObservableActions();
        ObservableActions second = new ObservableActions();
        ObservableActions.Sink firstSink = new ObservableActions.Sink();
        ObservableActions.Sink secondSink = new ObservableActions.Sink();

        first.enable(firstSink);
        second.enable(secondSink);
        first.emit(ObservableAction.Kind.PRE_IO_CAPTURED);
        second.emit(ObservableAction.Kind.THREAD_STARTED);
        first.disable();
        second.emit(ObservableAction.Kind.PARK_CAPTURED);

        assertEquals(1, firstSink.drainObservedActions().size());
        assertEquals(2, secondSink.drainObservedActions().size());
    }
}
