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

import java.util.function.Function;

public enum SimulatorProperties
{
    TEST_SIMULATOR_DEBUG,
    TEST_SIMULATOR_DETERMINISM_CHECK,
    CLOCK_GLOBAL,
    CLOCK_MONOTONIC_APPROX,
    CLOCK_MONOTONIC_PRECISE;

    public boolean getBoolean()                          { return Boolean.getBoolean(name()); }
    public boolean getBoolean(boolean defaultValue)      { String v = System.getProperty(name()); return v != null ? Boolean.parseBoolean(v) : defaultValue; }
    public String  getString()                           { return System.getProperty(name()); }
    public int     getInt(int defaultValue)              { String v = System.getProperty(name()); return v != null ? Integer.parseInt(v) : defaultValue; }
    public long    getLong()                             { return Long.getLong(name(), 0L); }
    public long    getLong(long defaultValue)            { return Long.getLong(name(), defaultValue); }
    public String  getKey()                              { return name(); }
    public <T> T   convert(Function<String, T> fn)      { return fn.apply(getString()); }
}
