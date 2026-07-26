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

package org.apache.cassandra.simulator.asm;

import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Built-in method interception rules grouped by their activation semantics.
 */
public final class BuiltInMethodRules
{
    public enum Group
    {
        GLOBAL_METHODS,
        IDENTITY_HASH_CODE,
        TIME_UNIT_FALLBACK,
        PROBE,
        THREAD_START,
        LOCK_SUPPORT,
        GLOBAL_CLOCK,
        SYSTEM_CLOCK
    }

    private static final BuiltInMethodRules NONE = new BuiltInMethodRules(new EnumMap<>(Group.class));

    private final Map<Group, InterceptRules> groups;

    private BuiltInMethodRules(EnumMap<Group, InterceptRules> groups)
    {
        this.groups = groups;
    }

    public static BuiltInMethodRules none()
    {
        return NONE;
    }

    public static Builder builder()
    {
        return new Builder();
    }

    InterceptRules group(Group group)
    {
        return groups.getOrDefault(group, InterceptRules.none());
    }

    boolean isEmpty()
    {
        return groups.isEmpty();
    }

    public static final class Builder
    {
        private final EnumMap<Group, Set<InterceptRule>> groups = new EnumMap<>(Group.class);

        public Builder add(Group group, InterceptRule... rules)
        {
            Set<InterceptRule> entries = groups.computeIfAbsent(group, ignore -> new LinkedHashSet<>());
            for (InterceptRule rule : rules)
            {
                if (!entries.add(rule))
                    throw new IllegalArgumentException("Duplicate interception rule: " + rule);
            }
            return this;
        }

        public BuiltInMethodRules build()
        {
            if (groups.isEmpty())
                return NONE;

            EnumMap<Group, InterceptRules> indexed = new EnumMap<>(Group.class);
            groups.forEach((group, rules) -> indexed.put(group, InterceptRules.index(rules)));
            return new BuiltInMethodRules(indexed);
        }
    }
}
