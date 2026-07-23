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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Immutable interception-rule index keyed by the source owner of a bytecode instruction.
 */
final class InterceptRules
{
    private static final InterceptRules NONE = new InterceptRules(Collections.emptyMap());

    private final Map<String, RuleOrRules> bySourceOwner;

    private InterceptRules(Map<String, RuleOrRules> bySourceOwner)
    {
        this.bySourceOwner = bySourceOwner;
    }

    static InterceptRules none()
    {
        return NONE;
    }

    static InterceptRules index(Set<InterceptRule> rules)
    {
        if (rules.isEmpty())
            return NONE;

        Map<String, RuleOrRules> bySourceOwner = new HashMap<>();
        for (InterceptRule rule : rules)
        {
            String sourceOwner = rule.sourceOwner();
            RuleOrRules current = bySourceOwner.get(sourceOwner);
            if (current == null)
            {
                bySourceOwner.put(sourceOwner, rule);
            }
            else if (current instanceof InterceptRule)
            {
                bySourceOwner.put(sourceOwner, new Rules((InterceptRule) current, rule));
            }
            else
            {
                ((Rules) current).add(rule);
            }
        }

        for (RuleOrRules bucket : bySourceOwner.values())
        {
            if (bucket instanceof Rules)
                ((Rules) bucket).trimToSize();
        }
        return new InterceptRules(Collections.unmodifiableMap(bySourceOwner));
    }

    boolean isEmpty()
    {
        return bySourceOwner.isEmpty();
    }

    RuleOrRules forSourceOwner(String sourceOwner)
    {
        return bySourceOwner.get(sourceOwner);
    }


    /**
     * Allocation-free indexed traversal for the transformer hot path, with Iterable for callers
     * that do not require allocation-free traversal.
     */
    public abstract static class RuleOrRules implements Iterable<InterceptRule>
    {
        abstract int size();

        abstract InterceptRule get(int index);

        @Override
        public final Iterator<InterceptRule> iterator()
        {
            return new Iterator<>()
            {
                private int index;

                @Override
                public boolean hasNext()
                {
                    return index < size();
                }

                @Override
                public InterceptRule next()
                {
                    if (!hasNext())
                    {
                        throw new NoSuchElementException();
                    }
                    return get(index++);
                }
            };
        }
    }

    /**
     * Represents the multiple-rules arm of an owner bucket. A single-rule bucket is represented by
     * the InterceptRule itself and requires no wrapper allocation.
     */
    final static class Rules extends RuleOrRules
    {
        private InterceptRule[] rules;
        private int size;

        Rules(InterceptRule first, InterceptRule second)
        {
            rules = new InterceptRule[4];
            rules[0] = first;
            rules[1] = second;
            size = 2;
        }

        void add(InterceptRule rule)
        {
            if (size == rules.length)
                rules = Arrays.copyOf(rules, size * 2);
            rules[size++] = rule;
        }

        void trimToSize()
        {
            if (size != rules.length)
                rules = Arrays.copyOf(rules, size);
        }

        @Override
        int size()
        {
            return size;
        }

        @Override
        InterceptRule get(int index)
        {
            if (index < 0 || index >= size)
                throw new IndexOutOfBoundsException(index);
            return rules[index];
        }
    }
}