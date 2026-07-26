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

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InterceptRulesTest
{
    @Test
    void usesRuleItselfForSingleRuleOwner()
    {
        InterceptRule rule = new InterceptRule.Constructor("example/Source", "example/Replacement");
        InterceptRules rules = InterceptRules.index(new LinkedHashSet<>(List.of(rule)));

        InterceptRules.RuleOrRules bucket = rules.forSourceOwner("example/Source");
        assertSame(rule, bucket);
        assertEquals(List.of(rule), copyOf(bucket));
        assertNull(rules.forSourceOwner("example/Other"));
    }

    @Test
    void usesOneArrayBackedBucketForMultipleRulesAndPreservesOrder()
    {
        InterceptRule first = InterceptRule.FactoryMethod.make("example/Factory", "create", "()Ljava/lang/Object;");
        InterceptRule second = InterceptRule.FactoryMethod.make("example/Factory", "create", "(I)Ljava/lang/Object;");
        InterceptRule third = new InterceptRule.StaticMethodCall("example/Factory", "reset", "()V", "example/Redirect");
        InterceptRules rules = InterceptRules.index(new LinkedHashSet<>(List.of(first, second, third)));

        InterceptRules.RuleOrRules bucket = rules.forSourceOwner("example/Factory");
        assertTrue(bucket instanceof InterceptRules.Rules);
        assertEquals(List.of(first, second, third), copyOf(bucket));
    }

    private static List<InterceptRule> copyOf(InterceptRules.RuleOrRules bucket)
    {
        List<InterceptRule> rules = new ArrayList<>();
        for (InterceptRule rule : bucket)
            rules.add(rule);
        return rules;
    }
}
