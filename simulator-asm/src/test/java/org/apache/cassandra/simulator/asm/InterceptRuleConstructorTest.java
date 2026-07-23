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

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.objectweb.asm.Opcodes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InterceptRuleConstructorTest extends InterceptRuleTestSupport
{
    @Test
    void matchesAllocationAndConstructorInvocation()
    {
        InterceptRule.Constructor rule = new InterceptRule.Constructor("example/Source", "example/Replacement");

        assertEquals(InterceptRule.Kind.CONSTRUCTOR, rule.kind());
        assertTrue(rule.match(Opcodes.NEW, "example/Source", null, null));
        assertTrue(rule.match(Opcodes.INVOKESPECIAL, "example/Source", "<init>", "(I)V"));
        assertFalse(rule.match(Opcodes.INVOKESPECIAL, "example/Source", "method", "()V"));
    }

    @Test
    void rewritesEveryAllocationAndInitialization()
    {
        InterceptRule.Constructor rule = new InterceptRule.Constructor("example/Source", "example/Replacement");
        RecordingVisitor output = transform(Set.of(rule));

        output.transformer.visitTypeInsn(Opcodes.NEW, "example/Source");
        output.transformer.visitMethodInsn(Opcodes.INVOKESPECIAL, "example/Source", "<init>", "(I)V", false);
        output.transformer.visitTypeInsn(Opcodes.NEW, "example/Source");
        output.transformer.visitMethodInsn(Opcodes.INVOKESPECIAL, "example/Source", "<init>", "()V", false);

        assertEquals(List.of("type " + Opcodes.NEW + " example/Replacement",
                             "method " + Opcodes.INVOKESPECIAL + " example/Replacement.<init>(I)V false",
                             "type " + Opcodes.NEW + " example/Replacement",
                             "method " + Opcodes.INVOKESPECIAL + " example/Replacement.<init>()V false"),
                     output.events);
    }
}
