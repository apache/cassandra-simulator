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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InterceptRuleMethodCallTest extends InterceptRuleTestSupport
{
    @Test
    void matchesOnlyInstanceInvocations()
    {
        InterceptRule.MethodCall rule = new InterceptRule.MethodCall("example/Source", "add", "(I)I",
                                                                     "example/Redirect", "(Lexample/Source;I)I");

        assertEquals(InterceptRule.Kind.METHOD_CALL, rule.kind());
        assertTrue(rule.match(Opcodes.INVOKEVIRTUAL, "example/Source", "add", "(I)I"));
        assertTrue(rule.match(Opcodes.INVOKEINTERFACE, "example/Source", "add", "(I)I"));
        assertFalse(rule.match(Opcodes.INVOKESTATIC, "example/Source", "add", "(I)I"));
    }

    @Test
    void requiresTheTargetDescriptorToPrependTheReceiver()
    {
        assertThrows(IllegalArgumentException.class,
                     () -> new InterceptRule.MethodCall("example/Source", "add", "(I)I",
                                                        "example/Redirect", "(I)I"));
    }

    @Test
    void consumesOriginalReceiverAsFirstStaticArgument()
    {
        InterceptRule.MethodCall rule = new InterceptRule.MethodCall("example/Source", "add", "(I)I",
                                                                     "example/Redirect", "(Lexample/Source;I)I");
        RecordingVisitor output = transform(Set.of(rule));

        output.transformer.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "example/Source", "add", "(I)I", false);

        assertEquals(List.of("method " + Opcodes.INVOKESTATIC
                             + " example/Redirect.add(Lexample/Source;I)I false"),
                     output.events);
    }
}
