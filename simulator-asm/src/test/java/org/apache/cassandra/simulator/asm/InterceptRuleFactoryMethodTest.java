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

class InterceptRuleFactoryMethodTest extends InterceptRuleTestSupport
{
    @Test
    void matchesOnlyTheConfiguredStaticInvocation()
    {
        InterceptRule.FactoryMethod rule = InterceptRule.FactoryMethod.make("example/Factory", "create", "(I)Lexample/Source;");

        assertEquals(InterceptRule.Kind.FACTORY_METHOD, rule.kind());
        assertTrue(rule.match(Opcodes.INVOKESTATIC, "example/Factory", "create", "(I)Lexample/Source;"));
        assertFalse(rule.match(Opcodes.INVOKESTATIC, "example/Factory", "create", "()Lexample/Source;"));
        assertFalse(rule.match(Opcodes.INVOKEVIRTUAL, "example/Factory", "create", "(I)Lexample/Source;"));
    }

    @Test
    void emitsDispatcherAndReturnCast()
    {
        InterceptRule.FactoryMethod rule = InterceptRule.FactoryMethod.make("example/Factory", "create", "(I)Lexample/Source;");
        RecordingVisitor output = transform(Set.of(rule));

        output.transformer.visitMethodInsn(Opcodes.INVOKESTATIC,
                                           "example/Factory",
                                           "create",
                                           "(I)Lexample/Source;",
                                           false);

        assertEquals(List.of("ldc example/Factory.create",
                             "insn " + Opcodes.SWAP,
                             "method " + Opcodes.INVOKESTATIC
                             + " org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global.dispatchIntArg"
                             + "(Ljava/lang/String;I)Ljava/lang/Object; false",
                             "type " + Opcodes.CHECKCAST + " example/Source"),
                     output.events);
    }
}
