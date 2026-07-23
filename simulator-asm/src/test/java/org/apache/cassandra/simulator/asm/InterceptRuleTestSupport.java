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
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import static org.apache.cassandra.simulator.asm.Flag.GLOBAL_METHODS;

abstract class InterceptRuleTestSupport
{
    static RecordingVisitor transform(Set<InterceptRule> rules)
    {
        RecordingVisitor output = new RecordingVisitor();
        InterceptRules indexedRules = InterceptRules.index(new LinkedHashSet<>(rules));
        ClassTransformer classTransformer = new ClassTransformer(Opcodes.ASM9,
                                                                 "example/Caller",
                                                                 EnumSet.of(GLOBAL_METHODS),
                                                                 null,
                                                                 null,
                                                                 null,
                                                                 null,
                                                                 indexedRules,
                                                                 ignore -> {});
        output.transformer = new GlobalMethodTransformer(EnumSet.of(GLOBAL_METHODS),
                                                         classTransformer,
                                                         Opcodes.ASM9,
                                                         "call",
                                                         output,
                                                         indexedRules);
        return output;
    }

    static final class RecordingVisitor extends MethodVisitor
    {
        final List<String> events = new ArrayList<>();
        GlobalMethodTransformer transformer;

        RecordingVisitor()
        {
            super(Opcodes.ASM9);
        }

        @Override
        public void visitLdcInsn(Object value)
        {
            events.add("ldc " + value);
        }

        @Override
        public void visitInsn(int opcode)
        {
            events.add("insn " + opcode);
        }

        @Override
        public void visitTypeInsn(int opcode, String type)
        {
            events.add("type " + opcode + ' ' + type);
        }

        @Override
        public void visitMethodInsn(int opcode, String owner, String name, String descriptor, boolean isInterface)
        {
            events.add("method " + opcode + ' ' + owner + '.' + name + descriptor + ' ' + isInterface);
        }
    }
}
