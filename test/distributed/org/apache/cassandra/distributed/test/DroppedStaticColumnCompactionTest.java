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

package org.apache.cassandra.distributed.test;

import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.service.ClientState;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesNoArguments;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class DroppedStaticColumnCompactionTest extends TestBaseImpl
{
    @Test
    public void staticCellNewerThanTheDropSurvivesCompaction() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(c -> c.set("cursor_compaction_enabled", false))
                                           .withInstanceInitializer(BB::install)
                                           .start(), 3))
        {
            String ks = KEYSPACE;
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck))"));
            cluster.forEach(node -> node.runOnInstance(() -> Keyspace.open(ks).getColumnFamilyStore("t").disableAutoCompaction()));

            // Node 2's clock is skewed to be 1 minute ahead
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.t (pk, s) VALUES (0, 8)"), ALL);
            cluster.forEach(node -> node.flush(ks));

            cluster.schemaChange(withKeyspace("ALTER TABLE %s.t DROP s"), false, cluster.get(1));
            cluster.forEach(node -> node.forceCompact(ks, "t"));

            cluster.schemaChange(withKeyspace("ALTER TABLE %s.t ADD s int static"));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT s FROM %s.t WHERE pk = 0"), ALL), row(8));
        }
    }

    public static class BB
    {
        private static final long SKEW_MICROS = TimeUnit.MINUTES.toMicros(1);

        public static void install(ClassLoader cl, Integer node)
        {
            if (node != 2)
                return;
            new ByteBuddy().rebase(ClientState.class)
                           .method(named("getTimestamp").and(takesNoArguments()))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static long getTimestamp(@SuperCall Callable<Long> zuper) throws Exception
        {
            return zuper.call() + SKEW_MICROS;
        }
    }
}
