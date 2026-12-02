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

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class ExpiredCellTombstoneConversionTest extends TestBaseImpl
{
    @Test
    public void iteratorCompaction() throws Throwable
    {
        run(false);
    }

    @Test
    public void cursorCompaction() throws Throwable
    {
        run(true);
    }

    private static void run(boolean cursor) throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1).withConfig(c -> c.set("cursor_compaction_enabled", cursor)).start()))
        {
            IInvokableInstance node = cluster.get(1);
            String ks = KEYSPACE;
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));

            node.executeInternal(withKeyspace("INSERT INTO %s.t (k, v) VALUES (0, 1) USING TIMESTAMP 1000 AND TTL 1"));
            node.runOnInstance(() -> Keyspace.open(ks).getColumnFamilyStore("t").forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS));
            node.executeInternal(withKeyspace("INSERT INTO %s.t (k, v) VALUES (0, 2) USING TIMESTAMP 1000 AND TTL 86400"));

            Thread.sleep(2000); // v=1 expires; v=2 has a day left
            assertRows(node.executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = 0")), row(2));

            node.runOnInstance(() -> Keyspace.open(ks).getColumnFamilyStore("t").forceMajorCompaction());
            assertRows(node.executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = 0")), row(2));
        }
    }
}
