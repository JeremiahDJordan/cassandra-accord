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

package accord.local;

import java.util.concurrent.ExecutionException;

import accord.primitives.Ranges;

import static accord.utils.async.AsyncChainUtils.getUninterruptibly;

public class RefuseRequests
{
    /**
     * Refuse all requests, as when a command store begins to rebootstrap
     */
    public static void refuse(Node node, Ranges ranges) throws ExecutionException
    {
        for (CommandStore store : node.commandStores().all())
            getUninterruptibly(store.execute((ExecutionContext.Empty) () -> "Refuse", safeStore -> store.unsafeRefuseRequests(safeStore, ranges)));
    }
}
