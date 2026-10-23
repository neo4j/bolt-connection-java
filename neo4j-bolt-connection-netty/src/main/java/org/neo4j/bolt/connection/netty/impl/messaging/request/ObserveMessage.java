/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.neo4j.bolt.connection.netty.impl.messaging.request;

import java.util.Map;
import org.neo4j.bolt.connection.values.Value;
import org.neo4j.bolt.connection.values.ValueFactory;

public record ObserveMessage(long messages, String traceparent, String tracestate, ValueFactory valueFactory)
        implements RequestMessage {
    public static final byte SIGNATURE = 0x62;
    private static final String NAME = "OBSERVE";

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public byte signature() {
        return SIGNATURE;
    }

    public Map<String, Value> metadata() {
        return tracestate == null ? Map.of() : Map.of("tracestate", valueFactory.value(tracestate));
    }

    @Override
    public String toString() {
        return NAME + " " + messages + " \"" + traceparent + "\" " + metadata();
    }
}
