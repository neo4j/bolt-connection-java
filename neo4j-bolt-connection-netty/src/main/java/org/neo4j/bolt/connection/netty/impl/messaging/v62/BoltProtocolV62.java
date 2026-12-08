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
package org.neo4j.bolt.connection.netty.impl.messaging.v62;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.neo4j.bolt.connection.BoltProtocolVersion;
import org.neo4j.bolt.connection.netty.impl.handlers.ObserveResponseHandler;
import org.neo4j.bolt.connection.netty.impl.messaging.BoltProtocol;
import org.neo4j.bolt.connection.netty.impl.messaging.MessageFormat;
import org.neo4j.bolt.connection.netty.impl.messaging.MessageHandler;
import org.neo4j.bolt.connection.netty.impl.messaging.request.ObserveMessage;
import org.neo4j.bolt.connection.netty.impl.messaging.v61.BoltProtocolV61;
import org.neo4j.bolt.connection.netty.impl.spi.Connection;
import org.neo4j.bolt.connection.observation.BoltExchangeObservation;
import org.neo4j.bolt.connection.values.ValueFactory;

public final class BoltProtocolV62 extends BoltProtocolV61 {
    public static final BoltProtocolVersion VERSION = new BoltProtocolVersion(6, 2);
    public static final BoltProtocol INSTANCE = new BoltProtocolV62();

    @Override
    public MessageFormat createMessageFormat() {
        return new MessageFormatV62();
    }

    @Override
    public BoltProtocolVersion version() {
        return VERSION;
    }

    @Override
    public CompletionStage<Void> observe(
            Connection connection,
            long messages,
            String traceparent,
            String tracestate,
            MessageHandler<Void> handler,
            ValueFactory valueFactory,
            BoltExchangeObservation observation) {
        var observeMessage = new ObserveMessage(messages, traceparent, tracestate, valueFactory);
        var observeFuture = new CompletableFuture<Void>();
        observeFuture.whenComplete((ignored, throwable) -> {
            if (throwable != null) {
                handler.onError(throwable);
            } else {
                observation.onSummary(observeMessage.name());
                handler.onSummary(null);
            }
        });
        var observeHandler = new ObserveResponseHandler(observeFuture);
        return connection
                .write(observeMessage, observeHandler)
                .thenAccept(message -> observation.onWrite(observeMessage.name()));
    }
}
