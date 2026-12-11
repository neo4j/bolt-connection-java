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
package org.neo4j.bolt.connection.netty.impl.async;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.util.DefaultAttributeMap;
import io.netty.util.concurrent.ImmediateEventExecutor;
import org.junit.jupiter.api.Test;
import org.neo4j.bolt.connection.BoltServerAddress;
import org.neo4j.bolt.connection.netty.impl.NoopLoggingProvider;
import org.neo4j.bolt.connection.netty.impl.async.connection.ChannelAttributes;
import org.neo4j.bolt.connection.netty.impl.async.inbound.InboundMessageDispatcher;
import org.neo4j.bolt.connection.netty.impl.messaging.request.GoodbyeMessage;
import org.neo4j.bolt.connection.netty.impl.messaging.v3.BoltProtocolV3;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;

class NetworkConnectionTest {
    @SuppressWarnings("resource")
    @Test
    void shouldCloseChannelWhenEventLoopRejectsSeparateFlushAfterGoodbyeWrite() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        var inEventLoop = new AtomicBoolean();
        given(eventLoop.inEventLoop()).willAnswer(ignored -> inEventLoop.get());
        stubWrite(channel, null);
        stubClose(channel);
        willAnswer(invocation -> {
            inEventLoop.set(true);
            try {
                invocation.getArgument(0, Runnable.class).run();
            } finally {
                inEventLoop.set(false);
            }
            return null;
        })
                .willThrow(new RejectedExecutionException("Event loop unavailable"))
                .given(eventLoop)
                .execute(any(Runnable.class));

        var close = connection.close();

        assertTrue(close.toCompletableFuture().isDone());
        assertFalse(close.toCompletableFuture().isCompletedExceptionally());
        then(eventLoop).should().execute(any(Runnable.class));
        var inOrder = inOrder(channel);
        then(channel).should(inOrder).writeAndFlush(GoodbyeMessage.GOODBYE);
        then(channel).should(inOrder).close();
    }

    @Test
    void shouldCloseChannelWhenGoodbyeWriteFails() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        given(eventLoop.inEventLoop()).willReturn(true);
        var writeFailure = new IllegalStateException("Write failed");
        stubWrite(channel, writeFailure);
        stubClose(channel);

        var close = connection.close();

        assertTrue(close.toCompletableFuture().isCompletedExceptionally());
        var failure = close.toCompletableFuture().handle((ignored, throwable) -> throwable).join();
        assertSame(writeFailure, failure);
        then(channel).should().close();
    }

    @Test
    void shouldCloseChannelWhenGoodbyeWriteAlreadySucceeded() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        given(eventLoop.inEventLoop()).willReturn(true);
        var writeFuture = stubWrite(channel, null);
        writeFuture.setSuccess();
        stubClose(channel);

        var close = connection.close();

        assertTrue(close.toCompletableFuture().isDone());
        assertFalse(close.toCompletableFuture().isCompletedExceptionally());
        then(channel).should().close();
    }

    @Test
    void shouldCloseChannelWhenGoodbyeWriteThrows() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        var writeFailure = new IllegalStateException("Write failed");
        given(eventLoop.inEventLoop()).willReturn(true);
        given(channel.writeAndFlush(any())).willThrow(writeFailure);
        stubClose(channel);

        var close = connection.close();

        var failure = close.toCompletableFuture().handle((ignored, throwable) -> throwable).join();
        assertSame(writeFailure, failure);
        then(channel).should().close();
    }

    private static NetworkConnection newConnection(Channel channel, EventLoop eventLoop) {
        var dispatcher = mock(InboundMessageDispatcher.class);
        var attributes = new DefaultAttributeMap();
        willAnswer(invocation -> attributes.attr(invocation.getArgument(0)))
                .given(channel)
                .attr(any());
        given(channel.eventLoop()).willReturn(eventLoop);
        ChannelAttributes.setMessageDispatcher(channel, dispatcher);
        ChannelAttributes.setServerAgent(channel, "server");
        ChannelAttributes.setServerAddress(channel, BoltServerAddress.LOCAL_DEFAULT);
        ChannelAttributes.setProtocolVersion(channel, BoltProtocolV3.VERSION);
        return new NetworkConnection(channel, NoopLoggingProvider.INSTANCE);
    }

    private static ChannelPromise stubWrite(Channel channel, Throwable failure) {
        var writeFuture = new DefaultChannelPromise(channel, ImmediateEventExecutor.INSTANCE);
        given(channel.write(any())).willReturn(writeFuture);
        given(channel.writeAndFlush(any())).willReturn(writeFuture);
        if (failure != null) {
            writeFuture.setFailure(failure);
        }
        return writeFuture;
    }


    private static void stubClose(Channel channel) {
        var closeFuture = mock(ChannelFuture.class);
        given(channel.close()).willReturn(closeFuture);
        given(closeFuture.isSuccess()).willReturn(true);
        given(closeFuture.addListener(any())).willAnswer(invocation -> {
            invocation.getArgument(0, ChannelFutureListener.class).operationComplete(closeFuture);
            return closeFuture;
        });
    }
}
