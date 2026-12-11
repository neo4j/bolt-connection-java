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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.util.DefaultAttributeMap;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.neo4j.bolt.connection.BoltServerAddress;
import org.neo4j.bolt.connection.netty.impl.NoopLoggingProvider;
import org.neo4j.bolt.connection.netty.impl.async.connection.ChannelAttributes;
import org.neo4j.bolt.connection.netty.impl.async.inbound.InboundMessageDispatcher;
import org.neo4j.bolt.connection.netty.impl.messaging.request.GoodbyeMessage;
import org.neo4j.bolt.connection.netty.impl.messaging.v3.BoltProtocolV3;

class NetworkConnectionTest {
    @Test
    void shouldCloseChannelWhenEventLoopRejectsSeparateFlushAfterGoodbyeWrite() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        var inEventLoop = new AtomicBoolean();
        when(eventLoop.inEventLoop()).thenAnswer(ignored -> inEventLoop.get());
        stubWrite(channel, null);
        stubClose(channel);
        doAnswer(invocation -> {
                    inEventLoop.set(true);
                    try {
                        invocation.getArgument(0, Runnable.class).run();
                    } finally {
                        inEventLoop.set(false);
                    }
                    return null;
                })
                .doThrow(new RejectedExecutionException("Event loop terminated"))
                .when(eventLoop)
                .execute(any(Runnable.class));

        var close = connection.close();

        assertTrue(close.toCompletableFuture().isDone());
        assertFalse(close.toCompletableFuture().isCompletedExceptionally());
        verify(eventLoop).execute(any(Runnable.class));
        var inOrder = inOrder(channel);
        inOrder.verify(channel).writeAndFlush(GoodbyeMessage.GOODBYE);
        inOrder.verify(channel).close();
    }

    @Test
    void shouldCloseChannelWhenGoodbyeWriteFails() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        when(eventLoop.inEventLoop()).thenReturn(true);
        var writeFailure = new IllegalStateException("Write failed");
        stubWrite(channel, writeFailure);
        stubClose(channel);

        var close = connection.close();

        verify(channel).close();
        assertTrue(close.toCompletableFuture().isCompletedExceptionally());
        var failure = close.toCompletableFuture().handle((ignored, throwable) -> throwable).join();
        assertSame(writeFailure, failure);
    }

    @Test
    void shouldCloseChannelWhenGoodbyeWriteAlreadySucceeded() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        when(eventLoop.inEventLoop()).thenReturn(true);
        var writeFuture = stubWrite(channel, null);
        writeFuture.setSuccess();
        stubClose(channel);

        var close = connection.close();

        assertTrue(close.toCompletableFuture().isDone());
        assertFalse(close.toCompletableFuture().isCompletedExceptionally());
        verify(channel).close();
    }

    @Test
    void shouldCloseWithoutWaitingForPendingGoodbyeWriteSuccess() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        when(eventLoop.inEventLoop()).thenReturn(true);
        var writeFuture = stubWrite(channel, null);
        stubClose(channel);

        var close = connection.close();

        assertFalse(writeFuture.isDone());
        verify(channel).close();
        assertTrue(close.toCompletableFuture().isDone());
        assertFalse(close.toCompletableFuture().isCompletedExceptionally());

        writeFuture.setSuccess();

        assertFalse(close.toCompletableFuture().isCompletedExceptionally());
        verify(channel).close();
    }

    @Test
    void shouldNotChangeCompletedCloseWhenPendingGoodbyeWriteFails() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        when(eventLoop.inEventLoop()).thenReturn(true);
        var writeFuture = stubWrite(channel, null);
        stubClose(channel);

        var close = connection.close();

        assertFalse(writeFuture.isDone());
        assertTrue(close.toCompletableFuture().isDone());
        assertFalse(close.toCompletableFuture().isCompletedExceptionally());

        writeFuture.setFailure(new IllegalStateException("Late write failure"));

        assertFalse(close.toCompletableFuture().isCompletedExceptionally());
        verify(channel).close();
    }

    @Test
    void shouldCloseChannelWhenGoodbyeWriteThrows() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        var writeFailure = new IllegalStateException("Write failed");
        when(eventLoop.inEventLoop()).thenReturn(true);
        when(channel.writeAndFlush(any())).thenThrow(writeFailure);
        stubClose(channel);

        var close = connection.close();

        verify(channel).close();
        var failure = close.toCompletableFuture().handle((ignored, throwable) -> throwable).join();
        assertSame(writeFailure, failure);
    }

    @Test
    void shouldCompleteExceptionallyWhenSingleCloseSubmissionIsRejected() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var dispatcher = mock(InboundMessageDispatcher.class);
        var connection = newConnection(channel, eventLoop, dispatcher);
        var rejection = new RejectedExecutionException("Event loop terminated");
        when(eventLoop.inEventLoop()).thenReturn(false);
        doThrow(rejection).when(eventLoop).execute(any(Runnable.class));

        var close = connection.close();

        assertTrue(close.toCompletableFuture().isCompletedExceptionally());
        var failure = close.toCompletableFuture().handle((ignored, throwable) -> throwable).join();
        assertSame(rejection, failure);
        verifyNoInteractions(dispatcher);
        verify(channel, never()).write(any());
        verify(channel, never()).writeAndFlush(any());
        verify(channel, never()).close();
    }

    @Test
    void shouldCloseWithoutGoodbyeWhenFatalErrorOccurred() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var dispatcher = mock(InboundMessageDispatcher.class);
        var connection = newConnection(channel, eventLoop, dispatcher);
        when(eventLoop.inEventLoop()).thenReturn(true);
        when(dispatcher.fatalErrorOccurred()).thenReturn(true);
        stubClose(channel);

        var close = connection.close();

        assertTrue(close.toCompletableFuture().isDone());
        assertFalse(close.toCompletableFuture().isCompletedExceptionally());
        verify(dispatcher, never()).enqueue(any());
        verify(channel, never()).write(any());
        verify(channel, never()).writeAndFlush(any());
        verify(channel).close();
        assertTrue(ChannelAttributes.isClosing(channel));
    }

    @Test
    void shouldCompleteExceptionallyWhenCloseFailsWithoutCause() {
        var channel = mock(Channel.class);
        var eventLoop = mock(EventLoop.class);
        var connection = newConnection(channel, eventLoop);
        when(eventLoop.inEventLoop()).thenReturn(true);
        stubWrite(channel, null);
        stubClose(channel, false);

        var close = connection.close();

        assertTrue(close.toCompletableFuture().isCompletedExceptionally());
        var failure = close.toCompletableFuture().handle((ignored, throwable) -> throwable).join();
        assertInstanceOf(IllegalStateException.class, failure);
        assertEquals("Unexpected state", failure.getMessage());
    }

    private static NetworkConnection newConnection(Channel channel, EventLoop eventLoop) {
        return newConnection(channel, eventLoop, mock(InboundMessageDispatcher.class));
    }

    private static NetworkConnection newConnection(
            Channel channel, EventLoop eventLoop, InboundMessageDispatcher dispatcher) {
        var attributes = new DefaultAttributeMap();
        doAnswer(invocation -> attributes.attr(invocation.getArgument(0)))
                .when(channel)
                .attr(any());
        when(channel.eventLoop()).thenReturn(eventLoop);
        ChannelAttributes.setMessageDispatcher(channel, dispatcher);
        ChannelAttributes.setServerAgent(channel, "server");
        ChannelAttributes.setServerAddress(channel, BoltServerAddress.LOCAL_DEFAULT);
        ChannelAttributes.setProtocolVersion(channel, BoltProtocolV3.VERSION);
        return new NetworkConnection(channel, NoopLoggingProvider.INSTANCE);
    }

    private static ChannelPromise stubWrite(Channel channel, Throwable failure) {
        var writeFuture = new DefaultChannelPromise(channel, ImmediateEventExecutor.INSTANCE);
        when(channel.write(any())).thenReturn(writeFuture);
        when(channel.writeAndFlush(any())).thenReturn(writeFuture);
        if (failure != null) {
            writeFuture.setFailure(failure);
        }
        return writeFuture;
    }

    private static void stubClose(Channel channel) {
        stubClose(channel, true);
    }

    private static void stubClose(Channel channel, boolean success) {
        var closeFuture = mock(ChannelFuture.class);
        when(channel.close()).thenReturn(closeFuture);
        when(closeFuture.isSuccess()).thenReturn(success);
        when(closeFuture.addListener(any())).thenAnswer(invocation -> {
            invocation.getArgument(0, ChannelFutureListener.class).operationComplete(closeFuture);
            return closeFuture;
        });
    }
}
