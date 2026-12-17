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
package org.neo4j.bolt.connection.query_api.impl;

import static org.neo4j.bolt.connection.query_api.impl.FutureUtil.completionExceptionCause;
import static org.neo4j.bolt.connection.query_api.impl.HttpUtil.mapToString;

import com.fasterxml.jackson.jr.ob.JSON;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

import org.neo4j.bolt.connection.GqlStatusError;
import org.neo4j.bolt.connection.LoggingProvider;
import org.neo4j.bolt.connection.ResponseHandler;
import org.neo4j.bolt.connection.exception.BoltClientException;
import org.neo4j.bolt.connection.exception.BoltConnectionReadTimeoutException;
import org.neo4j.bolt.connection.exception.BoltException;
import org.neo4j.bolt.connection.exception.BoltFailureException;
import org.neo4j.bolt.connection.exception.BoltServiceUnavailableException;
import org.neo4j.bolt.connection.observation.HttpExchangeObservation;
import org.neo4j.bolt.connection.observation.ImmutableObservation;
import org.neo4j.bolt.connection.observation.ObservationProvider;
import org.neo4j.bolt.connection.values.ValueFactory;

abstract class AbstractMessageHandler<T> implements MessageHandler<T> {
    private final System.Logger log;
    private final HttpClient httpClient;
    private final JSON json;
    protected final ResponseHandler handler;
    protected final ValueFactory valueFactory;
    private final ObservationProvider observationProvider;

    AbstractMessageHandler(
            HttpContext httpContext,
            ResponseHandler handler,
            ValueFactory valueFactory,
            LoggingProvider logging,
            ObservationProvider observationProvider) {
        this.log = logging.getLog(getClass());
        this.httpClient = Objects.requireNonNull(httpContext.httpClient());
        this.json = Objects.requireNonNull(httpContext.json());
        this.handler = Objects.requireNonNull(handler);
        this.valueFactory = Objects.requireNonNull(valueFactory);
        this.observationProvider = Objects.requireNonNull(observationProvider);
    }

    @Override
    public CompletionStage<T> exchange(ImmutableObservation parentObservation) {
        var builder = HttpRequest.newBuilder();
        var observationParameters = newHttpRequestBuilder(builder);
        var propagationContext = new PropagationContextHandler();
        var observation = observationProvider.httpExchange(
                parentObservation,
                observationParameters.uri(),
                observationParameters.method(),
                observationParameters.uriTemplate(),
                propagationContext::handle);
        propagationContext.setHeaders(builder);
        var request = builder.build();
        observation.onHeaders(request.headers().map());
        log.log(System.Logger.Level.DEBUG, "Sending request %s".formatted(mapToString(request)));
        return httpClient
                .sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, throwable) -> {
                    if (throwable != null) {
                        log.log(
                                System.Logger.Level.DEBUG,
                                "An error occurred while sending request %s".formatted(throwable.getMessage()));
                        throwable = completionExceptionCause(throwable);
                        observation.error(throwable);
                        observation.stop();
                        if (throwable instanceof HttpTimeoutException) {
                            throw new BoltConnectionReadTimeoutException("Read timedout has been exceeded", throwable);
                        } else if (throwable instanceof IOException) {
                            throw new BoltServiceUnavailableException(
                                    "An error occurred while sending request", throwable);
                        } else {
                            throw new BoltException("An error occurred while sending request", throwable);
                        }
                    } else {
                        observation.onResponse(new Response(
                                response.statusCode(),
                                response.headers().map(),
                                switch (response.version()) {
                                    case HTTP_1_1 -> "1.1";
                                    case HTTP_2 -> "2";
                                }));
                        observation.stop();
                        log.log(System.Logger.Level.DEBUG, "Received response %s".formatted(mapToString(response)));
                        return switch (response.statusCode()) {
                            case 200, 202 -> {
                                // Query API may return an error
                                String body = response.body();
                                try {
                                    // transaction DELETE
                                    if (body == null || body.isEmpty()) {
                                        yield handleResponse(response);
                                    }
                                    var jsonObject = json.mapFrom(body);
                                    if (jsonObject != null && jsonObject.get("errors") != null) {
                                        yield handleFailureResponse(response);
                                    } else {
                                        yield handleResponse(response);
                                    }
                                } catch (IOException e) {
                                    throw new BoltClientException("Cannot parse response %s".formatted(body), e);
                                }
                            }
                            case 400, 401, 404, 500 -> handleFailureResponse(response);
                            default ->
                                throw new BoltException("An unexpected response code: " + response.statusCode(), null);
                        };
                    }
                });
    }

    protected abstract ObservationParameters newHttpRequestBuilder(HttpRequest.Builder builder);

    protected abstract T handleResponse(HttpResponse<String> response);

    protected T handleFailureResponse(HttpResponse<String> response) {
        try {
            var errorsData = json.beanFrom(ErrorsData.class, response.body());
            var error = errorsData.errors().get(0);
            var diagnosticRecord = Map.ofEntries(
                    Map.entry("CURRENT_SCHEMA", valueFactory.value("/")),
                    Map.entry("OPERATION", valueFactory.value("")),
                    Map.entry("OPERATION_CODE", valueFactory.value("0")));
            throw new BoltFailureException(
                    error.code(),
                    error.message(),
                    GqlStatusError.UNKNOWN.getStatus(),
                    GqlStatusError.UNKNOWN.getStatusDescription(error.message()),
                    diagnosticRecord,
                    null);
        } catch (IOException e) {
            throw new BoltClientException("Cannot parse %s to ErrorsData".formatted(response.body()), e);
        }
    }

    protected record ObservationParameters(URI uri, String method, String uriTemplate, String[] headers) {}

    protected record Response(int statusCode, Map<String, List<String>> headers, String httpVersion)
            implements HttpExchangeObservation.Response {}

    private static class PropagationContextHandler {
        private static final String TRACEPARENT_HEADER = "traceparent";
        private static final String TRACESTATE_HEADER = "tracestate";
        private String traceparent;
        private String tracestate;

        public synchronized void handle(String key, String value) {
            switch (key) {
                case TRACEPARENT_HEADER -> traceparent = value;
                case TRACESTATE_HEADER -> tracestate = value;
            }
        }

        public synchronized void setHeaders(HttpRequest.Builder builder) {
            if (traceparent != null) {
                builder.setHeader(TRACEPARENT_HEADER, traceparent);
                if (tracestate != null) {
                    builder.setHeader(TRACESTATE_HEADER, tracestate);
                }
            }
        }
    }
}
