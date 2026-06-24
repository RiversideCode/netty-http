/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.http;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http2.Http2Settings;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.ResourceLeakDetector;
import java.io.ByteArrayInputStream;
import java.lang.reflect.Type;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * Tests serving cleartext HTTP/2 (h2c). The server is created with {@link HttpVersion#HTTP_2} and no TLS, so it accepts
 * HTTP/2 with prior knowledge, the {@code h2c} upgrade, and plain HTTP/1.1 — all on the same port.
 */
@ResourceLock("netty-http-service")
public class Http2ServerTest {

	static {
		ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
	}

	private static final Gson GSON = new Gson();
	private static final Type STRING_MAP_TYPE = new TypeToken<Map<String, String>>() {}.getType();
	private static final int MAX_CONTENT_LENGTH = 50 * 1024 * 1024;
	private static final long TIMEOUT_SECONDS = 10;

	protected static NettyHttpService service;

	@BeforeAll
	public static void setup() throws Exception {
		service = NettyHttpService.builder("test-http2")
				.setHttpHandlers(new TestHandler())
				.setHttpChunkLimit(75 * 1024)
				.setHttpVersion(HttpVersion.HTTP_2)
				// The modifier installs a handler relative to "codec"; it must work per HTTP/2 stream as well.
				.setChannelPipelineModifier(new ChannelPipelineModifier() {
					@Override
					public void modify(io.netty.channel.ChannelPipeline pipeline) {
						pipeline.addAfter("codec", "testhandler", new TestChannelHandler());
					}
				})
				.build();
		service.start();
	}

	@AfterAll
	public static void teardown() throws Exception {
		if (service != null) {
			service.stop();
			service = null;
		}
	}

	private static String host() {
		return ((InetSocketAddress) service.getBindAddress()).getHostString();
	}

	private static int port() {
		return service.getBindAddress().getPort();
	}

	private Http2TestClient newClient() throws Exception {
		return Http2TestClient.connect(host(), port(), null, MAX_CONTENT_LENGTH);
	}

	private static FullHttpRequest req(HttpMethod method, String path) {
		return req(method, path, Unpooled.EMPTY_BUFFER);
	}

	private static FullHttpRequest req(HttpMethod method, String path, ByteBuf content) {
		FullHttpRequest request =
				new DefaultFullHttpRequest(io.netty.handler.codec.http.HttpVersion.HTTP_1_1, method, path, content);
		request.headers().set(HttpHeaderNames.HOST, host() + ":" + port());
		request.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, content.readableBytes());
		return request;
	}

	private static String body(FullHttpResponse response) {
		return response.content().toString(StandardCharsets.UTF_8);
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testGetResource() throws Exception {
		try (Http2TestClient client = newClient()) {
			FullHttpResponse response =
					client.send(req(HttpMethod.GET, "/test/v1/resource?num=10"), TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Map<String, String> map = GSON.fromJson(body(response), STRING_MAP_TYPE);
				Assertions.assertEquals("Handled get in resource end-point", map.get("status"));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testPathParam() throws Exception {
		try (Http2TestClient client = newClient()) {
			FullHttpResponse response =
					client.send(req(HttpMethod.GET, "/test/v1/tweets/42"), TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Map<String, String> map = GSON.fromJson(body(response), STRING_MAP_TYPE);
				Assertions.assertEquals("Handled get in tweets end-point, id: 42", map.get("status"));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testPostWithBody() throws Exception {
		try (Http2TestClient client = newClient()) {
			ByteBuf content = Unpooled.copiedBuffer("Hello, World", StandardCharsets.UTF_8);
			FullHttpResponse response = client.send(
					req(HttpMethod.POST, "/test/v1/facebook/1/message", content), TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Map<String, String> map = GSON.fromJson(body(response), STRING_MAP_TYPE);
				Assertions.assertEquals(
						"Handled post in tweets end-point, id: 1. Content: Hello, World", map.get("result"));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testStreamingUpload() throws Exception {
		try (Http2TestClient client = newClient()) {
			byte[] data = new byte[64 * 1024];
			FullHttpResponse response = client.send(
					req(HttpMethod.PUT, "/test/v1/stream/upload", Unpooled.wrappedBuffer(data)),
					TIMEOUT_SECONDS,
					TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Assertions.assertEquals("Uploaded:" + data.length, body(response));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testAggregatedUpload() throws Exception {
		try (Http2TestClient client = newClient()) {
			byte[] data = new byte[20 * 1024];
			FullHttpResponse response = client.send(
					req(HttpMethod.PUT, "/test/v1/aggregate/upload", Unpooled.wrappedBuffer(data)),
					TIMEOUT_SECONDS,
					TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Assertions.assertEquals("Uploaded:" + data.length, body(response));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testChunkedResponse() throws Exception {
		try (Http2TestClient client = newClient()) {
			ByteBuf content = Unpooled.copiedBuffer("Testing message", StandardCharsets.UTF_8);
			FullHttpResponse response =
					client.send(req(HttpMethod.POST, "/test/v1/chunk", content), TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Assertions.assertEquals("Testing message", body(response));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testLargeChunkedResponse() throws Exception {
		try (Http2TestClient client = newClient()) {
			// 150 chunks of 1K, larger than the 75K chunk limit, so it streams across multiple DATA frames.
			FullHttpResponse response = client.send(
					req(HttpMethod.GET, "/test/v1/largeChunk?s=1024&n=150"), TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Assertions.assertEquals(150 * 1024, response.content().readableBytes());
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testSendFile() throws Exception {
		// Exercises HttpResponder.sendFile over HTTP/2: must use chunked file transfer, not FileRegion zero-copy.
		java.io.File file = java.io.File.createTempFile("http2-sendfile", ".txt");
		file.deleteOnExit();
		try (Http2TestClient client = newClient()) {
			ByteBuf content = Unpooled.copiedBuffer("file-content-over-h2", StandardCharsets.UTF_8);
			FullHttpRequest request = req(HttpMethod.POST, "/test/v1/stream/file", content);
			request.headers().set("File-Path", file.getAbsolutePath());
			FullHttpResponse response = client.send(request, TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Assertions.assertEquals("file-content-over-h2", body(response));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testNotFound() throws Exception {
		try (Http2TestClient client = newClient()) {
			FullHttpResponse response =
					client.send(req(HttpMethod.GET, "/test/v1/does-not-exist"), TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.NOT_FOUND, response.status());
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testCompressedResponse() throws Exception {
		try (Http2TestClient client = newClient()) {
			FullHttpRequest request = req(HttpMethod.GET, "/test/v1/compressResponse?message=Testing+message");
			request.headers().set(HttpHeaderNames.ACCEPT_ENCODING, HttpHeaderValues.GZIP);
			FullHttpResponse response = client.send(request, TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Assertions.assertEquals("gzip", response.headers().get(HttpHeaderNames.CONTENT_ENCODING));
				byte[] compressed = new byte[response.content().readableBytes()];
				response.content().getBytes(response.content().readerIndex(), compressed);
				try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
					Assertions.assertEquals("Testing message", new String(gis.readAllBytes(), StandardCharsets.UTF_8));
				}
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testPipelineModifierAppliedPerStream() throws Exception {
		// The ChannelPipelineModifier added a handler that stamps a header onto every response. Verify it runs for
		// each HTTP/2 stream.
		try (Http2TestClient client = newClient()) {
			FullHttpResponse response =
					client.send(req(HttpMethod.GET, "/test/v1/tweets/1"), TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(
						TestChannelHandler.HEADER_VALUE, response.headers().get(TestChannelHandler.HEADER_FIELD));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = 30, unit = TimeUnit.SECONDS)
	public void testConcurrentMultiplexedStreams() throws Exception {
		// Issue many requests concurrently over a single HTTP/2 connection to exercise stream multiplexing.
		int requestCount = 50;
		try (Http2TestClient client = newClient()) {
			ExecutorService executor = Executors.newFixedThreadPool(16);
			try {
				List<Future<String>> futures = new ArrayList<>();
				for (int i = 0; i < requestCount; i++) {
					final int id = i;
					futures.add(executor.submit((Callable<String>) () -> {
						FullHttpResponse response = client.send(
								req(HttpMethod.GET, "/test/v1/tweets/" + id), TIMEOUT_SECONDS, TimeUnit.SECONDS);
						try {
							Assertions.assertEquals(HttpResponseStatus.OK, response.status());
							return GSON.<Map<String, String>>fromJson(body(response), STRING_MAP_TYPE)
									.get("status");
						} finally {
							ReferenceCountUtil.release(response);
						}
					}));
				}
				for (int i = 0; i < requestCount; i++) {
					Assertions.assertEquals(
							"Handled get in tweets end-point, id: " + i,
							futures.get(i).get());
				}
			} finally {
				executor.shutdownNow();
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testHttp1ClientBackwardCompatible() throws Exception {
		// An HTTP/1.1 client must keep working against an HTTP/2-enabled cleartext server (the cleartext fallback).
		URI uri = URI.create("http://" + host() + ":" + port() + "/test/v1/resource?num=10");
		HttpURLConnection urlConn = (HttpURLConnection) uri.toURL().openConnection();
		try {
			urlConn.setRequestMethod("GET");
			Assertions.assertEquals(200, urlConn.getResponseCode());
			String content = new String(urlConn.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
			Map<String, String> map = GSON.fromJson(content, STRING_MAP_TYPE);
			Assertions.assertEquals("Handled get in resource end-point", map.get("status"));
		} finally {
			urlConn.disconnect();
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testH2cUpgrade() throws Exception {
		try (Http2TestClient client =
				Http2TestClient.upgrade(host(), port(), MAX_CONTENT_LENGTH, TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
			FullHttpResponse response =
					client.send(req(HttpMethod.GET, "/test/v1/tweets/42"), TIMEOUT_SECONDS, TimeUnit.SECONDS);
			try {
				Assertions.assertEquals(HttpResponseStatus.OK, response.status());
				Map<String, String> map = GSON.fromJson(body(response), STRING_MAP_TYPE);
				Assertions.assertEquals("Handled get in tweets end-point, id: 42", map.get("status"));
			} finally {
				ReferenceCountUtil.release(response);
			}
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testDefaultMaxConcurrentStreamsAdvertised() throws Exception {
		// With no explicit HTTP/2 settings, the server must advertise a bounded SETTINGS_MAX_CONCURRENT_STREAMS so a
		// single connection cannot open an unbounded number of streams.
		try (Http2TestClient client = newClient()) {
			Http2Settings settings = client.awaitServerSettings(TIMEOUT_SECONDS, TimeUnit.SECONDS);
			Assertions.assertEquals(
					NettyHttpService.Builder.DEFAULT_HTTP2_MAX_CONCURRENT_STREAMS,
					settings.maxConcurrentStreams().longValue());
		}
	}

	@Test
	@Timeout(value = TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
	public void testCustomHttp2SettingsAdvertised() throws Exception {
		// A service configured with custom Http2Settings must advertise them to clients.
		NettyHttpService customService = NettyHttpService.builder("test-http2-settings")
				.setHttpHandlers(new TestHandler())
				.setHttpVersion(HttpVersion.HTTP_2)
				.setHttp2Settings(new Http2Settings().maxConcurrentStreams(5))
				.build();
		customService.start();
		try {
			String host = ((InetSocketAddress) customService.getBindAddress()).getHostString();
			int port = customService.getBindAddress().getPort();
			try (Http2TestClient client = Http2TestClient.connect(host, port, null, MAX_CONTENT_LENGTH)) {
				Http2Settings settings = client.awaitServerSettings(TIMEOUT_SECONDS, TimeUnit.SECONDS);
				Assertions.assertEquals(5L, settings.maxConcurrentStreams().longValue());
			}
		} finally {
			customService.stop();
		}
	}
}
