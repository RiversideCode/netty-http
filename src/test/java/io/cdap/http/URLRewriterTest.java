/*
 * Copyright © 2014-2019 Cask Data, Inc.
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
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpContentCompressor;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Test URLRewriter.
 */
public class URLRewriterTest {
	private static final Gson GSON = new Gson();

	private static String hostname = "127.0.0.1";
	private static NettyHttpService service;
	private static URI baseURI;

	@BeforeAll
	public static void setup() throws Exception {

		NettyHttpService.Builder builder = NettyHttpService.builder("test-url-rewrite");
		builder.setHttpHandlers(new TestHandler());
		builder.setUrlRewriter(new TestURLRewriter());
		builder.setHost(hostname);

		service = builder.build();
		service.start();
		int port = service.getBindAddress().getPort();

		baseURI = URI.create(String.format("http://%s:%d", hostname, port));
	}

	@AfterAll
	public static void teardown() throws Exception {
		service.stop();
	}

	@Test
	public void testUrlRewrite() throws Exception {
		int status = doGet("/rewrite/test/v1/resource");
		Assertions.assertEquals(HttpResponseStatus.OK.code(), status);

		HttpURLConnection urlConn = request("/rewrite/test/v1/tweets/7648", HttpMethod.PUT);
		Assertions.assertEquals(HttpResponseStatus.OK.code(), urlConn.getResponseCode());
		Map<String, String> stringMap =
				GSON.fromJson(getContent(urlConn), new TypeToken<Map<String, String>>() {}.getType());
		Assertions.assertEquals(
				Collections.singletonMap("status", "Handled put in tweets end-point, id: 7648"), stringMap);

		urlConn.disconnect();
	}

	@Test
	public void testUrlRewriteNormalize() throws Exception {
		int status = doGet("/rewrite//test/v1//resource");
		Assertions.assertEquals(HttpResponseStatus.OK.code(), status);
	}

	@Test
	public void testRegularCall() throws Exception {
		int status = doGet("/test/v1/resource");
		Assertions.assertEquals(HttpResponseStatus.OK.code(), status);
	}

	@Test
	public void testUrlRewriteUnknownPath() throws Exception {
		int status = doGet("/rewrite/unknown/test/v1/resource");
		Assertions.assertEquals(HttpResponseStatus.NOT_FOUND.code(), status);
	}

	@Test
	public void testUrlRewriteRedirect() throws Exception {
		int status = doGet("/redirect/test/v1/resource");
		Assertions.assertEquals(HttpResponseStatus.OK.code(), status);
	}

	@Test
	public void testCustomEventLoopGroupsAndChannelClass() throws Exception {
		AtomicInteger bossGroupCreated = new AtomicInteger();
		AtomicInteger workerGroupCreated = new AtomicInteger();

		NettyHttpService customService = NettyHttpService.builder("test-custom-event-loop")
				.setHost(hostname)
				.setHttpHandlers(new TestHandler())
				.setChannelClass(NioServerSocketChannel.class)
				.setBossEventLoopGroupFactory((threadPoolSize, threadFactory) -> {
					bossGroupCreated.incrementAndGet();
					return new NioEventLoopGroup(threadPoolSize, threadFactory);
				})
				.setWorkerEventLoopGroupFactory((threadPoolSize, threadFactory) -> {
					workerGroupCreated.incrementAndGet();
					return new NioEventLoopGroup(threadPoolSize, threadFactory);
				})
				.build();

		try {
			customService.start();
			URI customBaseURI = URI.create(String.format(
					"http://%s:%d", hostname, customService.getBindAddress().getPort()));

			Assertions.assertEquals(HttpResponseStatus.OK.code(), doGet(customBaseURI, "/test/v1/resource"));
			Assertions.assertEquals(1, bossGroupCreated.get());
			Assertions.assertEquals(1, workerGroupCreated.get());
		} finally {
			customService.stop();
		}
	}

	@Test
	public void testCustomHttpPipelineHandlers() throws Exception {
		AtomicInteger codecCreated = new AtomicInteger();
		AtomicInteger compressorCreated = new AtomicInteger();
		AtomicInteger aggregatorCreated = new AtomicInteger();

		NettyHttpService customService = NettyHttpService.builder("test-custom-pipeline")
				.setHost(hostname)
				.setHttpHandlers(new TestHandler())
				.setHttpServerCodecFactory(() -> {
					codecCreated.incrementAndGet();
					return new HttpServerCodec(16384, 8192, 8192);
				})
				.setHttpContentCompressorFactory(() -> {
					compressorCreated.incrementAndGet();
					return new HttpContentCompressor();
				})
				.setHttpObjectAggregatorFactory(() -> {
					aggregatorCreated.incrementAndGet();
					return new HttpObjectAggregator(1024 * 1024);
				})
				.build();

		try {
			customService.start();
			URI customBaseURI = URI.create(String.format(
					"http://%s:%d", hostname, customService.getBindAddress().getPort()));

			Assertions.assertEquals(HttpResponseStatus.OK.code(), doGet(customBaseURI, "/test/v1/resource"));
			Assertions.assertTrue(codecCreated.get() > 0);
			Assertions.assertTrue(compressorCreated.get() > 0);
			Assertions.assertTrue(aggregatorCreated.get() > 0);
		} finally {
			customService.stop();
		}
	}

	private static class TestURLRewriter implements URLRewriter {
		@Override
		public boolean rewrite(HttpRequest request, HttpResponder responder) {
			if (request.uri().startsWith("/rewrite/")) {
				request.setUri(request.uri().replace("/rewrite/", "/"));
			}

			if (request.uri().startsWith("/redirect/")) {
				responder.sendStatus(
						HttpResponseStatus.MOVED_PERMANENTLY,
						new DefaultHttpHeaders()
								.set(HttpHeaderNames.LOCATION, request.uri().replace("/redirect/", "/rewrite/")));
				return false;
			}
			return true;
		}
	}

	private static int doGet(String resource) throws Exception {
		return doGet(resource, Collections.<String, String>emptyMap());
	}

	private static int doGet(String resource, @Nullable Map<String, String> headers) throws Exception {
		return doGet(baseURI, resource, headers);
	}

	private static int doGet(URI uri, String resource) throws Exception {
		return doGet(uri, resource, Collections.<String, String>emptyMap());
	}

	private static int doGet(URI uri, String resource, @Nullable Map<String, String> headers) throws Exception {
		URL url = uri.resolve(resource).toURL();
		HttpURLConnection urlConn = (HttpURLConnection) url.openConnection();
		try {
			if (headers != null) {
				for (Map.Entry<String, String> entry : headers.entrySet()) {
					urlConn.setRequestProperty(entry.getKey(), entry.getValue());
				}
			}
			return urlConn.getResponseCode();
		} finally {
			urlConn.disconnect();
		}
	}

	private HttpURLConnection request(String path, HttpMethod method) throws IOException {
		URL url = baseURI.resolve(path).toURL();
		HttpURLConnection urlConn = (HttpURLConnection) url.openConnection();
		if (method == HttpMethod.POST || method == HttpMethod.PUT) {
			urlConn.setDoOutput(true);
		}
		urlConn.setRequestMethod(method.name());

		return urlConn;
	}

	private String getContent(HttpURLConnection urlConn) throws IOException {
		ByteBuf buffer = Unpooled.buffer();
		InputStream is = urlConn.getInputStream();
		while (buffer.writeBytes(is, 1024) > 0) {
			// no-op
		}
		return buffer.toString(StandardCharsets.UTF_8);
	}
}
