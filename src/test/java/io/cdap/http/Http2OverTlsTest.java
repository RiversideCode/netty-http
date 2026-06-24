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
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http2.Http2SecurityUtil;
import io.netty.handler.ssl.ApplicationProtocolConfig;
import io.netty.handler.ssl.ApplicationProtocolConfig.Protocol;
import io.netty.handler.ssl.ApplicationProtocolConfig.SelectedListenerFailureBehavior;
import io.netty.handler.ssl.ApplicationProtocolConfig.SelectorFailureBehavior;
import io.netty.handler.ssl.ApplicationProtocolNames;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.SupportedCipherSuiteFilter;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.ResourceLeakDetector;
import java.io.InputStream;
import java.lang.reflect.Type;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * Tests serving HTTP/2 over TLS. The server is created with {@link HttpVersion#HTTP_2} and SSL enabled, so the protocol
 * is negotiated through ALPN: clients advertising {@code h2} get HTTP/2, and everything else (including the JDK's
 * {@link HttpsURLConnection}) falls back to HTTP/1.1 — on the same port.
 */
@ResourceLock("netty-http-service")
public class Http2OverTlsTest {

	static {
		ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
	}

	private static final Gson GSON = new Gson();
	private static final Type STRING_MAP_TYPE = new TypeToken<Map<String, String>>() {}.getType();
	private static final int MAX_CONTENT_LENGTH = 10 * 1024 * 1024;
	private static final long TIMEOUT_SECONDS = 10;

	@TempDir
	static Path tempDir;

	private static NettyHttpService service;
	private static SslContext clientSslContext;

	@BeforeAll
	public static void setup() throws Exception {
		Path keyStore = tempDir.resolve("cert.jks");
		try (InputStream is = Http2OverTlsTest.class.getClassLoader().getResourceAsStream("cert.jks")) {
			Files.copy(is, keyStore, StandardCopyOption.REPLACE_EXISTING);
		}

		service = NettyHttpService.builder("test-http2-tls")
				.setHttpHandlers(new TestHandler())
				.setHttpChunkLimit(75 * 1024)
				.setHttpVersion(HttpVersion.HTTP_2)
				.enableSSL(SSLConfig.builder(keyStore.toFile(), "secret")
						.setCertificatePassword("secret")
						.build())
				.build();
		service.start();

		SslProvider provider = SslProvider.isAlpnSupported(SslProvider.OPENSSL) ? SslProvider.OPENSSL : SslProvider.JDK;
		clientSslContext = SslContextBuilder.forClient()
				.sslProvider(provider)
				.ciphers(Http2SecurityUtil.CIPHERS, SupportedCipherSuiteFilter.INSTANCE)
				.trustManager(InsecureTrustManagerFactory.INSTANCE)
				.applicationProtocolConfig(new ApplicationProtocolConfig(
						Protocol.ALPN,
						SelectorFailureBehavior.NO_ADVERTISE,
						SelectedListenerFailureBehavior.ACCEPT,
						ApplicationProtocolNames.HTTP_2,
						ApplicationProtocolNames.HTTP_1_1))
				.build();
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
		return Http2TestClient.connect(host(), port(), clientSslContext, MAX_CONTENT_LENGTH);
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
	public void testAlpnNegotiatesH2() throws Exception {
		try (Http2TestClient client = newClient()) {
			Assertions.assertEquals(ApplicationProtocolNames.HTTP_2, client.negotiatedProtocol());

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
	public void testPostWithBodyOverH2() throws Exception {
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
	public void testLargeChunkedResponseOverH2() throws Exception {
		try (Http2TestClient client = newClient()) {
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
	@Timeout(value = 30, unit = TimeUnit.SECONDS)
	public void testConcurrentStreamsOverH2() throws Exception {
		int requestCount = 40;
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
	public void testHttp1ClientOverTlsBackwardCompatible() throws Exception {
		// The JDK HttpsURLConnection does not advertise ALPN h2, so ALPN must fall back to HTTP/1.1.
		SSLClientContext sslClientContext = new SSLClientContext();
		HttpsURLConnection.setDefaultSSLSocketFactory(
				sslClientContext.getClientContext().getSocketFactory());
		HttpsURLConnection.setDefaultHostnameVerifier(new HostnameVerifier() {
			@Override
			public boolean verify(String hostname, SSLSession session) {
				return true;
			}
		});

		URL url = new URL("https://" + host() + ":" + port() + "/test/v1/resource?num=10");
		HttpsURLConnection urlConn = (HttpsURLConnection) url.openConnection();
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
}
