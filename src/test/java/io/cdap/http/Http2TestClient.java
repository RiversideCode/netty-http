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

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpClientUpgradeHandler;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http2.Http2ClientUpgradeCodec;
import io.netty.handler.codec.http2.Http2ConnectionHandler;
import io.netty.handler.codec.http2.Http2Frame;
import io.netty.handler.codec.http2.Http2FrameCodec;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import io.netty.handler.codec.http2.Http2Settings;
import io.netty.handler.codec.http2.Http2SettingsFrame;
import io.netty.handler.codec.http2.Http2StreamChannel;
import io.netty.handler.codec.http2.Http2StreamChannelBootstrap;
import io.netty.handler.codec.http2.Http2StreamFrameToHttpObjectCodec;
import io.netty.handler.codec.http2.HttpConversionUtil;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import java.io.Closeable;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.annotation.Nullable;

/**
 * A minimal HTTP/2 client used by the tests. It opens a single multiplexed HTTP/2 connection (cleartext with prior
 * knowledge, or over TLS with ALPN) and exposes a blocking {@link #send} method that issues one request per HTTP/2
 * stream and returns the aggregated response.
 *
 * <p>Requests and responses are expressed as the same HTTP/1.x objects the server handlers use; Netty's
 * {@link Http2StreamFrameToHttpObjectCodec} performs the translation to and from HTTP/2 frames.
 */
public final class Http2TestClient implements Closeable {

	private final NioEventLoopGroup group;
	private final Channel connection;
	private final boolean tls;
	private final int maxContentLength;
	private final BlockingQueue<Http2Settings> serverSettings;

	private Http2TestClient(
			NioEventLoopGroup group,
			Channel connection,
			boolean tls,
			int maxContentLength,
			BlockingQueue<Http2Settings> serverSettings) {
		this.group = group;
		this.connection = connection;
		this.tls = tls;
		this.maxContentLength = maxContentLength;
		this.serverSettings = serverSettings;
	}

	/**
	 * Opens an HTTP/2 connection to the given address.
	 *
	 * @param host the host to connect to
	 * @param port the port to connect to
	 * @param sslContext the client {@link SslContext} (already configured for ALPN {@code h2}) or {@code null} for a
	 *     cleartext connection using the HTTP/2 connection preface (prior knowledge)
	 * @param maxContentLength maximum aggregated response size
	 */
	public static Http2TestClient connect(String host, int port, @Nullable SslContext sslContext, int maxContentLength)
			throws Exception {
		NioEventLoopGroup group = new NioEventLoopGroup(1);
		BlockingQueue<Http2Settings> serverSettings = new LinkedBlockingQueue<>();
		try {
			Bootstrap bootstrap = new Bootstrap()
					.group(group)
					.channel(NioSocketChannel.class)
					.remoteAddress(host, port)
					.handler(new ChannelInitializer<SocketChannel>() {
						@Override
						protected void initChannel(SocketChannel ch) {
							ChannelPipeline pipeline = ch.pipeline();
							if (sslContext != null) {
								pipeline.addLast(sslContext.newHandler(ch.alloc(), host, port));
							}
							pipeline.addLast(Http2FrameCodecBuilder.forClient().build());
							// Inbound (server-initiated/push) streams are not expected in these tests; drop them.
							pipeline.addLast(new Http2MultiplexHandler(new SimpleChannelInboundHandler<Http2Frame>() {
								@Override
								protected void channelRead0(io.netty.channel.ChannelHandlerContext ctx, Http2Frame f) {
									// no-op
								}
							}));
							// Capture the SETTINGS frame the server advertises (forwarded past the multiplex handler).
							pipeline.addLast(new SimpleChannelInboundHandler<Http2SettingsFrame>() {
								@Override
								protected void channelRead0(
										io.netty.channel.ChannelHandlerContext ctx, Http2SettingsFrame frame) {
									serverSettings.offer(frame.settings());
								}
							});
						}
					});

			Channel connection = bootstrap.connect().sync().channel();
			if (sslContext != null) {
				// Wait for the TLS handshake so the negotiated ALPN protocol is available.
				connection.pipeline().get(SslHandler.class).handshakeFuture().sync();
			}
			Http2TestClient client =
					new Http2TestClient(group, connection, sslContext != null, maxContentLength, serverSettings);
			group = null; // ownership transferred to the client
			return client;
		} finally {
			if (group != null) {
				group.shutdownGracefully();
			}
		}
	}

	/**
	 * Opens a cleartext HTTP/2 connection by first issuing an HTTP/1.1 {@code Upgrade: h2c} request.
	 */
	public static Http2TestClient upgrade(String host, int port, int maxContentLength, long timeout, TimeUnit unit)
			throws Exception {
		NioEventLoopGroup group = new NioEventLoopGroup(1);
		try {
			BlockingQueue<HttpClientUpgradeHandler.UpgradeEvent> upgradeEvents = new ArrayBlockingQueue<>(1);
			HttpClientCodec sourceCodec = new HttpClientCodec();
			Http2MultiplexHandler multiplexHandler =
					new Http2MultiplexHandler(new SimpleChannelInboundHandler<Http2Frame>() {
						@Override
						protected void channelRead0(ChannelHandlerContext ctx, Http2Frame frame) {
							// no-op
						}
					});
			Http2FrameCodec frameCodec = Http2FrameCodecBuilder.forClient().build();
			HttpClientUpgradeHandler upgradeHandler = new HttpClientUpgradeHandler(
					sourceCodec,
					new Http2ClientUpgradeCodec((Http2ConnectionHandler) frameCodec, multiplexHandler),
					maxContentLength);

			Bootstrap bootstrap = new Bootstrap()
					.group(group)
					.channel(NioSocketChannel.class)
					.remoteAddress(host, port)
					.handler(new ChannelInitializer<SocketChannel>() {
						@Override
						protected void initChannel(SocketChannel ch) {
							ChannelPipeline pipeline = ch.pipeline();
							pipeline.addLast(sourceCodec);
							pipeline.addLast(upgradeHandler);
							pipeline.addLast(new ChannelInboundHandlerAdapter() {
								@Override
								public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
									if (evt instanceof HttpClientUpgradeHandler.UpgradeEvent upgradeEvent) {
										upgradeEvents.offer(upgradeEvent);
									}
									super.userEventTriggered(ctx, evt);
								}
							});
						}
					});

			Channel connection = bootstrap.connect().sync().channel();
			FullHttpRequest upgradeRequest = new DefaultFullHttpRequest(
					io.netty.handler.codec.http.HttpVersion.HTTP_1_1, HttpMethod.GET, "/test/v1/resource?num=10");
			upgradeRequest.headers().set(HttpHeaderNames.HOST, host + ":" + port);
			connection.writeAndFlush(upgradeRequest).sync();

			HttpClientUpgradeHandler.UpgradeEvent event = waitForUpgradeResult(upgradeEvents, timeout, unit);
			if (event != HttpClientUpgradeHandler.UpgradeEvent.UPGRADE_SUCCESSFUL) {
				throw new IllegalStateException("h2c upgrade failed: " + event);
			}

			Http2TestClient client =
					new Http2TestClient(group, connection, false, maxContentLength, new LinkedBlockingQueue<>());
			group = null; // ownership transferred to the client
			return client;
		} finally {
			if (group != null) {
				group.shutdownGracefully();
			}
		}
	}

	private static HttpClientUpgradeHandler.UpgradeEvent waitForUpgradeResult(
			BlockingQueue<HttpClientUpgradeHandler.UpgradeEvent> upgradeEvents, long timeout, TimeUnit unit)
			throws InterruptedException, TimeoutException {
		long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
		while (true) {
			long remainingNanos = deadlineNanos - System.nanoTime();
			if (remainingNanos <= 0) {
				throw new TimeoutException("Timed out waiting for h2c upgrade");
			}

			HttpClientUpgradeHandler.UpgradeEvent event = upgradeEvents.poll(remainingNanos, TimeUnit.NANOSECONDS);
			if (event == null) {
				throw new TimeoutException("Timed out waiting for h2c upgrade");
			}
			if (event != HttpClientUpgradeHandler.UpgradeEvent.UPGRADE_ISSUED) {
				return event;
			}
		}
	}

	/**
	 * @return the ALPN-negotiated protocol for a TLS connection (e.g. {@code "h2"}), or {@code null} for a cleartext
	 *     connection.
	 */
	@Nullable
	public String negotiatedProtocol() {
		SslHandler sslHandler = connection.pipeline().get(SslHandler.class);
		return sslHandler == null ? null : sslHandler.applicationProtocol();
	}

	/**
	 * Waits for and returns the first {@link Http2Settings} frame the server advertised on this connection. Only
	 * populated for connections opened via {@link #connect}.
	 */
	public Http2Settings awaitServerSettings(long timeout, TimeUnit unit) throws Exception {
		Http2Settings settings = serverSettings.poll(timeout, unit);
		if (settings == null) {
			throw new TimeoutException("Timed out waiting for the server's HTTP/2 SETTINGS frame");
		}
		return settings;
	}

	/**
	 * Sends a single request on a new HTTP/2 stream and returns the aggregated response. The caller owns the returned
	 * {@link FullHttpResponse} and must release it.
	 */
	public FullHttpResponse send(FullHttpRequest request, long timeout, TimeUnit unit) throws Exception {
		// HTTP/2 requires the :scheme pseudo-header; supply it via the conversion extension header.
		request.headers().set(HttpConversionUtil.ExtensionHeaderNames.SCHEME.text(), tls ? "https" : "http");

		final BlockingQueue<FullHttpResponse> responses = new ArrayBlockingQueue<>(1);
		Http2StreamChannelBootstrap streamBootstrap = new Http2StreamChannelBootstrap(connection);
		streamBootstrap.handler(new ChannelInitializer<Channel>() {
			@Override
			protected void initChannel(Channel ch) {
				ChannelPipeline pipeline = ch.pipeline();
				pipeline.addLast(new Http2StreamFrameToHttpObjectCodec(false));
				pipeline.addLast(new HttpObjectAggregator(maxContentLength));
				pipeline.addLast(new SimpleChannelInboundHandler<FullHttpResponse>() {
					@Override
					protected void channelRead0(io.netty.channel.ChannelHandlerContext ctx, FullHttpResponse response) {
						responses.offer(response.retainedDuplicate());
					}
				});
			}
		});

		Http2StreamChannel streamChannel = streamBootstrap.open().sync().getNow();
		streamChannel.writeAndFlush(request).sync();

		FullHttpResponse response = responses.poll(timeout, unit);
		if (response == null) {
			throw new TimeoutException("Timed out waiting for HTTP/2 response");
		}
		return response;
	}

	@Override
	public void close() {
		try {
			connection.close().sync();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} finally {
			group.shutdownGracefully();
		}
	}
}
