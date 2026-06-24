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

import io.cdap.http.internal.BasicHandlerContext;
import io.cdap.http.internal.ForwardingEventExecutorGroup;
import io.cdap.http.internal.ForwardingOrderedEventExecutor;
import io.cdap.http.internal.HttpDispatcher;
import io.cdap.http.internal.HttpResourceHandler;
import io.cdap.http.internal.NonStickyEventExecutorGroup;
import io.cdap.http.internal.RequestRouter;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.ServerChannel;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.http.HttpContentCompressor;
import io.netty.handler.codec.http.HttpMessage;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpServerKeepAliveHandler;
import io.netty.handler.codec.http.HttpServerUpgradeHandler;
import io.netty.handler.codec.http2.Http2CodecUtil;
import io.netty.handler.codec.http2.Http2FrameCodec;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import io.netty.handler.codec.http2.Http2ServerUpgradeCodec;
import io.netty.handler.codec.http2.Http2Settings;
import io.netty.handler.codec.http2.Http2StreamFrameToHttpObjectCodec;
import io.netty.handler.ssl.ApplicationProtocolNames;
import io.netty.handler.ssl.ApplicationProtocolNegotiationHandler;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.util.AsciiString;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.EventExecutorGroup;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ImmediateEventExecutor;
import io.netty.util.concurrent.OrderedEventExecutor;
import io.netty.util.concurrent.UnorderedThreadPoolEventExecutor;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Webservice implemented using the netty framework. Implements Guava's Service interface to manage the states
 * of the webservice.
 */
public final class NettyHttpService {

	private static final Logger LOG = LoggerFactory.getLogger(NettyHttpService.class);

	private enum State {
		NOT_STARTED,
		RUNNING,
		STOPPED,
		FAILED
	}

	private final String serviceName;
	private final int bossThreadPoolSize;
	private final int workerThreadPoolSize;
	private final EventLoopGroupFactory bossEventLoopGroupFactory;
	private final EventLoopGroupFactory workerEventLoopGroupFactory;
	private final Class<? extends ServerChannel> channelClass;
	private final int execThreadPoolSize;
	private final long execThreadKeepAliveSecs;
	private final Map<ChannelOption, Object> channelConfigs;
	private final Map<ChannelOption, Object> childChannelConfigs;
	private final RejectedExecutionHandler rejectedExecutionHandler;
	private final HandlerContext handlerContext;
	private final HttpResourceHandler resourceHandler;
	private final ChannelPipelineModifier pipelineModifier;
	private final ChannelHandlerFactory httpServerCodecFactory;
	private final ChannelHandlerFactory httpContentCompressorFactory;
	private final ChannelHandlerFactory httpObjectAggregatorFactory;
	private final int httpChunkLimit;
	private final SSLHandlerFactory sslHandlerFactory;
	private final HttpVersion httpVersion;
	private final Http2Settings http2Settings;

	private State state;
	private ServerBootstrap bootstrap;
	private ChannelGroup channelGroup;
	private EventExecutorGroup eventExecutorGroup;
	private InetSocketAddress bindAddress;

	/**
	 * Initialize NettyHttpService. Also includes SSL implementation.
	 *
	 * @param serviceName name of this service. Threads created for this service will be prefixed with the given name.
	 * @param bindAddress Address for the service to bind to.
	 * @param bossThreadPoolSize Size of the boss thread pool.
	 * @param workerThreadPoolSize Size of the worker thread pool.
	 * @param execThreadPoolSize Size of the thread pool for the executor.
	 * @param execThreadKeepAliveSecs maximum time that excess idle threads will wait for new tasks before terminating.
	 * @param channelConfigs Configurations for the server socket channel.
	 * @param rejectedExecutionHandler rejection policy for executor.
	 * @param urlRewriter URLRewriter to rewrite incoming URLs.
	 * @param httpHandlers HttpHandlers to handle the calls.
	 * @param handlerHooks Hooks to be called before/after request processing by httpHandlers.
	 * @param pipelineModifier Function used to modify the pipeline.
	 * @param sslHandlerFactory Object used to share SSL certificate details
	 * @param exceptionHandler Handles exceptions from calling handler methods
	 * @param authHandler Handles authentication and authorization
	 */
	private NettyHttpService(
			String serviceName,
			InetSocketAddress bindAddress,
			int bossThreadPoolSize,
			int workerThreadPoolSize,
			EventLoopGroupFactory bossEventLoopGroupFactory,
			EventLoopGroupFactory workerEventLoopGroupFactory,
			Class<? extends ServerChannel> channelClass,
			int execThreadPoolSize,
			long execThreadKeepAliveSecs,
			Map<ChannelOption, Object> channelConfigs,
			Map<ChannelOption, Object> childChannelConfigs,
			RejectedExecutionHandler rejectedExecutionHandler,
			URLRewriter urlRewriter,
			Iterable<? extends HttpHandler> httpHandlers,
			Iterable<? extends HandlerHook> handlerHooks,
			int httpChunkLimit,
			ChannelPipelineModifier pipelineModifier,
			ChannelHandlerFactory httpServerCodecFactory,
			ChannelHandlerFactory httpContentCompressorFactory,
			ChannelHandlerFactory httpObjectAggregatorFactory,
			SSLHandlerFactory sslHandlerFactory,
			HttpVersion httpVersion,
			Http2Settings http2Settings,
			ExceptionHandler exceptionHandler,
			AuthHandler authHandler) {
		this.serviceName = serviceName;
		this.bindAddress = bindAddress;
		this.bossThreadPoolSize = bossThreadPoolSize;
		this.workerThreadPoolSize = workerThreadPoolSize;
		this.bossEventLoopGroupFactory = bossEventLoopGroupFactory;
		this.workerEventLoopGroupFactory = workerEventLoopGroupFactory;
		this.channelClass = channelClass;
		this.execThreadPoolSize = execThreadPoolSize;
		this.execThreadKeepAliveSecs = execThreadKeepAliveSecs;
		this.channelConfigs = new HashMap<>(channelConfigs);
		this.childChannelConfigs = new HashMap<>(childChannelConfigs);
		this.rejectedExecutionHandler = rejectedExecutionHandler;
		this.resourceHandler =
				new HttpResourceHandler(httpHandlers, handlerHooks, urlRewriter, exceptionHandler, authHandler);
		this.handlerContext = new BasicHandlerContext(this.resourceHandler);
		this.httpChunkLimit = httpChunkLimit;
		this.pipelineModifier = pipelineModifier;
		this.httpServerCodecFactory = httpServerCodecFactory;
		this.httpContentCompressorFactory = httpContentCompressorFactory;
		this.httpObjectAggregatorFactory = httpObjectAggregatorFactory;
		this.sslHandlerFactory = sslHandlerFactory;
		this.httpVersion = httpVersion;
		this.http2Settings = http2Settings;
		this.state = State.NOT_STARTED;
	}

	/**
	 * Creates a {@link Builder} for creating new instance of {@link NettyHttpService}.
	 *
	 * @param serviceName name of the http service. The name will be used to name threads created for the service.
	 * @return builder for creating a NettyHttpService
	 */
	public static Builder builder(String serviceName) {
		return new Builder(serviceName);
	}

	/**
	 * Factory for creating {@link EventLoopGroup}s used by the server bootstrap.
	 */
	public interface EventLoopGroupFactory {

		/**
		 * Creates a new {@link EventLoopGroup}.
		 *
		 * @param threadPoolSize size of the event loop group thread pool
		 * @param threadFactory factory to use for creating event loop threads
		 * @return a new {@link EventLoopGroup}
		 */
		EventLoopGroup create(int threadPoolSize, ThreadFactory threadFactory);
	}

	/**
	 * Factory for creating {@link ChannelHandler}s used by the server channel pipeline.
	 */
	public interface ChannelHandlerFactory {

		/**
		 * Creates a new {@link ChannelHandler}.
		 *
		 * @return a new {@link ChannelHandler}
		 */
		ChannelHandler create();
	}

	/**
	 * Starts the HTTP service.
	 *
	 * @throws Exception if the service failed to started
	 */
	public synchronized void start() throws Exception {
		if (state == State.RUNNING) {
			LOG.debug("Ignore start() call on HTTP service {} since it has already been started.", serviceName);
			return;
		}
		if (state != State.NOT_STARTED) {
			if (state == State.STOPPED) {
				throw new IllegalStateException(
						"Cannot start the HTTP service " + serviceName + " again since it has been stopped");
			}
			throw new IllegalStateException(
					"Cannot start the HTTP service " + serviceName + " because it was failed earlier");
		}

		try {
			LOG.info("Starting HTTP Service {} at address {}", serviceName, bindAddress);
			channelGroup = new DefaultChannelGroup(ImmediateEventExecutor.INSTANCE);
			resourceHandler.init(handlerContext);
			eventExecutorGroup = createEventExecutorGroup(execThreadPoolSize);
			bootstrap = createBootstrap(channelGroup);
			Channel serverChannel = bootstrap.bind(bindAddress).sync().channel();
			channelGroup.add(serverChannel);

			bindAddress = (InetSocketAddress) serverChannel.localAddress();

			LOG.debug("Started HTTP Service {} at address {}", serviceName, bindAddress);
			state = State.RUNNING;
		} catch (Throwable t) {
			// Release resources if there is any failure
			channelGroup.close().awaitUninterruptibly();
			try {
				if (bootstrap != null) {
					shutdownExecutorGroups(
							0,
							5,
							TimeUnit.SECONDS,
							bootstrap.config().group(),
							bootstrap.config().childGroup(),
							eventExecutorGroup);
				} else {
					shutdownExecutorGroups(0, 5, TimeUnit.SECONDS, eventExecutorGroup);
				}
			} catch (Throwable t2) {
				t.addSuppressed(t2);
			}
			state = State.FAILED;
			throw t;
		}
	}

	/**
	 * @return port where the service is running.
	 */
	public InetSocketAddress getBindAddress() {
		return bindAddress;
	}

	/**
	 * @return the name of the HTTP service.
	 */
	public String getServiceName() {
		return serviceName;
	}

	/**
	 * @return {@code true} if SSL is enabled for this service.
	 */
	public boolean isSSLEnabled() {
		return sslHandlerFactory != null;
	}

	/**
	 * Stops the HTTP service gracefully and release all resources. Same as calling {@link #stop(long, long, TimeUnit)}
	 * with {@code 0} second quiet period and {@code 5} seconds timeout.
	 *
	 * @throws Exception if there is exception raised during shutdown.
	 */
	public void stop() throws Exception {
		stop(0, 5, TimeUnit.SECONDS);
	}

	/**
	 * Stops the HTTP service gracefully and release all resources.
	 *
	 * @param quietPeriod the quiet period as described in the documentation of {@link EventExecutorGroup}
	 * @param timeout     the maximum amount of time to wait until the executor is
	 *                    {@linkplain EventExecutorGroup#shutdown()}
	 *                    regardless if a task was submitted during the quiet period
	 * @param unit        the unit of {@code quietPeriod} and {@code timeout}
	 * @throws Exception if there is exception raised during shutdown.
	 */
	public synchronized void stop(long quietPeriod, long timeout, TimeUnit unit) throws Exception {
		if (state == State.STOPPED) {
			LOG.debug("Ignore stop() call on HTTP service {} since it has already been stopped.", serviceName);
			return;
		}

		LOG.info("Stopping HTTP Service {}", serviceName);

		try {
			try {
				channelGroup.close().awaitUninterruptibly();
			} finally {
				try {
					shutdownExecutorGroups(
							quietPeriod,
							timeout,
							unit,
							bootstrap.config().group(),
							bootstrap.config().childGroup(),
							eventExecutorGroup);
				} finally {
					resourceHandler.destroy(handlerContext);
				}
			}
		} catch (Throwable t) {
			state = State.FAILED;
			throw t;
		}
		state = State.STOPPED;
		LOG.debug("Stopped HTTP Service {} on address {}", serviceName, bindAddress);
	}

	/**
	 * Create {@link EventExecutorGroup} for executing handle methods.
	 *
	 * @param size size of threadPool
	 * @return instance of {@link EventExecutorGroup} or {@code null} if {@code size} is {@code <= 0}.
	 */
	@Nullable
	private EventExecutorGroup createEventExecutorGroup(int size) {
		if (size <= 0) {
			return null;
		}

		ThreadGroup threadGroup = new ThreadGroup(serviceName + "-executor-thread");

		ThreadFactory threadFactory = new ThreadFactory() {
			private final AtomicLong count = new AtomicLong(0);

			@Override
			public Thread newThread(Runnable r) {
				Thread t = new Thread(
						threadGroup, r, String.format("%s-executor-%d", serviceName, count.getAndIncrement()));
				t.setDaemon(true);
				return t;
			}
		};

		UnorderedThreadPoolEventExecutor executor =
				new UnorderedThreadPoolEventExecutor(size, threadFactory, rejectedExecutionHandler);
		if (execThreadKeepAliveSecs > 0) {
			executor.setKeepAliveTime(execThreadKeepAliveSecs, TimeUnit.SECONDS);
			executor.allowCoreThreadTimeOut(true);
		}

		// Returns a EventExecutorGroup that overrides the inEventLoop behavior of the EventExecutor returned by the
		// group.
		// The inEventLoop will return true if it is calling from a thread in the same thread group, hence was created
		// from the same executor.
		// This is to make sure channel events coming from a thread owned by the EventExecutor
		// will be executed in the same thread instead of submitting a new task.
		return new ForwardingEventExecutorGroup(new NonStickyEventExecutorGroup(executor)) {

			private final EventExecutorGroup group = this;

			@Override
			public EventExecutor next() {
				return wrapEventExecutor(super.next());
			}

			@Override
			public Iterator<EventExecutor> iterator() {
				Iterator<EventExecutor> iterator = super.iterator();

				return new Iterator<EventExecutor>() {
					@Override
					public boolean hasNext() {
						return iterator.hasNext();
					}

					@Override
					public EventExecutor next() {
						return wrapEventExecutor(iterator.next());
					}

					@Override
					public void remove() {
						iterator.remove();
					}
				};
			}

			private EventExecutor wrapEventExecutor(EventExecutor executor) {
				if (!(executor instanceof OrderedEventExecutor)) {
					// This should never happen since we use the NonStickyEventExecutorGroup above.
					throw new IllegalStateException(
							"The executor is not an OrderedEventExecutor: " + executor.getClass());
				}

				return new ForwardingOrderedEventExecutor((OrderedEventExecutor) executor) {

					@Override
					public EventExecutorGroup parent() {
						return group;
					}

					@Override
					public boolean inEventLoop() {
						return inEventLoop(Thread.currentThread());
					}

					@Override
					public boolean inEventLoop(Thread thread) {
						return threadGroup == thread.getThreadGroup();
					}
				};
			}
		};
	}

	/**
	 * Returns a {@link ThreadFactory} that creates daemon threads.
	 *
	 * @param nameFormat a format string to be used with {@link String#format(String, Object...)}
	 *                   with one integer argument representing the number of threads created by the factory so far.
	 * @return a {@link ThreadFactory}
	 */
	private ThreadFactory createDaemonThreadFactory(final String nameFormat) {
		return new ThreadFactory() {

			private final AtomicInteger count = new AtomicInteger();

			@Override
			public Thread newThread(Runnable r) {
				Thread t = new Thread(r);
				t.setName(String.format(nameFormat, count.getAndIncrement()));
				t.setDaemon(true);
				return t;
			}
		};
	}

	/**
	 * Creates the server bootstrap.
	 */
	private ServerBootstrap createBootstrap(final ChannelGroup channelGroup) throws Exception {
		EventLoopGroup bossGroup = bossEventLoopGroupFactory.create(
				bossThreadPoolSize, createDaemonThreadFactory(serviceName + "-boss-thread-%d"));
		EventLoopGroup workerGroup = workerEventLoopGroupFactory.create(
				workerThreadPoolSize, createDaemonThreadFactory(serviceName + "-worker-thread-%d"));
		ServerBootstrap bootstrap = new ServerBootstrap();
		bootstrap
				.group(bossGroup, workerGroup)
				.channel(channelClass)
				.childHandler(new ChannelInitializer<SocketChannel>() {
					@Override
					protected void initChannel(SocketChannel ch) throws Exception {
						channelGroup.add(ch);
						initializeChannelPipeline(ch.pipeline());
					}
				});

		for (Map.Entry<ChannelOption, Object> entry : channelConfigs.entrySet()) {
			bootstrap.option(entry.getKey(), entry.getValue());
		}
		for (Map.Entry<ChannelOption, Object> entry : childChannelConfigs.entrySet()) {
			bootstrap.childOption(entry.getKey(), entry.getValue());
		}

		return bootstrap;
	}

	/**
	 * Initializes the {@link ChannelPipeline} for a newly accepted connection based on the configured
	 * {@link HttpVersion} and whether SSL is enabled.
	 *
	 * <p>For {@link HttpVersion#HTTP_1} the pipeline is exactly the HTTP/1.x pipeline used by all previous releases.
	 * For {@link HttpVersion#HTTP_2} the connection additionally accepts HTTP/2: over TLS the protocol is negotiated
	 * with ALPN, and in cleartext both the HTTP/2 connection preface (prior knowledge) and the {@code h2c} upgrade are
	 * supported. In every case HTTP/1.1 clients remain fully supported.
	 */
	private void initializeChannelPipeline(ChannelPipeline pipeline) {
		if (sslHandlerFactory != null) {
			// Add SSLHandler if SSL is enabled
			pipeline.addLast("ssl", sslHandlerFactory.create(pipeline.channel().alloc()));
		}

		if (httpVersion == HttpVersion.HTTP_2) {
			if (sslHandlerFactory != null) {
				// Negotiate h2 vs http/1.1 through ALPN once the TLS handshake completes.
				pipeline.addLast("alpn", newAlpnNegotiationHandler());
			} else {
				// Cleartext: sniff for the HTTP/2 connection preface, otherwise serve HTTP/1.1 (with optional
				// h2c upgrade).
				pipeline.addLast("h2cOrHttp", new CleartextHttp2OrHttpHandler());
			}
		} else {
			// HTTP/1.x only. This is the default and matches the behaviour of releases prior to HTTP/2 support.
			pipeline.addLast("codec", httpServerCodecFactory.create());
			addHttpHandlers(pipeline, false);
		}
	}

	/**
	 * Adds the HTTP application handlers (everything downstream of the HTTP codec) to the given pipeline. These are
	 * shared between the HTTP/1.x connection pipeline and each multiplexed HTTP/2 stream pipeline so that
	 * {@link HttpHandler}s behave identically regardless of the protocol version.
	 *
	 * @param pipeline the pipeline to add the handlers to. It must already contain a handler named {@code "codec"}.
	 * @param http2 whether the pipeline serves an HTTP/2 stream
	 */
	private void addHttpHandlers(ChannelPipeline pipeline, boolean http2) {
		boolean sslEnabled = sslHandlerFactory != null;
		pipeline.addLast("contentCompressor", httpContentCompressorFactory.create());
		if (httpObjectAggregatorFactory != null) {
			pipeline.addLast("aggregator", httpObjectAggregatorFactory.create());
		}
		pipeline.addLast("chunkedWriter", new ChunkedWriteHandler());
		pipeline.addLast("keepAlive", new HttpServerKeepAliveHandler());
		pipeline.addLast("router", new RequestRouter(resourceHandler, httpChunkLimit, sslEnabled, http2));
		if (eventExecutorGroup == null) {
			pipeline.addLast("dispatcher", new HttpDispatcher());
		} else {
			pipeline.addLast(eventExecutorGroup, "dispatcher", new HttpDispatcher());
		}

		if (pipelineModifier != null) {
			pipelineModifier.modify(pipeline);
		}
	}

	/**
	 * Configures the given connection pipeline to speak HTTP/2 using the multiplex codec. Each inbound HTTP/2 stream
	 * becomes its own child {@link Channel} whose pipeline is set up by {@link Http2StreamInitializer}.
	 */
	private void configureHttp2(ChannelPipeline pipeline) {
		pipeline.addLast(newHttp2FrameCodec(), new Http2MultiplexHandler(new Http2StreamInitializer()));
	}

	/**
	 * Creates a server {@link Http2FrameCodec} configured with the {@link Http2Settings} this service advertises to
	 * clients (e.g. the maximum number of concurrent streams). A new instance is required per connection.
	 */
	private Http2FrameCodec newHttp2FrameCodec() {
		return Http2FrameCodecBuilder.forServer().initialSettings(http2Settings).build();
	}

	/**
	 * Creates the ALPN handler used for HTTP/2 over TLS. It configures the pipeline for h2 or http/1.1 depending on the
	 * protocol negotiated during the TLS handshake, defaulting to HTTP/1.1 when the client does not support ALPN.
	 */
	private ApplicationProtocolNegotiationHandler newAlpnNegotiationHandler() {
		return new ApplicationProtocolNegotiationHandler(ApplicationProtocolNames.HTTP_1_1) {
			@Override
			protected void configurePipeline(ChannelHandlerContext ctx, String protocol) {
				ChannelPipeline pipeline = ctx.pipeline();
				if (ApplicationProtocolNames.HTTP_2.equals(protocol)) {
					configureHttp2(pipeline);
				} else if (ApplicationProtocolNames.HTTP_1_1.equals(protocol)) {
					pipeline.addLast("codec", httpServerCodecFactory.create());
					addHttpHandlers(pipeline, false);
				} else {
					throw new IllegalStateException("Unsupported ALPN protocol: " + protocol);
				}
			}
		};
	}

	/**
	 * Initializer for each multiplexed HTTP/2 stream {@link Channel}. It converts between HTTP/2 frames and the
	 * HTTP/1.x message objects that {@link HttpHandler}s already understand, then installs the shared application
	 * handlers. The codec is named {@code "codec"} so that a {@link ChannelPipelineModifier} can position handlers
	 * relative to it exactly as it would for an HTTP/1.x pipeline.
	 */
	@ChannelHandler.Sharable
	private final class Http2StreamInitializer extends ChannelInitializer<Channel> {
		@Override
		protected void initChannel(Channel ch) {
			ChannelPipeline pipeline = ch.pipeline();
			pipeline.addLast("codec", new Http2StreamFrameToHttpObjectCodec(true));
			addHttpHandlers(pipeline, true);
		}
	}

	/**
	 * Detects whether a cleartext connection starts with the HTTP/2 connection preface. If it does, the connection is
	 * served as HTTP/2 with prior knowledge. Otherwise it is served as HTTP/1.1, with support for upgrading to
	 * {@code h2c} when the client requests it.
	 */
	private final class CleartextHttp2OrHttpHandler extends ByteToMessageDecoder {
		@Override
		protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
			ByteBuf preface = Http2CodecUtil.connectionPrefaceBuf();
			try {
				int prefaceLength = preface.readableBytes();
				int bytesRead = Math.min(in.readableBytes(), prefaceLength);
				if (bytesRead == 0) {
					return;
				}
				if (!ByteBufUtil.equals(preface, preface.readerIndex(), in, in.readerIndex(), bytesRead)) {
					// Not the HTTP/2 connection preface -> HTTP/1.x (with optional h2c upgrade).
					configureCleartextHttp1(ctx);
					ctx.pipeline().remove(this);
				} else if (bytesRead == prefaceLength) {
					// Full HTTP/2 connection preface matched -> cleartext HTTP/2 with prior knowledge.
					configureHttp2(ctx.pipeline());
					ctx.pipeline().remove(this);
				}
				// Otherwise we only have a prefix of the preface so far; wait for more bytes before deciding.
			} finally {
				preface.release();
			}
		}
	}

	/**
	 * Configures a cleartext connection for HTTP/1.1, inserting an {@link HttpServerUpgradeHandler} so a client may
	 * upgrade to {@code h2c}. When no upgrade happens, {@link Http1FallbackHandler} installs the HTTP/1.x application
	 * handlers. The HTTP codec is named {@code "codec"} to preserve the {@link ChannelPipelineModifier} contract.
	 */
	private void configureCleartextHttp1(ChannelHandlerContext ctx) {
		ChannelPipeline pipeline = ctx.pipeline();
		String baseName = ctx.name();
		ChannelHandler sourceHandler = httpServerCodecFactory.create();
		HttpServerUpgradeHandler.SourceCodec sourceCodec = getHttpServerUpgradeSourceCodec(sourceHandler);
		HttpServerUpgradeHandler.UpgradeCodecFactory upgradeCodecFactory = protocol -> {
			if (AsciiString.contentEquals(Http2CodecUtil.HTTP_UPGRADE_PROTOCOL_NAME, protocol)) {
				return new Http2ServerUpgradeCodec(
						newHttp2FrameCodec(), new Http2MultiplexHandler(new Http2StreamInitializer()));
			}
			return null;
		};

		// Insert directly after this handler in reverse so the final order is: codec, h2cUpgrade, h1Fallback.
		pipeline.addAfter(baseName, "h1Fallback", new Http1FallbackHandler());
		pipeline.addAfter(baseName, "h2cUpgrade", new HttpServerUpgradeHandler(sourceCodec, upgradeCodecFactory));
		pipeline.addAfter(baseName, "codec", sourceHandler);
	}

	private HttpServerUpgradeHandler.SourceCodec getHttpServerUpgradeSourceCodec(ChannelHandler sourceHandler) {
		if (sourceHandler instanceof HttpServerUpgradeHandler.SourceCodec sourceCodec) {
			return sourceCodec;
		}
		throw new IllegalArgumentException(
				"HTTP/2 cleartext upgrade requires httpServerCodecFactory to create a ChannelHandler that implements "
						+ HttpServerUpgradeHandler.SourceCodec.class.getName()
						+ "; got "
						+ sourceHandler.getClass().getName());
	}

	/**
	 * Installs the HTTP/1.x application handlers the first time an {@link HttpMessage} is seen on a cleartext connection
	 * that did not upgrade to {@code h2c}, then replays the message through them.
	 */
	private final class Http1FallbackHandler extends SimpleChannelInboundHandler<HttpMessage> {
		@Override
		public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
			if (evt instanceof HttpServerUpgradeHandler.UpgradeEvent) {
				ctx.pipeline().remove(this);
			}
			ctx.fireUserEventTriggered(evt);
		}

		@Override
		protected void channelRead0(ChannelHandlerContext ctx, HttpMessage msg) {
			ChannelPipeline pipeline = ctx.pipeline();
			// The "codec" handler is already in the pipeline upstream of this handler. Append the application handlers
			// (after this handler) and replay the message through them.
			addHttpHandlers(pipeline, false);
			ctx.fireChannelRead(ReferenceCountUtil.retain(msg));
			pipeline.remove(this);
		}
	}

	/**
	 * Shutdown the given list of {@link EventExecutorGroup}s gracefully.
	 */
	private void shutdownExecutorGroups(long quietPeriod, long timeout, TimeUnit unit, EventExecutorGroup... groups) {
		Exception ex = null;
		List<Future<?>> futures = new ArrayList<>();
		for (EventExecutorGroup group : groups) {
			if (group == null) {
				continue;
			}
			futures.add(group.shutdownGracefully(quietPeriod, timeout, unit));
		}

		for (Future<?> future : futures) {
			try {
				future.syncUninterruptibly();
			} catch (Exception e) {
				if (ex == null) {
					ex = e;
				} else {
					ex.addSuppressed(e);
				}
			}
		}

		if (ex != null) {
			// Just log, don't rethrow since it shouldn't happen normally and
			// there is nothing much can be done from the caller side
			LOG.warn("Exception raised when shutting down executor", ex);
		}
	}

	/**
	 * Builder to help create the NettyHttpService.
	 */
	public static class Builder {

		private static final int DEFAULT_BOSS_THREAD_POOL_SIZE = 1;
		private static final int DEFAULT_WORKER_THREAD_POOL_SIZE = 10;
		private static final int DEFAULT_CONNECTION_BACKLOG = 1000;
		private static final int DEFAULT_EXEC_HANDLER_THREAD_POOL_SIZE = 60;
		private static final long DEFAULT_EXEC_HANDLER_THREAD_KEEP_ALIVE_TIME_SECS = 60L;
		// Caller runs by default
		private static final RejectedExecutionHandler DEFAULT_REJECTED_EXECUTION_HANDLER =
				new ThreadPoolExecutor.CallerRunsPolicy();

		private static final int DEFAULT_HTTP_CHUNK_LIMIT = 150 * 1024 * 1024;

		/**
		 * Default value advertised for {@code SETTINGS_MAX_CONCURRENT_STREAMS} when {@link HttpVersion#HTTP_2} is used
		 * and no explicit {@link #setHttp2Settings(Http2Settings) HTTP/2 settings} are configured. Bounding the number
		 * of concurrent streams a single connection may open limits the per-connection resource usage.
		 */
		public static final long DEFAULT_HTTP2_MAX_CONCURRENT_STREAMS = 256L;

		private final String serviceName;
		private final Map<ChannelOption, Object> channelConfigs;
		private final Map<ChannelOption, Object> childChannelConfigs;

		private Iterable<? extends HttpHandler> handlers;
		private Iterable<? extends HandlerHook> handlerHooks = Collections.emptyList();
		private URLRewriter urlRewriter = null;
		private int bossThreadPoolSize;
		private int workerThreadPoolSize;
		private EventLoopGroupFactory bossEventLoopGroupFactory;
		private EventLoopGroupFactory workerEventLoopGroupFactory;
		private Class<? extends ServerChannel> channelClass;
		private int execThreadPoolSize;
		private long execThreadKeepAliveSecs;
		private String host;
		private int port;
		private RejectedExecutionHandler rejectedExecutionHandler;
		private int httpChunkLimit;
		private SSLHandlerFactory sslHandlerFactory;
		private SSLConfig sslConfig;
		private HttpVersion httpVersion;
		private Http2Settings http2Settings;
		private ChannelPipelineModifier pipelineModifier;
		private ChannelHandlerFactory httpServerCodecFactory;
		private ChannelHandlerFactory httpContentCompressorFactory;
		private ChannelHandlerFactory httpObjectAggregatorFactory;
		private ExceptionHandler exceptionHandler;
		private AuthHandler authHandler;

		// Protected constructor to prevent instantiating Builder instance directly.
		protected Builder(String serviceName) {
			this.serviceName = serviceName;
			bossThreadPoolSize = DEFAULT_BOSS_THREAD_POOL_SIZE;
			workerThreadPoolSize = DEFAULT_WORKER_THREAD_POOL_SIZE;
			bossEventLoopGroupFactory = new EventLoopGroupFactory() {
				@Override
				public EventLoopGroup create(int threadPoolSize, ThreadFactory threadFactory) {
					return new NioEventLoopGroup(threadPoolSize, threadFactory);
				}
			};
			workerEventLoopGroupFactory = bossEventLoopGroupFactory;
			channelClass = NioServerSocketChannel.class;
			execThreadPoolSize = DEFAULT_EXEC_HANDLER_THREAD_POOL_SIZE;
			execThreadKeepAliveSecs = DEFAULT_EXEC_HANDLER_THREAD_KEEP_ALIVE_TIME_SECS;
			rejectedExecutionHandler = DEFAULT_REJECTED_EXECUTION_HANDLER;
			httpChunkLimit = DEFAULT_HTTP_CHUNK_LIMIT;
			port = 0;
			channelConfigs = new HashMap<>();
			childChannelConfigs = new HashMap<>();
			channelConfigs.put(ChannelOption.SO_BACKLOG, DEFAULT_CONNECTION_BACKLOG);
			sslHandlerFactory = null;
			sslConfig = null;
			// Default to HTTP/1.x so existing applications keep their previous behaviour unless they opt in to HTTP/2.
			httpVersion = HttpVersion.HTTP_1;
			// null => a sensible default (see DEFAULT_HTTP2_MAX_CONCURRENT_STREAMS) is applied at build() time.
			http2Settings = null;
			httpServerCodecFactory = new ChannelHandlerFactory() {
				@Override
				public ChannelHandler create() {
					return new HttpServerCodec();
				}
			};
			httpContentCompressorFactory = new ChannelHandlerFactory() {
				@Override
				public ChannelHandler create() {
					return new HttpContentCompressor();
				}
			};
			httpObjectAggregatorFactory = null;
			exceptionHandler = new ExceptionHandler();
		}

		/**
		 * Sets the factory to create the HTTP server codec for each channel pipeline.
		 *
		 * @param httpServerCodecFactory factory for creating the HTTP server codec
		 * @return this builder instance.
		 */
		public Builder setHttpServerCodecFactory(ChannelHandlerFactory httpServerCodecFactory) {
			if (httpServerCodecFactory == null) {
				throw new IllegalArgumentException("httpServerCodecFactory cannot be null");
			}
			this.httpServerCodecFactory = httpServerCodecFactory;
			return this;
		}

		/**
		 * Sets the factory to create the HTTP content compressor for each channel pipeline.
		 *
		 * @param httpContentCompressorFactory factory for creating the HTTP content compressor
		 * @return this builder instance.
		 */
		public Builder setHttpContentCompressorFactory(ChannelHandlerFactory httpContentCompressorFactory) {
			if (httpContentCompressorFactory == null) {
				throw new IllegalArgumentException("httpContentCompressorFactory cannot be null");
			}
			this.httpContentCompressorFactory = httpContentCompressorFactory;
			return this;
		}

		/**
		 * Sets the factory to create an HTTP object aggregator for each channel pipeline.
		 * If this method is not called, no aggregator is added.
		 *
		 * @param httpObjectAggregatorFactory factory for creating the HTTP object aggregator
		 * @return this builder instance.
		 */
		public Builder setHttpObjectAggregatorFactory(ChannelHandlerFactory httpObjectAggregatorFactory) {
			if (httpObjectAggregatorFactory == null) {
				throw new IllegalArgumentException("httpObjectAggregatorFactory cannot be null");
			}
			this.httpObjectAggregatorFactory = httpObjectAggregatorFactory;
			return this;
		}

		/**
		 * Adds an HTTP object aggregator with the given maximum content length to each channel pipeline.
		 *
		 * @param maxContentLength maximum content length for aggregated HTTP messages
		 * @return this builder instance.
		 */
		public Builder setHttpObjectAggregator(int maxContentLength) {
			final int finalMaxContentLength = maxContentLength;
			return setHttpObjectAggregatorFactory(new ChannelHandlerFactory() {
				@Override
				public ChannelHandler create() {
					return new HttpObjectAggregator(finalMaxContentLength);
				}
			});
		}

		/**
		 * Sets the {@link ServerChannel} class to use for the server bootstrap.
		 *
		 * @param channelClass server channel class
		 * @return an instance of {@code Builder}.
		 */
		public Builder setChannelClass(Class<? extends ServerChannel> channelClass) {
			if (channelClass == null) {
				throw new IllegalArgumentException("channelClass cannot be null");
			}
			this.channelClass = channelClass;
			return this;
		}

		/**
		 * Add the {@link AuthHandler} that performs the checks for methods annotated by
		 * {@link Secured} and {@link RequiredRoles}.
		 *
		 * @param authHandler the handler to add
		 * @return instance of {@code Builder}.
		 */
		public Builder setAuthHandler(AuthHandler authHandler) {
			this.authHandler = authHandler;
			return this;
		}

		/**
		 * Sets the {@link ChannelPipelineModifier} to use for modifying {@link ChannelPipeline} on new {@link Channel}
		 * registration.
		 *
		 * @param pipelineModifier the modifier to use
		 * @return this builder instance.
		 */
		public Builder setChannelPipelineModifier(ChannelPipelineModifier pipelineModifier) {
			this.pipelineModifier = pipelineModifier;
			return this;
		}

		/**
		 * Add HttpHandlers that service the request.
		 *
		 * @param handlers Iterable of HttpHandlers.
		 * @return instance of {@code Builder}.
		 */
		public Builder setHttpHandlers(Iterable<? extends HttpHandler> handlers) {
			this.handlers = handlers;
			return this;
		}

		/**
		 * Add HttpHandlers that service the request.
		 *
		 * @param handlers a list of {@link HttpHandler}s to add
		 * @return instance of {@code Builder}.
		 */
		public Builder setHttpHandlers(HttpHandler... handlers) {
			return setHttpHandlers(Arrays.asList(handlers));
		}

		/**
		 * Set HandlerHooks to be executed pre and post handler calls. They are executed in the same order as specified
		 * by the iterable.
		 *
		 * @param handlerHooks Iterable of HandlerHooks.
		 * @return an instance of {@code Builder}.
		 */
		public Builder setHandlerHooks(Iterable<? extends HandlerHook> handlerHooks) {
			this.handlerHooks = handlerHooks;
			return this;
		}

		/**
		 * Set URLRewriter to re-write URL of an incoming request before any handlers or their hooks are called.
		 *
		 * @param urlRewriter instance of URLRewriter.
		 * @return an instance of {@code Builder}.
		 */
		public Builder setUrlRewriter(URLRewriter urlRewriter) {
			this.urlRewriter = urlRewriter;
			return this;
		}

		/**
		 * Set size of bossThreadPool in netty default value is 1 if it is not set.
		 *
		 * @param bossThreadPoolSize size of bossThreadPool.
		 * @return an instance of {@code Builder}.
		 */
		public Builder setBossThreadPoolSize(int bossThreadPoolSize) {
			this.bossThreadPoolSize = bossThreadPoolSize;
			return this;
		}

		/**
		 * Set size of workerThreadPool in netty default value is 10 if it is not set.
		 *
		 * @param workerThreadPoolSize size of workerThreadPool.
		 * @return an instance of {@code Builder}.
		 */
		public Builder setWorkerThreadPoolSize(int workerThreadPoolSize) {
			this.workerThreadPoolSize = workerThreadPoolSize;
			return this;
		}

		/**
		 * Sets the {@link EventLoopGroupFactory} to create the boss event loop group.
		 *
		 * @param bossEventLoopGroupFactory factory for creating the boss event loop group
		 * @return an instance of {@code Builder}.
		 */
		public Builder setBossEventLoopGroupFactory(EventLoopGroupFactory bossEventLoopGroupFactory) {
			if (bossEventLoopGroupFactory == null) {
				throw new IllegalArgumentException("bossEventLoopGroupFactory cannot be null");
			}
			this.bossEventLoopGroupFactory = bossEventLoopGroupFactory;
			return this;
		}

		/**
		 * Sets the {@link EventLoopGroupFactory} to create the worker event loop group.
		 *
		 * @param workerEventLoopGroupFactory factory for creating the worker event loop group
		 * @return an instance of {@code Builder}.
		 */
		public Builder setWorkerEventLoopGroupFactory(EventLoopGroupFactory workerEventLoopGroupFactory) {
			if (workerEventLoopGroupFactory == null) {
				throw new IllegalArgumentException("workerEventLoopGroupFactory cannot be null");
			}
			this.workerEventLoopGroupFactory = workerEventLoopGroupFactory;
			return this;
		}

		/**
		 * Sets the {@link EventLoopGroupFactory} to create both boss and worker event loop groups.
		 *
		 * @param eventLoopGroupFactory factory for creating the boss and worker event loop groups
		 * @return an instance of {@code Builder}.
		 */
		public Builder setEventLoopGroupFactory(EventLoopGroupFactory eventLoopGroupFactory) {
			setBossEventLoopGroupFactory(eventLoopGroupFactory);
			setWorkerEventLoopGroupFactory(eventLoopGroupFactory);
			return this;
		}

		/**
		 * Set size of backlog in netty service - size of accept queue of the TCP stack.
		 *
		 * @param connectionBacklog backlog in netty server. Default value is 1000.
		 * @return an instance of {@code Builder}.
		 */
		public Builder setConnectionBacklog(int connectionBacklog) {
			channelConfigs.put(ChannelOption.SO_BACKLOG, connectionBacklog);
			return this;
		}

		/**
		 * Sets channel configuration for the netty service.
		 *
		 * @param channelOption the {@link ChannelOption} to set
		 * @param value Value of the configuration.
		 * @return an instance of {@code Builder}.
		 * @see io.netty.channel.ChannelConfig
		 * @see io.netty.channel.socket.ServerSocketChannelConfig
		 */
		public Builder setChannelConfig(ChannelOption<?> channelOption, Object value) {
			channelConfigs.put(channelOption, value);
			return this;
		}

		/**
		 * Sets channel configuration for the child socket channel for the netty service.
		 *
		 * @param channelOption the {@link ChannelOption} to set
		 * @param value Value of the configuration.
		 * @return an instance of {@code Builder}.
		 * @see io.netty.channel.ChannelConfig
		 * @see io.netty.channel.socket.ServerSocketChannelConfig
		 */
		public Builder setChildChannelConfig(ChannelOption<?> channelOption, Object value) {
			childChannelConfigs.put(channelOption, value);
			return this;
		}

		/**
		 * Set size of executorThreadPool in netty default value is 60 if it is not set.
		 * If the size is {@code <= 0}, then no executor will be used, hence calls to {@link HttpHandler} would be made from
		 * worker threads directly.
		 *
		 * @param execThreadPoolSize size of workerThreadPool.
		 * @return an instance of {@code Builder}.
		 */
		public Builder setExecThreadPoolSize(int execThreadPoolSize) {
			this.execThreadPoolSize = execThreadPoolSize;
			return this;
		}

		/**
		 * Set the maximum time that excess idle threads will wait for new tasks before terminating.
		 * Default value is 60 seconds. If the value is {@code <= 0}, then idle threads will not be terminated.
		 *
		 * @param threadKeepAliveSecs thread keep alive seconds.
		 * @return an instance of {@code Builder}.
		 */
		public Builder setExecThreadKeepAliveSeconds(long threadKeepAliveSecs) {
			this.execThreadKeepAliveSecs = threadKeepAliveSecs;
			return this;
		}

		/**
		 * Set RejectedExecutionHandler - rejection policy for executor.
		 *
		 * @param rejectedExecutionHandler rejectionExecutionHandler.
		 * @return an instance of {@code Builder}.
		 */
		public Builder setRejectedExecutionHandler(RejectedExecutionHandler rejectedExecutionHandler) {
			this.rejectedExecutionHandler = rejectedExecutionHandler;
			return this;
		}

		/**
		 * Set the port on which the service should listen to.
		 * By default the service will run on a random port.
		 *
		 * @param port port on which the service should listen to.
		 * @return instance of {@code Builder}.
		 */
		public Builder setPort(int port) {
			this.port = port;
			return this;
		}

		/**
		 * Set the bindAddress for the service. Default value is localhost.
		 *
		 * @param host bindAddress for the service.
		 * @return instance of {@code Builder}.
		 */
		public Builder setHost(String host) {
			this.host = host;
			return this;
		}

		/**
		 * Set the HTTP chunk limit.
		 *
		 * @param value the chunk limit
		 * @return instance of {@code Builder}.
		 */
		public Builder setHttpChunkLimit(int value) {
			this.httpChunkLimit = value;
			return this;
		}

		/**
		 * Enable SSL by using the provided SSL information.
		 *
		 * @param sslConfig the SSL configuration
		 * @return instance of {@code Builder}.
		 */
		public Builder enableSSL(SSLConfig sslConfig) {
			this.sslConfig = sslConfig;
			// The actual SSLHandlerFactory is created in build(), once the HTTP version (and thus whether ALPN should
			// advertise h2) is known.
			this.sslHandlerFactory = null;
			return this;
		}

		/**
		 * Enable SSL by using the given {@link SSLHandlerFactory} to create {@link SslHandler}.
		 *
		 * <p>When serving {@link HttpVersion#HTTP_2} over TLS, the supplied factory is responsible for configuring ALPN
		 * (advertising {@code h2} and {@code http/1.1}); use {@link #enableSSL(SSLConfig)} to have that done
		 * automatically.
		 *
		 * @param sslHandlerFactory the factory for creating SslHandlers
		 * @return instance of {@code Builder}.
		 */
		public Builder enableSSL(SSLHandlerFactory sslHandlerFactory) {
			this.sslHandlerFactory = sslHandlerFactory;
			this.sslConfig = null;
			return this;
		}

		/**
		 * Sets the {@link HttpVersion} the service should serve. When not set, {@link HttpVersion#HTTP_1} is used.
		 *
		 * <p>Selecting {@link HttpVersion#HTTP_2} keeps HTTP/1.1 clients working on the same port: over TLS the protocol
		 * is negotiated with ALPN, and in cleartext both the HTTP/2 connection preface and the {@code h2c} upgrade are
		 * accepted, with a plain HTTP/1.1 fallback.
		 *
		 * @param httpVersion the HTTP version to serve
		 * @return instance of {@code Builder}.
		 */
		public Builder setHttpVersion(HttpVersion httpVersion) {
			if (httpVersion == null) {
				throw new IllegalArgumentException("httpVersion cannot be null");
			}
			this.httpVersion = httpVersion;
			return this;
		}

		/**
		 * Sets the {@link Http2Settings} the server advertises to clients when serving {@link HttpVersion#HTTP_2}. This
		 * is the standard way to tune HTTP/2 behaviour, for example the maximum number of concurrent streams a client
		 * may open per connection ({@link Http2Settings#maxConcurrentStreams(long)}), the initial flow-control window
		 * ({@link Http2Settings#initialWindowSize(int)}), the maximum frame size, or the maximum header list size.
		 *
		 * <p>When not set, the service uses {@link Http2Settings#defaultSettings()} with
		 * {@code maxConcurrentStreams} bounded to {@link #DEFAULT_HTTP2_MAX_CONCURRENT_STREAMS} so that a single
		 * connection cannot open an unbounded number of streams. If you supply your own settings, set
		 * {@code maxConcurrentStreams} explicitly unless you intend it to be unbounded.
		 *
		 * <p>This setting has no effect when the service serves {@link HttpVersion#HTTP_1}.
		 *
		 * @param http2Settings the HTTP/2 settings to advertise
		 * @return instance of {@code Builder}.
		 */
		public Builder setHttp2Settings(Http2Settings http2Settings) {
			if (http2Settings == null) {
				throw new IllegalArgumentException("http2Settings cannot be null");
			}
			this.http2Settings = http2Settings;
			return this;
		}

		/**
		 * Set the {@link ExceptionHandler} for the service.
		 *
		 * @param exceptionHandler the exception handler to use
		 * @return instance of {@code Builder}.
		 */
		public Builder setExceptionHandler(ExceptionHandler exceptionHandler) {
			if (exceptionHandler == null) {
				throw new IllegalArgumentException("exceptionHandler cannot be null");
			}
			this.exceptionHandler = exceptionHandler;
			return this;
		}

		/**
		 * @return instance of {@code NettyHttpService}
		 */
		public NettyHttpService build() {
			InetSocketAddress bindAddress;
			if (host == null) {
				bindAddress = new InetSocketAddress("localhost", port);
			} else {
				bindAddress = new InetSocketAddress(host, port);
			}

			// Build the SSLHandlerFactory lazily from the SSLConfig so that ALPN is configured to advertise h2 only
			// when HTTP/2 has been requested. An explicitly supplied SSLHandlerFactory is used as-is.
			SSLHandlerFactory effectiveSslHandlerFactory = sslHandlerFactory;
			if (effectiveSslHandlerFactory == null && sslConfig != null) {
				effectiveSslHandlerFactory = new SSLHandlerFactory(sslConfig, httpVersion == HttpVersion.HTTP_2);
			}

			// Default the HTTP/2 settings to Netty's recommended defaults with a bounded max concurrent streams, so a
			// single connection cannot open an unbounded number of streams.
			Http2Settings effectiveHttp2Settings = http2Settings;
			if (effectiveHttp2Settings == null) {
				effectiveHttp2Settings =
						Http2Settings.defaultSettings().maxConcurrentStreams(DEFAULT_HTTP2_MAX_CONCURRENT_STREAMS);
			}

			return new NettyHttpService(
					serviceName,
					bindAddress,
					bossThreadPoolSize,
					workerThreadPoolSize,
					bossEventLoopGroupFactory,
					workerEventLoopGroupFactory,
					channelClass,
					execThreadPoolSize,
					execThreadKeepAliveSecs,
					channelConfigs,
					childChannelConfigs,
					rejectedExecutionHandler,
					urlRewriter,
					handlers,
					handlerHooks,
					httpChunkLimit,
					pipelineModifier,
					httpServerCodecFactory,
					httpContentCompressorFactory,
					httpObjectAggregatorFactory,
					effectiveSslHandlerFactory,
					httpVersion,
					effectiveHttp2Settings,
					exceptionHandler,
					authHandler);
		}
	}
}
