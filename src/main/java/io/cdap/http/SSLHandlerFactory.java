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

import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.codec.http2.Http2SecurityUtil;
import io.netty.handler.ssl.ApplicationProtocolConfig;
import io.netty.handler.ssl.ApplicationProtocolConfig.Protocol;
import io.netty.handler.ssl.ApplicationProtocolConfig.SelectedListenerFailureBehavior;
import io.netty.handler.ssl.ApplicationProtocolConfig.SelectorFailureBehavior;
import io.netty.handler.ssl.ApplicationProtocolNames;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.SupportedCipherSuiteFilter;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.security.KeyStore;
import java.security.Security;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManagerFactory;

/**
 * A class that encapsulates SSL Certificate Information.
 */
public class SSLHandlerFactory {

	private final SslContext sslContext;
	private boolean needClientAuth;

	public SSLHandlerFactory(SSLConfig sslConfig) {
		this(sslConfig, false);
	}

	/**
	 * Creates an {@link SSLHandlerFactory} from the given {@link SSLConfig}.
	 *
	 * @param sslConfig the SSL configuration
	 * @param enableHttp2 when {@code true}, the underlying {@link SslContext} is configured to advertise HTTP/2 through
	 *     ALPN (with HTTP/1.1 as the fallback protocol) and to use the cipher suites required by HTTP/2. When
	 *     {@code false}, the context behaves exactly as it did before HTTP/2 support was added.
	 */
	public SSLHandlerFactory(SSLConfig sslConfig, boolean enableHttp2) {
		String algorithm = Security.getProperty("ssl.KeyManagerFactory.algorithm");
		if (algorithm == null) {
			algorithm = "SunX509";
		}
		try {
			KeyStore ks = getKeyStore(sslConfig.getKeyStore(), sslConfig.getKeyStorePassword());
			// Set up key manager factory to use our key store
			KeyManagerFactory kmf = KeyManagerFactory.getInstance(algorithm);
			kmf.init(
					ks,
					sslConfig.getCertificatePassword() != null
							? sslConfig.getCertificatePassword().toCharArray()
							: sslConfig.getKeyStorePassword().toCharArray());

			SslContextBuilder builder = SslContextBuilder.forServer(kmf);
			if (sslConfig.getTrustKeyStore() != null) {
				this.needClientAuth = true;
				KeyStore tks = getKeyStore(sslConfig.getTrustKeyStore(), sslConfig.getTrustKeyStorePassword());
				TrustManagerFactory tmf = TrustManagerFactory.getInstance(algorithm);
				tmf.init(tks);
				builder.trustManager(tmf);
			}

			if (enableHttp2) {
				configureHttp2(builder);
			}

			this.sslContext = builder.build();
		} catch (Exception e) {
			throw new IllegalArgumentException("Failed to initialize the server-side SSLContext", e);
		}
	}

	/**
	 * Configures the given {@link SslContextBuilder} for HTTP/2 over TLS: it selects an ALPN-capable {@link SslProvider},
	 * restricts the cipher suites to the ones mandated by HTTP/2, and advertises {@code h2} (preferred) and
	 * {@code http/1.1} (fallback) through ALPN.
	 */
	private static void configureHttp2(SslContextBuilder builder) {
		SslProvider provider = SslProvider.isAlpnSupported(SslProvider.OPENSSL) ? SslProvider.OPENSSL : SslProvider.JDK;
		builder.sslProvider(provider)
				.ciphers(Http2SecurityUtil.CIPHERS, SupportedCipherSuiteFilter.INSTANCE)
				.applicationProtocolConfig(new ApplicationProtocolConfig(
						Protocol.ALPN,
						// NO_ADVERTISE is the only mode supported by both OpenSSL and JDK providers.
						SelectorFailureBehavior.NO_ADVERTISE,
						// ACCEPT is the only mode supported by both OpenSSL and JDK providers.
						SelectedListenerFailureBehavior.ACCEPT,
						ApplicationProtocolNames.HTTP_2,
						ApplicationProtocolNames.HTTP_1_1));
	}

	public SSLHandlerFactory(SslContext sslContext) {
		this.sslContext = sslContext;
	}

	private static KeyStore getKeyStore(File keyStore, String keyStorePassword) throws Exception {
		try (InputStream is = new FileInputStream(keyStore)) {
			KeyStore ks = KeyStore.getInstance("JKS");
			ks.load(is, keyStorePassword.toCharArray());
			return ks;
		}
	}

	/**
	 * Creates an SslHandler
	 *
	 * @param bufferAllocator the buffer allocator
	 * @return instance of {@code SslHandler}
	 */
	public SslHandler create(ByteBufAllocator bufferAllocator) {
		SSLEngine engine = sslContext.newEngine(bufferAllocator);
		engine.setNeedClientAuth(needClientAuth);
		engine.setUseClientMode(false);
		return new SslHandler(engine);
	}
}
