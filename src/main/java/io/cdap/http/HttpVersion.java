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

/**
 * The HTTP protocol version that a {@link NettyHttpService} should serve.
 *
 * <p>This is configured through {@link NettyHttpService.Builder#setHttpVersion(HttpVersion)}. When no version is
 * explicitly configured, {@link #HTTP_1} is used so that existing applications keep their previous behaviour.
 *
 * <p>Selecting {@link #HTTP_2} keeps full backwards compatibility with HTTP/1.1 clients: the server still accepts
 * HTTP/1.1 connections in addition to HTTP/2 ones. The way a connection is upgraded depends on whether TLS is enabled:
 *
 * <ul>
 *   <li>With TLS (see {@link NettyHttpService.Builder#enableSSL}) the protocol is negotiated through ALPN. Clients
 *       that advertise {@code h2} get HTTP/2; everything else falls back to HTTP/1.1.</li>
 *   <li>Without TLS the server speaks cleartext HTTP/2 ({@code h2c}). It accepts both the HTTP/2 connection preface
 *       (prior knowledge) and the HTTP/1.1 {@code Upgrade: h2c} handshake, and falls back to plain HTTP/1.1 when a
 *       client does neither.</li>
 * </ul>
 */
public enum HttpVersion {

	/**
	 * Serve HTTP/1.0 and HTTP/1.1 only. This is the default and matches the behaviour of releases prior to HTTP/2
	 * support being added.
	 */
	HTTP_1,

	/**
	 * Serve HTTP/2 while remaining backwards compatible with HTTP/1.1 clients on the same port. See the
	 * {@link HttpVersion class documentation} for how a connection's protocol is negotiated.
	 */
	HTTP_2
}
