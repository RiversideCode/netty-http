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

import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests SSL KeyStore behaviour
 */
public class SSLKeyStoreTest {
	private static File keyStore;

	@TempDir
	static Path tempDir;

	@BeforeAll
	public static void setup() throws Exception {
		keyStore = tempDir.resolve("cert.jks").toFile();
		try (InputStream is = SSLKeyStoreTest.class.getClassLoader().getResourceAsStream("cert.jks")) {
			Files.copy(is, keyStore.toPath(), StandardCopyOption.REPLACE_EXISTING);
		}
	}

	@Test
	public void testSslCertPathConfiguration1() {
		Assertions.assertThrows(IllegalArgumentException.class, () -> {
			new SSLHandlerFactory(SSLConfig.builder(new File("badCertificate"), "secret")
					.setCertificatePassword("secret")
					.build());
		});
	}

	@Test
	public void testSslCertPathConfiguration2() {
		Assertions.assertThrows(IllegalArgumentException.class, () -> {
			new SSLHandlerFactory(SSLConfig.builder(null, "secret")
					.setCertificatePassword("secret")
					.build());
		});
	}

	@Test
	public void testSslKeyStorePassConfiguration2() {
		Assertions.assertThrows(IllegalArgumentException.class, () -> {
			new SSLHandlerFactory(SSLConfig.builder(keyStore, null)
					.setCertificatePassword("secret")
					.build());
		});
	}

	@Test
	public void testSslCertPassConfiguration() throws IllegalArgumentException {
		// Bad Cert Pass
		new SSLHandlerFactory(SSLConfig.builder(keyStore, "secret").build());
	}
}
