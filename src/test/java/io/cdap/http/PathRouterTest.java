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

import io.cdap.http.internal.PatternPathRouterWithGroups;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 *  Test the routing logic using String as the destination.
 */
public class PathRouterTest {

	@Test
	public void testPathRoutings() {

		PatternPathRouterWithGroups<String> pathRouter = PatternPathRouterWithGroups.create(25);
		pathRouter.add("/", "empty");
		pathRouter.add("/foo/{baz}/b", "foobarb");
		pathRouter.add("/foo/bar/baz", "foobarbaz");
		pathRouter.add("/baz/bar", "bazbar");
		pathRouter.add("/bar", "bar");
		pathRouter.add("/foo/bar", "foobar");
		pathRouter.add("//multiple/slash//route", "multipleslashroute");

		pathRouter.add("/abc/bar", "abc-bar");
		pathRouter.add("/abc/{type}/{id}", "abc-type-id");

		pathRouter.add("/multi/match/**", "multi-match-*");
		pathRouter.add("/multi/match/def", "multi-match-def");

		pathRouter.add("/multi/maxmatch/**", "multi-max-match-*");
		pathRouter.add("/multi/maxmatch/{id}", "multi-max-match-id");
		pathRouter.add("/multi/maxmatch/foo", "multi-max-match-foo");

		pathRouter.add("**/wildcard/{id}", "wildcard-id");
		pathRouter.add("/**/wildcard/{id}", "slash-wildcard-id");

		pathRouter.add("**/wildcard/**/foo/{id}", "wildcard-foo-id");
		pathRouter.add("/**/wildcard/**/foo/{id}", "slash-wildcard-foo-id");

		pathRouter.add("**/wildcard/**/foo/{id}/**", "wildcard-foo-id-2");
		pathRouter.add("/**/wildcard/**/foo/{id}/**", "slash-wildcard-foo-id-2");

		List<PatternPathRouterWithGroups.RoutableDestination<String>> routes;

		routes = pathRouter.getDestinations("/");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("empty", routes.get(0).getDestination());
		Assertions.assertTrue(routes.get(0).getGroupNameValues().isEmpty());

		routes = pathRouter.getDestinations("/foo/bar/baz");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("foobarbaz", routes.get(0).getDestination());
		Assertions.assertTrue(routes.get(0).getGroupNameValues().isEmpty());

		routes = pathRouter.getDestinations("/baz/bar");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("bazbar", routes.get(0).getDestination());
		Assertions.assertTrue(routes.get(0).getGroupNameValues().isEmpty());

		routes = pathRouter.getDestinations("/foo/bar/baz/moo");
		Assertions.assertTrue(routes.isEmpty());

		routes = pathRouter.getDestinations("/bar/121");
		Assertions.assertTrue(routes.isEmpty());

		routes = pathRouter.getDestinations("/foo/bar/b");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("foobarb", routes.get(0).getDestination());
		Assertions.assertEquals(1, routes.get(0).getGroupNameValues().size());
		Assertions.assertEquals("bar", routes.get(0).getGroupNameValues().get("baz"));

		routes = pathRouter.getDestinations("/foo/bar");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("foobar", routes.get(0).getDestination());
		Assertions.assertTrue(routes.get(0).getGroupNameValues().isEmpty());

		routes = pathRouter.getDestinations("/abc/bar/id");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("abc-type-id", routes.get(0).getDestination());

		routes = pathRouter.getDestinations("/multiple/slash/route");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("multipleslashroute", routes.get(0).getDestination());
		Assertions.assertTrue(routes.get(0).getGroupNameValues().isEmpty());

		routes = pathRouter.getDestinations("/foo/bar/bazooka");
		Assertions.assertTrue(routes.isEmpty());

		routes = pathRouter.getDestinations("/multi/match/def");
		Assertions.assertEquals(2, routes.size());
		Assertions.assertEquals(
				new HashSet<>(Arrays.asList("multi-match-def", "multi-match-*")),
				new HashSet<>(Arrays.asList(
						routes.get(0).getDestination(), routes.get(1).getDestination())));
		Assertions.assertTrue(routes.get(0).getGroupNameValues().isEmpty());
		Assertions.assertTrue(routes.get(1).getGroupNameValues().isEmpty());

		routes = pathRouter.getDestinations("/multi/match/ghi");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("multi-match-*", routes.get(0).getDestination());
		Assertions.assertTrue(routes.get(0).getGroupNameValues().isEmpty());

		routes = pathRouter.getDestinations("/multi/maxmatch/id1");
		Assertions.assertEquals(2, routes.size());
		Assertions.assertEquals(
				new HashSet<>(Arrays.asList("multi-max-match-id", "multi-max-match-*")),
				new HashSet<>(Arrays.asList(
						routes.get(0).getDestination(), routes.get(1).getDestination())));

		Assertions.assertEquals(
				new HashSet<>(
						Arrays.asList(Collections.singletonMap("id", "id1"), Collections.<String, String>emptyMap())),
				new HashSet<>(Arrays.asList(
						routes.get(0).getGroupNameValues(), routes.get(1).getGroupNameValues())));

		routes = pathRouter.getDestinations("/multi/maxmatch/foo");
		Assertions.assertEquals(3, routes.size());
		Assertions.assertEquals(
				new HashSet<>(Arrays.asList("multi-max-match-id", "multi-max-match-*", "multi-max-match-foo")),
				new HashSet<>(Arrays.asList(
						routes.get(0).getDestination(),
						routes.get(1).getDestination(),
						routes.get(2).getDestination())));

		Assertions.assertEquals(
				new HashSet<>(
						Arrays.asList(Collections.singletonMap("id", "foo"), Collections.<String, String>emptyMap())),
				new HashSet<>(Arrays.asList(
						routes.get(0).getGroupNameValues(), routes.get(1).getGroupNameValues())));

		routes = pathRouter.getDestinations("/foo/bar/wildcard/id1");
		Assertions.assertEquals(2, routes.size());
		Assertions.assertEquals(
				new HashSet<>(Arrays.asList("wildcard-id", "slash-wildcard-id")),
				new HashSet<>(Arrays.asList(
						routes.get(0).getDestination(), routes.get(1).getDestination())));

		Assertions.assertEquals(
				new HashSet<>(
						Arrays.asList(Collections.singletonMap("id", "id1"), Collections.singletonMap("id", "id1"))),
				new HashSet<>(Arrays.asList(
						routes.get(0).getGroupNameValues(), routes.get(1).getGroupNameValues())));

		routes = pathRouter.getDestinations("/wildcard/id1");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("wildcard-id", routes.get(0).getDestination());
		Assertions.assertEquals(
				Collections.singletonMap("id", "id1"), routes.get(0).getGroupNameValues());

		routes = pathRouter.getDestinations("/foo/bar/wildcard/bar/foo/id1");
		Assertions.assertEquals(2, routes.size());
		Assertions.assertEquals(
				new HashSet<>(Arrays.asList("wildcard-foo-id", "slash-wildcard-foo-id")),
				new HashSet<>(Arrays.asList(
						routes.get(0).getDestination(), routes.get(1).getDestination())));

		Assertions.assertEquals(
				new HashSet<>(
						Arrays.asList(Collections.singletonMap("id", "id1"), Collections.singletonMap("id", "id1"))),
				new HashSet<>(Arrays.asList(
						routes.get(0).getGroupNameValues(), routes.get(1).getGroupNameValues())));

		routes = pathRouter.getDestinations("/foo/bar/wildcard/bar/foo/id1/baz/bar");
		Assertions.assertEquals(2, routes.size());
		Assertions.assertEquals(
				new HashSet<>(Arrays.asList("wildcard-foo-id-2", "slash-wildcard-foo-id-2")),
				new HashSet<>(Arrays.asList(
						routes.get(0).getDestination(), routes.get(1).getDestination())));

		Assertions.assertEquals(
				new HashSet<>(
						Arrays.asList(Collections.singletonMap("id", "id1"), Collections.singletonMap("id", "id1"))),
				new HashSet<>(Arrays.asList(
						routes.get(0).getGroupNameValues(), routes.get(1).getGroupNameValues())));

		routes = pathRouter.getDestinations("/wildcard/bar/foo/id1/baz/bar");
		Assertions.assertEquals(1, routes.size());
		Assertions.assertEquals("wildcard-foo-id-2", routes.get(0).getDestination());
		Assertions.assertEquals(
				Collections.singletonMap("id", "id1"), routes.get(0).getGroupNameValues());
	}

	@Test
	public void testMaxPathParts() {
		PatternPathRouterWithGroups<String> pathRouter = PatternPathRouterWithGroups.create(5);
		Assertions.assertThrows(IllegalArgumentException.class, () -> {
			pathRouter.add("/1/2/3/4/5/6", "max-path-parts");
		});
	}

	@Test
	public void testMaxPathParts1() throws Exception {
		PatternPathRouterWithGroups<String> pathRouter = PatternPathRouterWithGroups.create(6);
		pathRouter.add("/1/2/3/4/5/6", "max-path-parts");
	}
}
