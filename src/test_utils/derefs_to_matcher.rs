// Copyright (C) 2026 The Android Open Source Project
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use googletest::matcher::MatcherBase;
use std::fmt::Debug;
use std::ops::Deref;

/// Matches a reference to a type `ActualT` that implements `Deref<Target = ExpectedT>`,
/// where the dereferenced `ExpectedT` matches the given `inner` matcher.
///
/// This is a custom matcher to work around an issue in the upstream `derefs_to` matcher
/// (https://github.com/google/googletest-rust/issues/786):
///
/// The upstream [`googletest::matchers::derefs_to`] matcher currently places an overly
/// restrictive `Copy` bound on `ExpectedT`, which prevents it from being used with types
/// like `Arc<!Copy>` where the underlying dereferenced type is not `Copy`. This custom matcher
/// provides the same functionality without the restrictive bounds.
pub fn derefs_to<Inner>(inner: Inner) -> DerefsToMatcher<Inner> {
    DerefsToMatcher { inner }
}

/// The matcher returned by [`derefs_to`].
#[derive(MatcherBase)]
pub struct DerefsToMatcher<InnerT> {
    inner: InnerT,
}

impl<'a, ActualT, ExpectedT, Inner> googletest::matcher::Matcher<&'a ActualT>
    for DerefsToMatcher<Inner>
where
    ActualT: Deref<Target = ExpectedT> + Debug + ?Sized + 'a,
    ExpectedT: Debug + 'a + ?Sized,
    Inner: googletest::matcher::Matcher<&'a ExpectedT>,
{
    fn matches(&self, actual: &'a ActualT) -> googletest::matcher::MatcherResult {
        self.inner.matches(actual.deref())
    }

    fn describe(
        &self,
        matcher_result: googletest::matcher::MatcherResult,
    ) -> googletest::description::Description {
        self.inner.describe(matcher_result)
    }

    fn explain_match(&self, actual: &'a ActualT) -> googletest::description::Description {
        self.inner.explain_match(actual.deref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::assert_that;
    use googletest::matchers::eq;
    use std::sync::Arc;

    #[test]
    fn derefs_to_works_with_non_copy_types() {
        let value = Arc::new(String::from("hello"));
        assert_that!(&value, derefs_to(eq("hello")));
        let value = Box::new(String::from("dolphin"));
        assert_that!(&value, derefs_to(eq("dolphin")));
    }
}
