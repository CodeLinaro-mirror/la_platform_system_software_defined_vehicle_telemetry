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

//! Defines an abstraction of a dynamic message

use log::warn;
use protobuf::{reflect::MessageDescriptor, MessageDyn};
use sdv_telemetry_utils::descriptor_utils::message_descriptor_eq;
use std::fmt::Debug;
use std::sync::Arc;

use crate::{node_error::NodeEvaluationError, node_value::NodeValue};

/// A message dynamically observable through reflection.
pub trait DynamicMessage: Debug + Send + Sync {
    /// Returns descriptor of the message.
    fn get_descriptor(&self) -> &MessageDescriptor;

    /// Returns value of the field with the specified name.
    /// Returns None if the value of the field is not set.
    fn get_field_value(&self, field_name: &str) -> Result<NodeValue, NodeEvaluationError>;

    /// Creates a protobuf message out of Self.
    fn to_protobuf(&self) -> Result<Arc<dyn MessageDyn>, ProtobufConversionError>;
}

#[derive(thiserror::Error, Debug)]
#[error("Protobuf conversion failed for field {field_name}: {error}")]
pub struct ProtobufConversionError {
    pub field_name: String,
    pub error: NodeEvaluationError,
}

impl dyn DynamicMessage {
    pub fn equals(&self, other: &Self) -> bool {
        if !message_descriptor_eq(self.get_descriptor(), other.get_descriptor()) {
            return false;
        }

        for field_descriptor in self.get_descriptor().fields() {
            let Some(self_field_value) = self.maybe_get_field_value(field_descriptor.name()) else {
                return false;
            };
            let Some(other_field_value) = other.maybe_get_field_value(field_descriptor.name())
            else {
                return false;
            };

            if self_field_value != other_field_value {
                return false;
            }
        }

        true
    }

    fn maybe_get_field_value(&self, field_name: &str) -> Option<NodeValue> {
        self.get_field_value(field_name)
            .inspect_err(|err| {
                warn!(
                    "Unable to retrieve field {field_name} to compare messages of type {}: {err}",
                    self.get_descriptor()
                )
            })
            .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::assert_that;
    use googletest::matchers::is_false;
    use googletest::matchers::is_true;
    use protobuf::MessageFull;
    use sdv_telemetry_test_proto::test_message::{TestMessage, TestNestedMessage};
    use sdv_telemetry_test_proto_bool_value::test_bool_value_1::BoolValue as TestBoolValue1;
    use sdv_telemetry_test_proto_bool_value::test_bool_value_2::BoolValue as TestBoolValue2;

    use crate::mock::MockDynamicMessage;

    const FIELD_1_NAME: &str = "bool_field";
    const FIELD_2_NAME: &str = "int_field";

    #[test]
    fn equals_same_message_success() {
        let mut msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));
        msg1.set_field_value(FIELD_2_NAME.to_owned(), NodeValue::Bool(true));

        let mut msg2 = MockDynamicMessage::new(TestMessage::descriptor());
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));
        msg2.set_field_value(FIELD_2_NAME.to_owned(), NodeValue::Bool(true));

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_true());
    }

    #[test]
    fn equals_different_messages_fails() {
        let mut msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));

        let mut msg2 = MockDynamicMessage::new(TestMessage::descriptor());
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(2));

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_false());
    }

    #[test]
    fn equals_different_descriptors_fails() {
        let mut msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));

        let mut msg2 = MockDynamicMessage::new(TestNestedMessage::descriptor());
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_false());
    }

    #[test]
    fn equals_different_but_compatible_descriptors_succeeds() {
        let mut msg1 = MockDynamicMessage::new(TestBoolValue1::descriptor());
        msg1.set_field_value("value".to_owned(), NodeValue::Bool(true));

        let mut msg2 = MockDynamicMessage::new(TestBoolValue2::descriptor());
        msg2.set_field_value("value".to_owned(), NodeValue::Bool(true));

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_true());
    }

    #[test]
    fn equals_error_field_fails() {
        let msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        msg1.set_next_error(NodeEvaluationError::ConstantValueNotSet);

        let mut msg2 = MockDynamicMessage::new(TestMessage::descriptor());
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::None);

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_false());
    }

    #[test]
    fn equals_handles_empty_messages() {
        let msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        let msg2 = MockDynamicMessage::new(TestMessage::descriptor());

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_true());
    }

    #[test]
    fn equals_handles_different_node_values() {
        let mut msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));
        msg1.set_field_value(FIELD_2_NAME.to_owned(), NodeValue::Bool(true));

        let mut msg2 = MockDynamicMessage::new(TestMessage::descriptor());
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));
        msg2.set_field_value(FIELD_2_NAME.to_owned(), NodeValue::Int32(1));

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_false());
    }

    #[test]
    fn equals_handles_different_list_node_values() {
        let mut msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32List(vec![1, 2, 3]));

        let mut msg2 = MockDynamicMessage::new(TestMessage::descriptor());
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32List(vec![1, 2, 4]));

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_false());
    }

    #[test]
    fn equals_handles_different_message_node_values() {
        let mut msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        let mut nested_msg1 = MockDynamicMessage::new(TestNestedMessage::descriptor());
        nested_msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));
        msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Message(Arc::new(nested_msg1)));

        let mut msg2 = MockDynamicMessage::new(TestMessage::descriptor());
        let mut nested_msg2 = MockDynamicMessage::new(TestNestedMessage::descriptor());
        nested_msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(2));
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Message(Arc::new(nested_msg2)));

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_false());
    }

    #[test]
    fn equals_handles_none_node_values() {
        let mut msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::None);

        let mut msg2 = MockDynamicMessage::new(TestMessage::descriptor());
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::None);

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_true());
    }

    #[test]
    fn equals_handles_different_none_and_some_node_values() {
        let mut msg1 = MockDynamicMessage::new(TestMessage::descriptor());
        msg1.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::None);

        let mut msg2 = MockDynamicMessage::new(TestMessage::descriptor());
        msg2.set_field_value(FIELD_1_NAME.to_owned(), NodeValue::Int32(1));

        assert_that!((&msg1 as &dyn DynamicMessage).equals(&msg2), is_false());
    }
}
