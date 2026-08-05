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

//! Helper functions used for AST tree validation.

use protobuf::MessageFull;
use protobuf::reflect::MessageDescriptor;
use protobuf::reflect::RuntimeFieldType;
use protobuf::reflect::RuntimeType;
use protobuf::well_known_types::any::Any;
use sdv_telemetry_flags::array_subscript_enabled2;
use sdv_telemetry_proto_rust::expression::ConstantLeafNode;
use sdv_telemetry_proto_rust::expression::FieldLeafNode;
use sdv_telemetry_proto_rust::expression::FunctionLeafNode;
use sdv_telemetry_proto_rust::expression::combination_node::ArithmeticOperator;
use sdv_telemetry_proto_rust::expression::combination_node::ListOperator;
use sdv_telemetry_proto_rust::expression::combination_node::LogicalOperator;
use sdv_telemetry_proto_rust::expression::combination_node::Operator as OperatorProto;
use sdv_telemetry_proto_rust::expression::combination_node::RelationalOperator;
use sdv_telemetry_proto_rust::expression::combination_node::RoundingOperator;
use sdv_telemetry_proto_rust::expression::constant_leaf_node::Node_value as NodeValueProto;
use sdv_telemetry_proto_rust::expression::function_leaf_node::Function_type as FunctionLeafNodeTypeProto;
use sdv_telemetry_utils::descriptor_utils::message_descriptor_eq;
use std::fmt;

use crate::node_error::NodeEvaluationError;
use crate::node_factory::DescriptorProvider;

/// Used for compatibility type checking in expression nodes, such as
/// operator-operand compatibility and protobuf field assignment compatibility.
#[derive(Clone, PartialEq, Eq)]
pub enum NodeValueType {
    Bool,
    Int,
    Float,
    Message { descriptor: Option<MessageDescriptor> },
    String,
    ByteList,
    BoolList,
    IntList,
    FloatList,
    MessageList { descriptor: Option<MessageDescriptor> },
}

impl fmt::Debug for NodeValueType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct DebugMessageDescriptor(MessageDescriptor);

        impl fmt::Debug for DebugMessageDescriptor {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct("MessageDescriptor")
                    .field("full_name", &self.0.full_name())
                    .field("proto", self.0.proto())
                    .finish_non_exhaustive()
            }
        }

        match self {
            Self::Bool => write!(f, "Bool"),
            Self::Int => write!(f, "Int"),
            Self::Float => write!(f, "Float"),
            Self::Message { descriptor } => f
                .debug_struct("Message")
                .field(
                    "descriptor",
                    &descriptor
                        .as_ref()
                        .map(|descriptor| DebugMessageDescriptor(descriptor.to_owned())),
                )
                .finish(),
            Self::String => write!(f, "String"),
            Self::ByteList => write!(f, "ByteList"),
            Self::BoolList => write!(f, "BoolList"),
            Self::IntList => write!(f, "IntList"),
            Self::FloatList => write!(f, "FloatList"),
            Self::MessageList { descriptor } => f
                .debug_struct("MessageList")
                .field(
                    "descriptor",
                    &descriptor
                        .as_ref()
                        .map(|descriptor| DebugMessageDescriptor(descriptor.to_owned())),
                )
                .finish(),
        }
    }
}

impl NodeValueType {
    pub fn is_bool(&self) -> bool {
        matches!(self, NodeValueType::Bool)
    }

    pub fn is_numeric(&self) -> bool {
        self.is_int() || self.is_float()
    }

    fn is_float(&self) -> bool {
        matches!(self, NodeValueType::Float)
    }

    fn is_int(&self) -> bool {
        matches!(self, NodeValueType::Int)
    }

    fn is_list(&self) -> bool {
        matches!(
            self,
            NodeValueType::BoolList
                | NodeValueType::IntList
                | NodeValueType::FloatList
                | NodeValueType::MessageList { .. }
        )
    }

    // returns true if `self` is a list type, and `other` is a singular & compatible
    // type to the list
    fn can_apply_list_operator(&self, other: Option<&NodeValueType>) -> bool {
        match self {
            NodeValueType::BoolList => other.is_none_or(|o| o.is_bool()),
            NodeValueType::IntList | NodeValueType::FloatList => {
                other.is_none_or(|o| o.is_numeric())
            }
            NodeValueType::MessageList { descriptor } => {
                other.is_none_or(|o| {
                    // Compatible if the other type is a message and the descriptors
                    // match or not specified in either.
                    let NodeValueType::Message { descriptor: other_descriptor } = o else {
                        return false;
                    };
                    if let (Some(descriptor), Some(other_descriptor)) =
                        (descriptor, other_descriptor)
                    {
                        descriptor == other_descriptor
                    } else {
                        true
                    }
                })
            }
            _ => false,
        }
    }

    pub fn is_compatible(&self, actual: &NodeValueType) -> bool {
        match (self, actual) {
            // MessageBuilder can convert integers to floating points, so assigning an
            // integer to a float field is valid. But the reverse is not true.
            (NodeValueType::Float, NodeValueType::Int)
            | (NodeValueType::FloatList, NodeValueType::IntList) => true,

            (
                NodeValueType::Message { descriptor: expected_descriptor },
                NodeValueType::Message { descriptor: actual_descriptor },
            )
            | (
                NodeValueType::MessageList { descriptor: expected_descriptor },
                NodeValueType::MessageList { descriptor: actual_descriptor },
            ) => match (expected_descriptor, actual_descriptor) {
                (_, None) => {
                    // If the actual descriptor is not known yet, it's valid to assign it to any
                    // message field.
                    true
                }
                (Some(expected_descriptor), Some(actual_descriptor)) => {
                    // Either the message descriptors must be equal...
                    message_descriptor_eq(expected_descriptor, actual_descriptor)
                    // ... or the expected descriptor must be Any, which allows assignment of any
                    // actual descriptor.
                    || message_descriptor_eq(expected_descriptor, &Any::descriptor())
                }
                (None, Some(_)) => false,
            },

            _ => self == actual,
        }
    }
}

/// Implementing types will be able to get its corresponding NodeValueType.
pub trait NodeValueTypeExtension {
    /// Get self's NodeValueType.
    fn get_node_value_type(&self) -> Result<NodeValueType, NodeEvaluationError>;
}

impl NodeValueTypeExtension for ConstantLeafNode {
    fn get_node_value_type(&self) -> Result<NodeValueType, NodeEvaluationError> {
        Ok(match &self.node_value {
            Some(node_value) => match node_value {
                NodeValueProto::BoolValue(_) => NodeValueType::Bool,
                NodeValueProto::Int32Value(_) | NodeValueProto::Int64Value(_) => NodeValueType::Int,
                NodeValueProto::FloatValue(_) | NodeValueProto::DoubleValue(_) => {
                    NodeValueType::Float
                }
                _ => {
                    return Err(NodeEvaluationError::ConstantValueNotSupported {
                        node_value: node_value.clone(),
                    });
                }
            },
            None => return Err(NodeEvaluationError::ConstantValueNotSet),
        })
    }
}

impl NodeValueTypeExtension for FunctionLeafNode {
    fn get_node_value_type(&self) -> Result<NodeValueType, NodeEvaluationError> {
        let function_type =
            self.function_type.as_ref().ok_or(NodeEvaluationError::FunctionLeafNodeNotSet)?;
        Ok(match function_type {
            FunctionLeafNodeTypeProto::GetCurrentTimestamp(_) => NodeValueType::Int,
            _ => return Err(NodeEvaluationError::FunctionLeafNodeNotSupported),
        })
    }
}

pub trait FieldLeafNodeExtension {
    fn get_node_value_type(
        &self,
        descriptor_provider: &dyn DescriptorProvider,
        node_value_types: &[Option<NodeValueType>],
    ) -> Result<Option<NodeValueType>, NodeEvaluationError>;
}

impl FieldLeafNodeExtension for FieldLeafNode {
    fn get_node_value_type(
        &self,
        descriptor_provider: &dyn DescriptorProvider,
        node_value_types: &[Option<NodeValueType>],
    ) -> Result<Option<NodeValueType>, NodeEvaluationError> {
        let maybe_descriptor = self
            .expression_node_index
            .filter(|_| array_subscript_enabled2())
            .map(|index| resolve_expression_descriptor(index, node_value_types))
            .unwrap_or_else(|| {
                descriptor_provider
                    .get_descriptor(&self.source_name)
                    .map_err(NodeEvaluationError::from)
            })?;

        if self.field_names.is_empty() {
            Ok(Some(NodeValueType::Message { descriptor: maybe_descriptor.cloned() }))
        } else if let Some(descriptor) = maybe_descriptor {
            Ok(Some(get_nested_field_type(descriptor, &self.field_names)?))
        } else {
            Ok(None)
        }
    }
}

fn resolve_expression_descriptor(
    index: u32,
    node_value_types: &[Option<NodeValueType>],
) -> Result<Option<&MessageDescriptor>, NodeEvaluationError> {
    let maybe_expr_type = node_value_types
        .get(index as usize)
        .ok_or_else(|| NodeEvaluationError::IndexOutOfBound { n: index as usize })?;
    let Some(expr_type) = maybe_expr_type else {
        return Ok(None);
    };
    match expr_type {
        NodeValueType::Message { descriptor } => Ok(descriptor.as_ref()),
        _ => Err(NodeEvaluationError::WrongNestedFieldType {
            field_name: "expression_node".to_string(),
            e: "Expression node must yield a message".to_string(),
        }),
    }
}

fn get_nested_field_type(
    message_descriptor: &MessageDescriptor,
    field_names: &[String],
) -> Result<NodeValueType, NodeEvaluationError> {
    let field_name = &field_names[0];
    // look up field by name
    match message_descriptor.field_by_name(field_name) {
        Some(field_descriptor) => {
            if field_names.len() == 1 {
                // final field in the chain, return its type
                field_descriptor.runtime_field_type().get_node_value_type()
            } else {
                match field_descriptor.runtime_field_type() {
                    RuntimeFieldType::Singular(RuntimeType::Message(nested_msg_descriptor)) => {
                        // intermediate field must be a singular Message field
                        get_nested_field_type(&nested_msg_descriptor, &field_names[1..])
                    }
                    _ => {
                        // all other intermediate field type is wrong
                        Err(NodeEvaluationError::WrongNestedFieldType {
                            field_name: field_name.clone(),
                            e: "A non-terminal field must be a singular message".to_string(),
                        })
                    }
                }
            }
        }
        _ => Err(NodeEvaluationError::FieldNotFound {
            field_name: field_name.clone(),
            message_name: message_descriptor.full_name().to_string(),
        }),
    }
}

pub trait OperatorProtoExtension {
    /// Helper function to check if operator is unary.
    fn is_unary_operator(&self) -> bool;

    /// Helper function to check if operator requires a right child.
    fn check_right_child(&self, right_index: Option<u32>) -> Result<(), NodeEvaluationError>;

    /// Checks if operands are compatible with operator, and return the node value type
    fn get_node_value_type(
        &self,
        node_value_types: &[Option<NodeValueType>],
        left: usize,
        right: Option<u32>,
    ) -> Result<Option<NodeValueType>, NodeEvaluationError>;
}

impl OperatorProtoExtension for OperatorProto {
    fn is_unary_operator(&self) -> bool {
        // Explicit handling of all valid cases improves maintainability by ensuring:
        //   a) consistent behavior (returns `false`) when new operator group (type) is introduced
        //   b) compile-time error when new operator is added to an existing group
        match self {
            OperatorProto::RelationalOperator(op) => op.enum_value().is_ok_and(|op| match op {
                RelationalOperator::EQ => false,
                RelationalOperator::NOT_EQ => false,
                RelationalOperator::GT => false,
                RelationalOperator::GT_OR_EQ => false,
                RelationalOperator::LT => false,
                RelationalOperator::LT_OR_EQ => false,
                RelationalOperator::CONTAINS => false,
                RelationalOperator::DOES_NOT_CONTAIN => false,
                RelationalOperator::ALL_EQ => false,
            }),
            OperatorProto::LogicalOperator(op) => op.enum_value().is_ok_and(|op| match op {
                LogicalOperator::AND => false,
                LogicalOperator::OR => false,
                LogicalOperator::XOR => false,
                LogicalOperator::NOT => true,
            }),
            OperatorProto::ArithmeticOperator(op) => op.enum_value().is_ok_and(|op| match op {
                ArithmeticOperator::ABSOLUTE => true,
                ArithmeticOperator::ADD => false,
                ArithmeticOperator::DIVIDE => false,
                ArithmeticOperator::MODULO_TRUNC => false,
                ArithmeticOperator::MULTIPLY => false,
                ArithmeticOperator::POWER => false,
                ArithmeticOperator::SUBTRACT => false,
                ArithmeticOperator::UNARY_MINUS => true,
            }),
            OperatorProto::RoundingOperator(op) => op.enum_value().is_ok_and(|op| match op {
                RoundingOperator::FLOOR => true,
                RoundingOperator::ROUND => true,
                RoundingOperator::CEIL => true,
            }),
            OperatorProto::ListOperator(op) => op.enum_value().is_ok_and(|op| match op {
                ListOperator::SUBSCRIPT => false,
                ListOperator::LENGTH => true,
            }),
            _ => false,
        }
    }

    fn check_right_child(&self, right_index: Option<u32>) -> Result<(), NodeEvaluationError> {
        let unary_op = self.is_unary_operator();
        let has_right_child = right_index.is_some();
        if unary_op && has_right_child {
            Err(NodeEvaluationError::UnaryOperatorIncorrectChildren)
        } else if !unary_op && !has_right_child {
            Err(NodeEvaluationError::BinaryOperatorIncorrectChildren)
        } else {
            Ok(())
        }
    }

    fn get_node_value_type(
        &self,
        node_value_types: &[Option<NodeValueType>],
        left_idx: usize,
        right_idx: Option<u32>,
    ) -> Result<Option<NodeValueType>, NodeEvaluationError> {
        let left = &node_value_types[left_idx];
        let get_right = || {
            let idx = right_idx.expect("check_right_child should verify right child exists");
            node_value_types[idx as usize].as_ref()
        };

        match self {
            // relational operator output type = boolean
            OperatorProto::RelationalOperator(op) => {
                match op.enum_value().map_err(|i| NodeEvaluationError::UnknownOperator {
                    op: format!("Relational operator with enum value {i}"),
                })? {
                    RelationalOperator::EQ if left.as_ref().is_none_or(|l| l.is_list()) => {
                        if left.as_ref().is_none_or(|l| l.can_apply_list_operator(get_right())) {
                            Ok(Some(NodeValueType::Bool))
                        } else {
                            Err(NodeEvaluationError::ComparisonOperatorListIncompatibleOperands)
                        }
                    }
                    RelationalOperator::EQ | RelationalOperator::NOT_EQ => {
                        Ok(Some(NodeValueType::Bool))
                    }
                    RelationalOperator::GT
                    | RelationalOperator::GT_OR_EQ
                    | RelationalOperator::LT
                    | RelationalOperator::LT_OR_EQ => {
                        if (left.as_ref().is_none_or(|l| l.is_numeric()))
                            && get_right().is_none_or(|r| r.is_numeric())
                            || (left.as_ref().is_none_or(|l| l.is_bool())
                                && get_right().is_none_or(|r| r.is_bool()))
                        {
                            Ok(Some(NodeValueType::Bool))
                        } else {
                            Err(NodeEvaluationError::ComparisonOperatorIncomptaibleOperands)
                        }
                    }
                    RelationalOperator::CONTAINS | RelationalOperator::DOES_NOT_CONTAIN => {
                        if left.as_ref().is_none_or(|l| l.can_apply_list_operator(get_right())) {
                            Ok(Some(NodeValueType::Bool))
                        } else {
                            Err(NodeEvaluationError::ContainsOperatorIncompatibleOperands)
                        }
                    }
                    RelationalOperator::ALL_EQ => {
                        Err(NodeEvaluationError::DeprecatedOperator { op: self.clone() })
                    }
                }
            }
            // logical operator output type = boolean
            OperatorProto::LogicalOperator(op) => {
                match op.enum_value().map_err(|i| NodeEvaluationError::UnknownOperator {
                    op: format!("Logical operator with enum value {i}"),
                })? {
                    LogicalOperator::AND | LogicalOperator::OR | LogicalOperator::XOR => {
                        if left.as_ref().is_none_or(|l| l.is_bool())
                            && get_right().is_none_or(|r| r.is_bool())
                        {
                            Ok(Some(NodeValueType::Bool))
                        } else {
                            Err(NodeEvaluationError::LogicalOperatorIncompatibleOperands)
                        }
                    }
                    LogicalOperator::NOT => {
                        if left.as_ref().is_none_or(|l| l.is_bool()) {
                            Ok(Some(NodeValueType::Bool))
                        } else {
                            Err(NodeEvaluationError::LogicalOperatorIncompatibleOperands)
                        }
                    }
                }
            }
            // arithmetic operator output type = number
            OperatorProto::ArithmeticOperator(op) => {
                match op.enum_value().map_err(|i| NodeEvaluationError::UnknownOperator {
                    op: format!("Arithmetic operator with enum value {i}"),
                })? {
                    ArithmeticOperator::ADD
                    | ArithmeticOperator::SUBTRACT
                    | ArithmeticOperator::MULTIPLY => {
                        if left.as_ref().is_some_and(|l| l.is_int())
                            && get_right().is_some_and(|r| r.is_int())
                        {
                            Ok(Some(NodeValueType::Int))
                        } else if left.as_ref().is_some_and(|l| l.is_numeric())
                            && get_right().is_some_and(|l| l.is_numeric())
                        {
                            Ok(Some(NodeValueType::Float))
                        } else if left.as_ref().is_none_or(|l| l.is_int())
                            && get_right().is_none_or(|r| r.is_int())
                        {
                            // Type cannot be determined because it can be either int or float.
                            Ok(None)
                        } else if left.as_ref().is_none_or(|l| l.is_numeric())
                            && get_right().is_none_or(|r| r.is_numeric())
                        {
                            // If the known argument is a float, the result will
                            // always be float, not int.
                            Ok(Some(NodeValueType::Float))
                        } else {
                            Err(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands)
                        }
                    }
                    ArithmeticOperator::POWER => {
                        if left.as_ref().is_none_or(|l| l.is_numeric())
                            && get_right().is_none_or(|r| r.is_numeric())
                        {
                            // Any numeric power can potentially be negative, yielding a float value.
                            Ok(Some(NodeValueType::Float))
                        } else {
                            Err(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands)
                        }
                    }
                    ArithmeticOperator::DIVIDE => {
                        if left.as_ref().is_none_or(|l| l.is_numeric())
                            && get_right().is_none_or(|r| r.is_numeric())
                        {
                            Ok(Some(NodeValueType::Float))
                        } else {
                            Err(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands)
                        }
                    }
                    ArithmeticOperator::MODULO_TRUNC => {
                        if left.as_ref().is_none_or(|l| l.is_int())
                            && get_right().is_none_or(|r| r.is_int())
                        {
                            Ok(Some(NodeValueType::Int))
                        } else {
                            Err(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands)
                        }
                    }
                    ArithmeticOperator::UNARY_MINUS => match left {
                        None => Ok(None),
                        Some(left) => {
                            if left.is_int() {
                                Ok(Some(NodeValueType::Int))
                            } else if left.is_numeric() {
                                Ok(Some(NodeValueType::Float))
                            } else {
                                Err(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands)
                            }
                        }
                    },
                    ArithmeticOperator::ABSOLUTE => match left {
                        None => Ok(None),
                        Some(left) => {
                            if left.is_int() {
                                Ok(Some(NodeValueType::Int))
                            } else if left.is_numeric() {
                                Ok(Some(NodeValueType::Float))
                            } else {
                                Err(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands)
                            }
                        }
                    },
                }
            }
            // rounding operator output type = int
            OperatorProto::RoundingOperator(_) => {
                if left.as_ref().is_none_or(|l| l.is_float()) {
                    Ok(Some(NodeValueType::Int))
                } else {
                    Err(NodeEvaluationError::RoundingOperatorIncompatibleOperands)
                }
            }
            OperatorProto::ListOperator(op) => {
                if !array_subscript_enabled2() {
                    return Err(NodeEvaluationError::UnknownOperator { op: format!("{self:?}") });
                }
                match op.enum_value().map_err(|i| NodeEvaluationError::UnknownOperator {
                    op: format!("List operator with enum value {i}"),
                })? {
                    ListOperator::LENGTH => {
                        if left.as_ref().is_some_and(|l| l.is_list()) {
                            Ok(Some(NodeValueType::Int))
                        } else {
                            Err(NodeEvaluationError::LengthIncompatibleOperand)
                        }
                    }
                    ListOperator::SUBSCRIPT => {
                        let right = get_right();
                        if left.as_ref().is_some_and(|l| l.is_list())
                            && right.is_some_and(|r| r.is_int())
                        {
                            match left {
                                Some(NodeValueType::BoolList) => Ok(Some(NodeValueType::Bool)),
                                Some(NodeValueType::IntList) => Ok(Some(NodeValueType::Int)),
                                Some(NodeValueType::FloatList) => Ok(Some(NodeValueType::Float)),
                                Some(NodeValueType::MessageList { descriptor }) => {
                                    Ok(Some(NodeValueType::Message {
                                        descriptor: descriptor.clone(),
                                    }))
                                }
                                _ => Err(NodeEvaluationError::SubscriptIncompatibleListOperand),
                            }
                        } else if left.as_ref().is_some_and(|l| !l.is_list()) {
                            Err(NodeEvaluationError::SubscriptIncompatibleListOperand)
                        } else {
                            Err(NodeEvaluationError::SubscriptIncompatibleIndexOperand)
                        }
                    }
                }
            }
            _ => Err(NodeEvaluationError::UnknownOperator { op: format!("{self:?}") }),
        }
    }
}

impl NodeValueTypeExtension for RuntimeFieldType {
    fn get_node_value_type(&self) -> Result<NodeValueType, NodeEvaluationError> {
        match self {
            RuntimeFieldType::Singular(runtime_type) => runtime_type.get_node_value_type(),
            RuntimeFieldType::Repeated(runtime_type) => {
                match runtime_type
                    .get_node_value_type()
                    .map_err(|_| NodeEvaluationError::UnsupportedRepeatedFieldType)?
                {
                    NodeValueType::Bool => Ok(NodeValueType::BoolList),
                    NodeValueType::Int => Ok(NodeValueType::IntList),
                    NodeValueType::Float => Ok(NodeValueType::FloatList),
                    NodeValueType::Message { descriptor } => {
                        Ok(NodeValueType::MessageList { descriptor: descriptor.clone() })
                    }
                    _ => Err(NodeEvaluationError::UnsupportedRepeatedFieldType),
                }
            }
            RuntimeFieldType::Map(..) => Err(NodeEvaluationError::UnsupportedSingularFieldType),
        }
    }
}

impl NodeValueTypeExtension for RuntimeType {
    fn get_node_value_type(&self) -> Result<NodeValueType, NodeEvaluationError> {
        match self {
            RuntimeType::I32
            | RuntimeType::I64
            | RuntimeType::U32
            | RuntimeType::U64
            | RuntimeType::Enum(_) => Ok(NodeValueType::Int),
            RuntimeType::F32 | RuntimeType::F64 => Ok(NodeValueType::Float),
            RuntimeType::Bool => Ok(NodeValueType::Bool),
            RuntimeType::String => Ok(NodeValueType::String),
            RuntimeType::Message(descriptor) => {
                Ok(NodeValueType::Message { descriptor: Some(descriptor.clone()) })
            }
            RuntimeType::VecU8 => Ok(NodeValueType::ByteList),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::assert_that;
    use googletest::expect_that;
    use googletest::matchers::eq;
    use googletest::matchers::err;
    use googletest::matchers::none;
    use googletest::matchers::ok;
    use googletest::matchers::pat;
    use googletest::matchers::some;
    use protobuf::Message;
    use protobuf::MessageFull;
    use protobuf::reflect::FileDescriptor;
    use protobuf::well_known_types::timestamp::Timestamp;
    use protobuf::well_known_types::wrappers::BoolValue;
    use protobuf::well_known_types::wrappers::FloatValue;
    use protobuf::well_known_types::wrappers::Int32Value;
    use sdv_telemetry_flags::set_array_subscript_enabled2;
    use sdv_telemetry_proto_rust::expression::combination_node::RoundingOperator;
    use sdv_telemetry_test_proto::test_message::TestMessage;
    use sdv_telemetry_test_proto_bool_value::test_bool_value_1::BoolValue as TestBoolValue1;
    use sdv_telemetry_test_proto_bool_value::test_bool_value_2::BoolValue as TestBoolValue2;
    use sdv_telemetry_test_utils::parameterized_test;
    use std::sync::LazyLock;

    // A copy of the `Any` message descriptor, but with slightly adjusted source code info of its
    // file descriptor.
    static ANY_DESCRIPTOR_CLONE: LazyLock<MessageDescriptor> = LazyLock::new(|| {
        let mut file_descriptor_proto = Any::descriptor().file_descriptor_proto().clone();
        file_descriptor_proto.source_code_info.as_mut().unwrap().location.push(
            protobuf::descriptor::source_code_info::Location {
                leading_comments: Some("bla bla".to_owned()),
                ..Default::default()
            },
        );

        let file_descriptor = FileDescriptor::new_dynamic(file_descriptor_proto, &[]).unwrap();
        file_descriptor.message_by_package_relative_name(Any::NAME).unwrap()
    });

    parameterized_test!(
        #[googletest::test]
        is_compatible,

        |base: &NodeValueType, actual: &NodeValueType, expected: bool| {
            let is_compatible = base.is_compatible(actual);

            expect_that!(is_compatible, eq(expected));
        },

        bool_bool: (&NodeValueType::Bool, &NodeValueType::Bool, true),
        int_int: (&NodeValueType::Int, &NodeValueType::Int, true),
        float_float: (&NodeValueType::Float, &NodeValueType::Float, true),
        string_string: (&NodeValueType::String, &NodeValueType::String, true),
        byte_list_byte_list: (&NodeValueType::ByteList, &NodeValueType::ByteList, true),
        bool_list_bool_list: (&NodeValueType::BoolList, &NodeValueType::BoolList, true),
        int_list_int_list: (&NodeValueType::IntList, &NodeValueType::IntList, true),
        float_list_float_list: (&NodeValueType::FloatList, &NodeValueType::FloatList, true),

        // Compatible numeric conversions
        float_int: (&NodeValueType::Float, &NodeValueType::Int, true),
        float_list_int_list: (&NodeValueType::FloatList, &NodeValueType::IntList, true),

        // Incompatible numeric conversions
        int_float: (&NodeValueType::Int, &NodeValueType::Float, false),
        int_list_float_list: (&NodeValueType::IntList, &NodeValueType::FloatList, false),

        // Incompatible mixed types
        int_bool: (&NodeValueType::Int, &NodeValueType::Bool, false),
        bool_int: (&NodeValueType::Bool, &NodeValueType::Int, false),
        float_string: (&NodeValueType::Float, &NodeValueType::String, false),
        string_float: (&NodeValueType::String, &NodeValueType::Float, false),
        bool_string: (&NodeValueType::Bool, &NodeValueType::String, false),
        string_bool: (&NodeValueType::String, &NodeValueType::Bool, false),

        // List vs. single
        int_list_int: (&NodeValueType::IntList, &NodeValueType::Int, false),
        int_int_list: (&NodeValueType::Int, &NodeValueType::IntList, false),
        float_list_float: (&NodeValueType::FloatList, &NodeValueType::Float, false),
        float_float_list: (&NodeValueType::Float, &NodeValueType::FloatList, false),
        bool_list_bool: (&NodeValueType::BoolList, &NodeValueType::Bool, false),
        bool_bool_list: (&NodeValueType::Bool, &NodeValueType::BoolList, false),
        message_message_list: (&NodeValueType::Message { descriptor: None }, &NodeValueType::MessageList { descriptor: None }, false),
        message_list_message: (&NodeValueType::MessageList { descriptor: None }, &NodeValueType::Message { descriptor: None }, false),

        // Message types
        message_message_none: (&NodeValueType::Message { descriptor: None }, &NodeValueType::Message { descriptor: None }, true),
        message_message_same: (&NodeValueType::Message { descriptor: Some(Timestamp::descriptor()) }, &NodeValueType::Message { descriptor: Some(Timestamp::descriptor()) }, true),
        message_message_different: (&NodeValueType::Message { descriptor: Some(Timestamp::descriptor()) }, &NodeValueType::Message { descriptor: Some(TestMessage::descriptor()) }, false),

        // Check that assigning works, even if the messages are defined in different proto files, as
        // long as they are compatible.
        message_same_definition_but_different_file: (&NodeValueType::Message { descriptor: Some(TestBoolValue1::descriptor()) }, &NodeValueType::Message { descriptor: Some(TestBoolValue2::descriptor()) }, true),
        message_same_definition_but_different_file_different_package: (&NodeValueType::Message { descriptor: Some(BoolValue::descriptor()) }, &NodeValueType::Message { descriptor: Some(TestBoolValue2::descriptor()) }, false),

        message_any_message: (&NodeValueType::Message { descriptor: Some(Any::descriptor()) }, &NodeValueType::Message { descriptor: Some(Timestamp::descriptor()) }, true),
        // You can assign whatever message you want to an Any message.
        message_any_message_any: (&NodeValueType::Message { descriptor: Some(Any::descriptor()) }, &NodeValueType::Message { descriptor: Some(Any::descriptor()) }, true),
        message_any_message_none: (&NodeValueType::Message { descriptor: Some(Any::descriptor()) }, &NodeValueType::Message { descriptor: None }, true),

        message_any_message2: (&NodeValueType::Message { descriptor: Some(ANY_DESCRIPTOR_CLONE.to_owned()) }, &NodeValueType::Message { descriptor: Some(Timestamp::descriptor()) }, true),
        // You can assign whatever message you want to an Any message.
        message_any_message_any2: (&NodeValueType::Message { descriptor: Some(ANY_DESCRIPTOR_CLONE.to_owned()) }, &NodeValueType::Message { descriptor: Some(ANY_DESCRIPTOR_CLONE.to_owned()) }, true),
        message_any_message_none2: (&NodeValueType::Message { descriptor: Some(ANY_DESCRIPTOR_CLONE.to_owned()) }, &NodeValueType::Message { descriptor: None }, true),

        // You cannot assign Any to a field that is not Any itself.
        message_message_any2: (&NodeValueType::Message { descriptor: Some(Timestamp::descriptor()) }, &NodeValueType::Message { descriptor: Some(Any::descriptor()) }, false),

        message_any_message_any3: (&NodeValueType::Message { descriptor: Some(ANY_DESCRIPTOR_CLONE.to_owned()) }, &NodeValueType::Message { descriptor: Some(Any::descriptor()) }, true),
        message_any_message_any4: (&NodeValueType::Message { descriptor: Some(Any::descriptor()) }, &NodeValueType::Message { descriptor: Some(ANY_DESCRIPTOR_CLONE.to_owned()) }, true),

        message_list_message_list_none: (&NodeValueType::MessageList { descriptor: None }, &NodeValueType::MessageList { descriptor: None }, true),
        message_list_message_list_same: (&NodeValueType::MessageList { descriptor: Some(Timestamp::descriptor()) }, &NodeValueType::MessageList { descriptor: Some(Timestamp::descriptor()) }, true),
        message_list_message_list_different: (&NodeValueType::MessageList { descriptor: Some(Timestamp::descriptor()) }, &NodeValueType::MessageList { descriptor: Some(TestMessage::descriptor()) }, false),

        // Check that assigning works, even if the messages are defined in different proto files, as
        // long as they are compatible.
        message_list_same_definition_but_different_file: (&NodeValueType::MessageList { descriptor: Some(TestBoolValue1::descriptor()) }, &NodeValueType::MessageList { descriptor: Some(TestBoolValue2::descriptor()) }, true),
        message_list_same_definition_but_different_file_different_package: (&NodeValueType::MessageList { descriptor: Some(BoolValue::descriptor()) }, &NodeValueType::MessageList { descriptor: Some(TestBoolValue2::descriptor()) }, false),

        message_list_any_message_list: (&NodeValueType::MessageList { descriptor: Some(Any::descriptor()) }, &NodeValueType::MessageList { descriptor: Some(Timestamp::descriptor()) }, true),
        // You can assign whatever message you want to an Any message.
        message_list_any_message_list_any: (&NodeValueType::MessageList { descriptor: Some(Any::descriptor()) }, &NodeValueType::MessageList { descriptor: Some(Any::descriptor()) }, true),
        message_list_any_message_list_none: (&NodeValueType::MessageList { descriptor: Some(Any::descriptor()) }, &NodeValueType::MessageList { descriptor: None }, true),

        // You cannot assign Any to a field that is not Any itself.
        message_list_message_list_any: (&NodeValueType::MessageList { descriptor: Some(Timestamp::descriptor()) }, &NodeValueType::MessageList { descriptor: Some(Any::descriptor()) }, false),
    );

    parameterized_test!(
        #[test]
        is_bool,

        |expected, value_type: NodeValueType| {
            assert_eq!(
                value_type.is_bool(),
                expected,
                "{value_type:?}.is_bool() should be {expected:?}"
            );
        },

        bool: (true, NodeValueType::Bool,),

        int: (false, NodeValueType::Int,),
        float: (false, NodeValueType::Float,),
        string: (false, NodeValueType::String,),
        float_list: (false, NodeValueType::FloatList,),
    );

    parameterized_test!(
        #[test]
        is_numeric,

        |expected, value_type: NodeValueType| {
            assert_eq!(
                value_type.is_numeric(),
                expected,
                "{value_type:?}.is_numeric() should be {expected:?}"
            );
        },

        int: (true, NodeValueType::Int,),
        float: (true, NodeValueType::Float,),

        bool: (false, NodeValueType::Bool,),
        int_list: (false, NodeValueType::IntList,),
        float_list: (false, NodeValueType::FloatList,),
    );

    parameterized_test!(
        #[test]
        is_int,

        |expected, value_type: NodeValueType| {
            assert_eq!(
                value_type.is_int(),
                expected,
                "{value_type:?}.is_int() should be {expected:?}"
            );
        },

        int: (true, NodeValueType::Int,),

        bool: (false, NodeValueType::Bool,),
        float: (false, NodeValueType::Float,),
        string: (false, NodeValueType::String,),
        int_list: (false, NodeValueType::IntList,),
    );

    parameterized_test!(
        #[test]
        is_float,

        |expected, value_type: NodeValueType| {
            assert_eq!(
                value_type.is_float(),
                expected,
                "{value_type:?}.is_float() should be {expected:?}"
            );
        },

        float: (true, NodeValueType::Float,),

        bool: (false, NodeValueType::Bool,),
        int: (false, NodeValueType::Int,),
        string: (false, NodeValueType::String,),
        float_list: (false, NodeValueType::FloatList,),
    );

    parameterized_test!(
        #[test]
        can_apply_list_operator_for,

        |expected, value_type: NodeValueType, other: Option<&NodeValueType>| {
            assert_eq!(
                value_type.can_apply_list_operator(other),
                expected,
                "{value_type:?}.can_apply_list_operator({other:?}) should be {expected:?}"
            );
        },

        bool_list_on_none: (true, NodeValueType::BoolList, None,),
        bool_list_on_bool: (true, NodeValueType::BoolList, Some(&NodeValueType::Bool),),
        bool_list_on_int: (false, NodeValueType::BoolList, Some(&NodeValueType::Int),),

        int_list_on_none: (true, NodeValueType::IntList, None,),
        int_list_on_int: (true, NodeValueType::IntList, Some(&NodeValueType::Float),),
        int_list_on_float: (true, NodeValueType::IntList, Some(&NodeValueType::Int),),
        int_list_on_bool: (false, NodeValueType::IntList, Some(&NodeValueType::Bool),),

        float_list_on_none: (true, NodeValueType::FloatList, None,),
        float_list_on_int: (true, NodeValueType::FloatList, Some(&NodeValueType::Int),),
        float_list_on_float: (true, NodeValueType::FloatList, Some(&NodeValueType::Float),),
        float_list_on_bool: (false, NodeValueType::FloatList, Some(&NodeValueType::Bool),),

        message_list_with_none_descriptor_on_none: (
            true,
            NodeValueType::MessageList { descriptor: None },
            None,
        ),
        message_list_with_some_descriptor_on_none: (
            true,
            NodeValueType::MessageList { descriptor: Some(Int32Value::descriptor()) },
            None,
        ),
        message_list_with_int_descriptor_on_message_with_int_descriptor: (
            true,
            NodeValueType::MessageList { descriptor: Some(Int32Value::descriptor()) },
            Some(&NodeValueType::Message { descriptor: Some(Int32Value::descriptor()) }),
        ),
        message_list_with_int_descriptor_on_message_with_none_descriptor: (
            true,
            NodeValueType::MessageList { descriptor: Some(Int32Value::descriptor()) },
            Some(&NodeValueType::Message { descriptor: None }),
        ),
        message_list_with_none_descriptor_on_message_with_int_descriptor: (
            true,
            NodeValueType::MessageList { descriptor: None },
            Some(&NodeValueType::Message { descriptor: Some(Int32Value::descriptor()) }),
        ),
        message_list_with_none_descriptor_on_message_with_none_descriptor: (
            true,
            NodeValueType::MessageList { descriptor: None },
            Some(&NodeValueType::Message { descriptor: None }),
        ),
        message_list_with_float_descriptor_on_message_with_int_descriptor: (
            false,
            NodeValueType::MessageList { descriptor: Some(FloatValue::descriptor()) },
            Some(&NodeValueType::Message { descriptor: Some(Int32Value::descriptor()) }),
        ),
        message_list_on_bool: (
            false,
            NodeValueType::MessageList { descriptor: Some(FloatValue::descriptor()) },
            Some(&NodeValueType::Bool),
        ),
        message_list_on_int: (
            false,
            NodeValueType::MessageList { descriptor: Some(FloatValue::descriptor()) },
            Some(&NodeValueType::Int),
        ),

        bool_on_none: (false, NodeValueType::Bool, None,),
        int_on_none: (false, NodeValueType::Int, None,),
        float_on_none: (false, NodeValueType::Float, None,),
        message_with_none_descriptor_on_none: (false, NodeValueType::Message { descriptor: None }, None,),
        message_with_some_descriptor_on_none: (false, NodeValueType::Message { descriptor: Some(Int32Value::descriptor()) }, None,),
        // `ByteList` does not currently support edge processing.
        byte_list_on_none: (false, NodeValueType::ByteList, None,),
    );

    parameterized_test!(
        #[test]
        operator_proto_get_node_value_type,

        |op: OperatorProto, left: Option<NodeValueType>, right: Option<NodeValueType>, matcher| {
            set_array_subscript_enabled2(true);
            let node_value_types = [left, right];
            let right_index = if op.is_unary_operator() { None } else { Some (1) };
            assert_that!(
                op.get_node_value_type(&node_value_types, 0, right_index),
                matcher
            );
        },

        eq_int_int: (OperatorProto::RelationalOperator(RelationalOperator::EQ.into()), Some(NodeValueType::Int), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Bool)))),
        eq_int_float: (OperatorProto::RelationalOperator(RelationalOperator::EQ.into()), Some(NodeValueType::Int), Some(NodeValueType::Float), ok(some(eq(&NodeValueType::Bool)))),
        eq_bool_bool: (OperatorProto::RelationalOperator(RelationalOperator::EQ.into()), Some(NodeValueType::Bool), Some(NodeValueType::Bool), ok(some(eq(&NodeValueType::Bool)))),
        eq_int_list_int: (OperatorProto::RelationalOperator(RelationalOperator::EQ.into()), Some(NodeValueType::IntList), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Bool)))),
        eq_bool_list_int_err: (OperatorProto::RelationalOperator(RelationalOperator::EQ.into()), Some(NodeValueType::BoolList), Some(NodeValueType::Int), err(pat!(NodeEvaluationError::ComparisonOperatorListIncompatibleOperands))),
        not_eq_int_int: (OperatorProto::RelationalOperator(RelationalOperator::NOT_EQ.into()), Some(NodeValueType::Int), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Bool)))),
        all_eq_deprecated: (OperatorProto::RelationalOperator(RelationalOperator::ALL_EQ.into()), Some(NodeValueType::IntList), Some(NodeValueType::Int), err(pat!(NodeEvaluationError::DeprecatedOperator{..}))),

        gt_int_int: (OperatorProto::RelationalOperator(RelationalOperator::GT.into()), Some(NodeValueType::Int), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Bool)))),
        gt_bool_bool: (OperatorProto::RelationalOperator(RelationalOperator::GT.into()), Some(NodeValueType::Bool), Some(NodeValueType::Bool), ok(some(eq(&NodeValueType::Bool)))),
        gt_or_eq_int_float: (OperatorProto::RelationalOperator(RelationalOperator::GT_OR_EQ.into()), Some(NodeValueType::Int), Some(NodeValueType::Float), ok(some(eq(&NodeValueType::Bool)))),
        lt_float_float: (OperatorProto::RelationalOperator(RelationalOperator::LT.into()), Some(NodeValueType::Float), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Bool)))),
        lt_or_eq_float_float: (OperatorProto::RelationalOperator(RelationalOperator::LT_OR_EQ.into()), Some(NodeValueType::Float), Some(NodeValueType::Float), ok(some(eq(&NodeValueType::Bool)))),
        gt_or_eq_int_bool_err: (OperatorProto::RelationalOperator(RelationalOperator::GT_OR_EQ.into()), Some(NodeValueType::Int), Some(NodeValueType::Bool), err(pat!(NodeEvaluationError::ComparisonOperatorIncomptaibleOperands))),
        gt_int_string_err: (OperatorProto::RelationalOperator(RelationalOperator::GT.into()), Some(NodeValueType::Int), Some(NodeValueType::String), err(pat!(NodeEvaluationError::ComparisonOperatorIncomptaibleOperands))),

        contains_intlist_int: (OperatorProto::RelationalOperator(RelationalOperator::CONTAINS.into()), Some(NodeValueType::IntList), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Bool)))),
        contains_intlist_float: (OperatorProto::RelationalOperator(RelationalOperator::CONTAINS.into()), Some(NodeValueType::IntList), Some(NodeValueType::Float), ok(some(eq(&NodeValueType::Bool)))),
        contains_boollist_bool: (OperatorProto::RelationalOperator(RelationalOperator::CONTAINS.into()), Some(NodeValueType::BoolList), Some(NodeValueType::Bool), ok(some(eq(&NodeValueType::Bool)))),
        does_not_contain_floatlist_int: (OperatorProto::RelationalOperator(RelationalOperator::DOES_NOT_CONTAIN.into()), Some(NodeValueType::FloatList), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Bool)))),
        contains_intlist_bool_err: (OperatorProto::RelationalOperator(RelationalOperator::CONTAINS.into()), Some(NodeValueType::IntList), Some(NodeValueType::Bool), err(pat!(NodeEvaluationError::ContainsOperatorIncompatibleOperands))),
        contains_int_intlist_err: (OperatorProto::RelationalOperator(RelationalOperator::CONTAINS.into()), Some(NodeValueType::Int), Some(NodeValueType::IntList), err(pat!(NodeEvaluationError::ContainsOperatorIncompatibleOperands))),

        and_bool_bool: (OperatorProto::LogicalOperator(LogicalOperator::AND.into()), Some(NodeValueType::Bool), Some(NodeValueType::Bool), ok(some(eq(&NodeValueType::Bool)))),
        or_bool_bool: (OperatorProto::LogicalOperator(LogicalOperator::OR.into()), Some(NodeValueType::Bool), Some(NodeValueType::Bool), ok(some(eq(&NodeValueType::Bool)))),
        xor_bool_bool: (OperatorProto::LogicalOperator(LogicalOperator::XOR.into()), Some(NodeValueType::Bool), Some(NodeValueType::Bool), ok(some(eq(&NodeValueType::Bool)))),
        and_bool_int_err: (OperatorProto::LogicalOperator(LogicalOperator::AND.into()), Some(NodeValueType::Bool), Some(NodeValueType::Int), err(pat!(NodeEvaluationError::LogicalOperatorIncompatibleOperands))),
        or_int_bool_err: (OperatorProto::LogicalOperator(LogicalOperator::OR.into()), Some(NodeValueType::Int), Some(NodeValueType::Bool), err(pat!(NodeEvaluationError::LogicalOperatorIncompatibleOperands))),
        not_bool: (OperatorProto::LogicalOperator(LogicalOperator::NOT.into()), Some(NodeValueType::Bool), None, ok(some(eq(&NodeValueType::Bool)))),
        not_int_err: (OperatorProto::LogicalOperator(LogicalOperator::NOT.into()), Some(NodeValueType::Int), None, err(pat!(NodeEvaluationError::LogicalOperatorIncompatibleOperands))),

        add_int_int: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ADD.into()), Some(NodeValueType::Int), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Int)))),
        subtract_float_int: (OperatorProto::ArithmeticOperator(ArithmeticOperator::SUBTRACT.into()), Some(NodeValueType::Float), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Float)))),
        multiply_int_float: (OperatorProto::ArithmeticOperator(ArithmeticOperator::MULTIPLY.into()), Some(NodeValueType::Int), Some(NodeValueType::Float), ok(some(eq(&NodeValueType::Float)))),
        add_float_float: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ADD.into()), Some(NodeValueType::Float), Some(NodeValueType::Float), ok(some(eq(&NodeValueType::Float)))),
        add_int_bool_err: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ADD.into()), Some(NodeValueType::Int), Some(NodeValueType::Bool), err(pat!(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands))),
        add_int_none: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ADD.into()), Some(NodeValueType::Int), None, ok(eq(&None))),

        divide_int_int: (OperatorProto::ArithmeticOperator(ArithmeticOperator::DIVIDE.into()), Some(NodeValueType::Int), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Float)))),
        power_float_int: (OperatorProto::ArithmeticOperator(ArithmeticOperator::POWER.into()), Some(NodeValueType::Float), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Float)))),
        divide_int_string_err: (OperatorProto::ArithmeticOperator(ArithmeticOperator::DIVIDE.into()), Some(NodeValueType::Int), Some(NodeValueType::String), err(pat!(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands))),
        power_int_string_err: (OperatorProto::ArithmeticOperator(ArithmeticOperator::POWER.into()), Some(NodeValueType::Int), Some(NodeValueType::String), err(pat!(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands))),

        modulo_int_int: (OperatorProto::ArithmeticOperator(ArithmeticOperator::MODULO_TRUNC.into()), Some(NodeValueType::Int), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Int)))),
        modulo_int_float_err: (OperatorProto::ArithmeticOperator(ArithmeticOperator::MODULO_TRUNC.into()), Some(NodeValueType::Int), Some(NodeValueType::Float), err(pat!(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands))),

        unary_minus_int: (OperatorProto::ArithmeticOperator(ArithmeticOperator::UNARY_MINUS.into()), Some(NodeValueType::Int), None, ok(some(eq(&NodeValueType::Int)))),
        unary_minus_float: (OperatorProto::ArithmeticOperator(ArithmeticOperator::UNARY_MINUS.into()), Some(NodeValueType::Float), None, ok(some(eq(&NodeValueType::Float)))),
        unary_minus_none: (OperatorProto::ArithmeticOperator(ArithmeticOperator::UNARY_MINUS.into()), None, None, ok(none())),
        unary_minus_bool_err: (OperatorProto::ArithmeticOperator(ArithmeticOperator::UNARY_MINUS.into()), Some(NodeValueType::Bool), None, err(pat!(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands))),
        absolute_int: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ABSOLUTE.into()), Some(NodeValueType::Int), None, ok(some(eq(&NodeValueType::Int)))),
        absolute_float: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ABSOLUTE.into()), Some(NodeValueType::Float), None, ok(some(eq(&NodeValueType::Float)))),
        absolute_minus_none: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ABSOLUTE.into()), None, None, ok(none())),
        absolute_minus_bool_err: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ABSOLUTE.into()), Some(NodeValueType::Bool), None, err(pat!(NodeEvaluationError::ArithmeticOperatorIncompatibleOperands))),

        floor_float: (OperatorProto::RoundingOperator(RoundingOperator::FLOOR.into()), Some(NodeValueType::Float), None, ok(some(eq(&NodeValueType::Int)))),
        ceil_float: (OperatorProto::RoundingOperator(RoundingOperator::CEIL.into()), Some(NodeValueType::Float), None, ok(some(eq(&NodeValueType::Int)))),
        round_float: (OperatorProto::RoundingOperator(RoundingOperator::ROUND.into()), Some(NodeValueType::Float), None, ok(some(eq(&NodeValueType::Int)))),
        floor_int_err: (OperatorProto::RoundingOperator(RoundingOperator::FLOOR.into()), Some(NodeValueType::Int), None, err(pat!(NodeEvaluationError::RoundingOperatorIncompatibleOperands))),

        add_float_none: (OperatorProto::ArithmeticOperator(ArithmeticOperator::ADD.into()), Some(NodeValueType::Float), None, ok(some(eq(&NodeValueType::Float)))),
        gt_int_none: (OperatorProto::RelationalOperator(RelationalOperator::GT.into()), Some(NodeValueType::Int), None, ok(some(eq(&NodeValueType::Bool)))),
        modulo_int_none: (OperatorProto::ArithmeticOperator(ArithmeticOperator::MODULO_TRUNC.into()), Some(NodeValueType::Int), None, ok(some(eq(&NodeValueType::Int)))),

        length_int_list: (OperatorProto::ListOperator(ListOperator::LENGTH.into()), Some(NodeValueType::IntList), None, ok(some(eq(&NodeValueType::Int)))),
        length_bool_list: (OperatorProto::ListOperator(ListOperator::LENGTH.into()), Some(NodeValueType::BoolList), None, ok(some(eq(&NodeValueType::Int)))),
        length_float_list: (OperatorProto::ListOperator(ListOperator::LENGTH.into()), Some(NodeValueType::FloatList), None, ok(some(eq(&NodeValueType::Int)))),
        length_message_list: (OperatorProto::ListOperator(ListOperator::LENGTH.into()), Some(NodeValueType::MessageList { descriptor: None }), None, ok(some(eq(&NodeValueType::Int)))),
        length_none: (OperatorProto::ListOperator(ListOperator::LENGTH.into()), None, None, err(pat!(NodeEvaluationError::LengthIncompatibleOperand))),
        length_int_err: (OperatorProto::ListOperator(ListOperator::LENGTH.into()), Some(NodeValueType::Int), None, err(pat!(NodeEvaluationError::LengthIncompatibleOperand))),

        subscript_int_list_int: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), Some(NodeValueType::IntList), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Int)))),
        subscript_bool_list_int: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), Some(NodeValueType::BoolList), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Bool)))),
        subscript_float_list_int: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), Some(NodeValueType::FloatList), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Float)))),
        subscript_message_list_int: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), Some(NodeValueType::MessageList { descriptor: None }), Some(NodeValueType::Int), ok(some(eq(&NodeValueType::Message { descriptor: None })))),
        subscript_int_list_none: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), Some(NodeValueType::IntList), None, err(pat!(NodeEvaluationError::SubscriptIncompatibleIndexOperand))),
        subscript_none_int: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), None, Some(NodeValueType::Int), err(pat!(NodeEvaluationError::SubscriptIncompatibleIndexOperand))),
        subscript_none_none: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), None, None, err(pat!(NodeEvaluationError::SubscriptIncompatibleIndexOperand))),
        subscript_int_err: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), Some(NodeValueType::Int), Some(NodeValueType::Int), err(pat!(NodeEvaluationError::SubscriptIncompatibleListOperand))),
        subscript_int_list_float_err: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), Some(NodeValueType::IntList), Some(NodeValueType::Float), err(pat!(NodeEvaluationError::SubscriptIncompatibleIndexOperand)))
    );

    parameterized_test!(
        #[test]
        operator_proto_get_node_value_type_flag_disabled,

        |op: OperatorProto, left: Option<NodeValueType>, right: Option<NodeValueType>, matcher| {
            set_array_subscript_enabled2(false);
            let node_value_types = [left, right];
            let right_index = if op.is_unary_operator() { None } else { Some (1) };
            let res = op.get_node_value_type(&node_value_types, 0, right_index);
            set_array_subscript_enabled2(true); // Restore
            assert_that!(res, matcher);
        },

        subscript_int_list_int: (OperatorProto::ListOperator(ListOperator::SUBSCRIPT.into()), Some(NodeValueType::IntList), Some(NodeValueType::Int), err(pat!(NodeEvaluationError::UnknownOperator { .. }))),
        length_int_list: (OperatorProto::ListOperator(ListOperator::LENGTH.into()), Some(NodeValueType::IntList), None, err(pat!(NodeEvaluationError::UnknownOperator { .. })))
    );
}
