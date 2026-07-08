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

use futures::FutureExt;
use futures::TryFutureExt;
use futures::future;
use futures::future::BoxFuture;
use protobuf::reflect::MessageDescriptor;
use sdv_telemetry_proto_rust::expression::combination_node::Operator as OperatorProto;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use crate::dynamic_message::DynamicMessage;
use crate::node_error::NodeEvaluationError;
use crate::node_evaluation_context::NodeEvaluationContext;
use crate::node_evaluation_state::NodeEvaluationState;
use crate::node_factory::MessageProvider;
use crate::node_value::{NodeValue, OperationState};
use crate::node_value_type::OperatorProtoExtension;

const EMPTY: &str = "Empty";

#[derive(Clone)]
pub enum MessageSource {
    Publisher {
        /// Name of the publisher producing the data.
        publisher_name: String,

        /// Provider of the latest published messages.
        message_provider: Arc<dyn MessageProvider>,
    },
    Expression(Arc<Node>),
}

impl fmt::Debug for MessageSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MessageSource::Publisher { publisher_name, .. } => {
                write!(f, "Publisher({publisher_name})")
            }
            MessageSource::Expression(node) => write!(f, "Expression({node:#?})"),
        }
    }
}

/// Rust representation of a protobuf Node.
/// The enum variants have 1-1 correspondence with a protobuf Node.
/// For detailed explanation, see expression.proto.
pub enum Node {
    /// Corresponds to ConstantLeafNode message.
    ConstantLeaf {
        /// Constant value.
        value: NodeValue,
    },
    /// Leaf node that is the field value of a published message.
    FieldLeaf {
        /// Source of the message (either publisher name or expression).
        source: MessageSource,

        /// Field names indicating which value to read.
        fields: Vec<String>,
    },
    /// Non-leaf variant holding a value computed from left and right children.
    /// Protobuf Nodes use index to represent left and right child nodes, Rust Nodes
    /// have direct references to the child nodes.
    Combination {
        /// Operator used to compute a value between left and right child nodes.
        operator: OperatorProto,

        /// Reference to the left child.
        /// Option<T> means the variable can either hold nothing or T. Rust
        /// variables cannot be null by default so we use Option<T>.
        /// Arc<T> means it is holding an atomic reference-counted pointer to T.
        left: Option<Arc<Node>>,

        /// Reference to the right child.
        right: Option<Arc<Node>>,
    },

    FunctionLeaf {
        function: FunctionType,
    },

    /// Node to build a message and assign its fields based on other nodes.
    MessageBuilder {
        descriptor: MessageDescriptor,
        field_assignments: HashMap<String, Arc<Node>>,
        dynamic_message_builder: DynamicMessageBuilder,
    },
}

/// A function for constructing an instance of `DynamicMessage` for the
/// provided descriptor and field values.
pub type DynamicMessageBuilder =
    fn(MessageDescriptor, HashMap<String, NodeValue>) -> Box<dyn DynamicMessage>;

pub enum FunctionType {
    GetCurrentTimestamp { time_source: TimeSource },
}

#[derive(Debug)]
pub enum TimeSource {
    RealtimeClock,
    MonotonicTimeSinceBoot,
    MonotonicTimeSinceBootOrResume,
}

impl Node {
    /// Evaluate AST recursively with messages from the "message_provider".
    pub fn evaluate(
        self: &Arc<Self>,
        context: Arc<NodeEvaluationContext>,
    ) -> BoxFuture<'static, Result<NodeValue, NodeEvaluationError>> {
        let state = Arc::new(NodeEvaluationState::new(context));
        self.evaluate_with_state(state).map_ok(|(value, _state)| value).boxed()
    }

    /// Evaluate AST recursively and use cached messages from the state
    /// to ensure expression evaluation uses the same message in different branches.
    pub fn evaluate_with_state(
        self: &Arc<Self>,
        state: Arc<NodeEvaluationState>,
    ) -> BoxFuture<'static, Result<(NodeValue, Arc<NodeEvaluationState>), NodeEvaluationError>>
    {
        match self.as_ref() {
            Node::ConstantLeaf { value } => {
                // Base case of recursion: node is a leaf node, return value
                future::ready(Ok((value.clone(), state))).boxed()
            }
            Node::FieldLeaf { source, .. } => {
                let self_clone = Arc::clone(self);
                match source {
                    MessageSource::Expression(expression_node) => {
                        let state = Arc::clone(&state);
                        expression_node
                            .evaluate_with_state(state)
                            .map_ok(|(node_value, state)| {
                                (node_value.get_message().cloned(), state)
                            })
                            .boxed()
                    }
                    MessageSource::Publisher { publisher_name, message_provider } => {
                        let message_provider = Arc::clone(message_provider);
                        let state_clone = Arc::clone(&state);
                        state
                            .get_or_add(publisher_name, move |pub_name| {
                                message_provider.get_message(pub_name)
                            })
                            .map_ok(move |maybe_msg| (maybe_msg, state_clone))
                            .err_into()
                            .boxed()
                    }
                }
                .and_then(move |(maybe_msg, state)| {
                    let Node::FieldLeaf { fields, .. } = self_clone.as_ref() else {
                        panic!("Captured node is not a field leaf node: {self_clone:?}");
                    };

                    future::ready(
                        maybe_msg
                            .map_or_else(
                                || Ok(NodeValue::None),
                                |msg| NodeValue::extract_value(msg, fields),
                            )
                            .map(|value| (value, state)),
                    )
                })
                .boxed()
            }
            Node::Combination { left, .. } => {
                // evaluate left branch recursively
                let self_clone = Arc::clone(self);
                left
                    .as_ref()
                    .expect(
                    "Incorrect Node! Node construction should have verified that \
                        every non-leaf Node has a left child, but evaluate() encountered \
                        a node without left child",
                    )
                    .evaluate_with_state(state)
                    .and_then(move |(left_value, state)| {
                        let Node::Combination { operator, right, .. } = self_clone.as_ref() else {
                            panic!("Captured node is not a combination node: {self_clone:?}");
                        };

                        // If unary operator, then operate on self.
                        // If binary operator, then [left] <operator> [right]
                        // The function short-circuits if possible.
                        match NodeValue::operate(Cow::Owned(left_value), operator) {
                            Ok(OperationState::Finished(result)) => future::ready(Ok((result, state))).boxed(),
                            Ok(OperationState::RightOperandRequired(operate)) => {
                                right
                                    .as_ref()
                                    .unwrap_or_else(|| {
                                        if operator.is_unary_operator() {
                                            panic!(
                                                "When the operator is unary, NodeValue should not invoke \
                                                right operand's provider function"
                                            );
                                        } else {
                                            panic!(
                                                "Incorrect Node! Node construction should have verified that \
                                                nodes with binary operator specify two children, but evaluate() \
                                                encountered a node with binary operator but no right child"
                                            );
                                        }
                                    })
                                    .evaluate_with_state(state)
                                    .and_then(move |(right_value, state)| {
                                        future::ready(
                                            operate(&right_value).map(|value| (value, state))
                                        )
                                    })
                                    .boxed()
                            }
                            Err(err) => future::ready(Err(err)).boxed(),
                        }
                    })
                    .boxed()
            }
            Node::FunctionLeaf { function } => match function {
                FunctionType::GetCurrentTimestamp { time_source } => {
                    let timestamp = match time_source {
                        TimeSource::RealtimeClock => state.get_context().unix_timestamp,
                        TimeSource::MonotonicTimeSinceBoot => {
                            state.get_context().monotonic_time_since_boot
                        }
                        TimeSource::MonotonicTimeSinceBootOrResume => {
                            state.get_context().monotonic_time_since_boot_or_resume
                        }
                    };
                    future::ready(Ok((NodeValue::Int64(timestamp.0), state))).boxed()
                }
            },
            Node::MessageBuilder { .. } => {
                let self_clone = Arc::clone(self);
                async move {
                    let Node::MessageBuilder {
                        descriptor,
                        dynamic_message_builder,
                        field_assignments,
                    } = self_clone.as_ref()
                    else {
                        // `self_clone` is a clone of the outer `self`, which is a `MessageBuilder` node.
                        // It cannot suddenly change its type.
                        unreachable!();
                    };

                    let mut values = HashMap::new();
                    let mut state = state;
                    for (field_name, child_node) in field_assignments {
                        let (value, next_state) = child_node.evaluate_with_state(state).await?;
                        values.insert(field_name.clone(), value);
                        state = next_state;
                    }

                    Ok((
                        NodeValue::Message(Arc::from(dynamic_message_builder(
                            descriptor.clone(),
                            values,
                        ))),
                        state,
                    ))
                }
                .boxed()
            }
        }
    }

    pub fn get_node_publishers<'a>(self: &'a Arc<Self>, publisher_names: &mut HashSet<&'a str>) {
        match self.as_ref() {
            Node::ConstantLeaf { .. } | Node::FunctionLeaf { .. } => {}
            Node::FieldLeaf { source, .. } => match source {
                MessageSource::Publisher { publisher_name, .. } => {
                    publisher_names.insert(publisher_name.as_ref());
                }
                MessageSource::Expression(node) => {
                    node.get_node_publishers(publisher_names);
                }
            },
            Node::Combination { left, right, .. } => {
                if let Some(left_node) = left {
                    left_node.get_node_publishers(publisher_names);
                }
                if let Some(right_node) = right {
                    right_node.get_node_publishers(publisher_names);
                }
            }
            Node::MessageBuilder {
                field_assignments,
                descriptor: _,
                dynamic_message_builder: _,
            } => {
                for child_node in field_assignments.values() {
                    child_node.get_node_publishers(publisher_names);
                }
            }
        }
    }
}

/// Pretty print Node's debug string, reducing clutter caused by Option<Arc<T>>.
impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self {
            Node::ConstantLeaf { value } => {
                write!(f, "Constant Leaf Node {{ value: {value:?} }}")
            }
            Node::FieldLeaf { source, fields, .. } => {
                write!(f, "Field Leaf Node {{ source: {source:?}, fields: {fields:?} }}")
            }
            Node::Combination { operator, left, right } => {
                let format_node = |node: Option<&Arc<Node>>| {
                    node.as_ref().map_or_else(|| EMPTY.to_owned(), |node| format!("{node:#?}"))
                };
                write!(
                    f,
                    "Combination Node {{ operator: {:?},  left: {},  right: {} }}",
                    operator,
                    format_node(left.as_ref()),
                    format_node(right.as_ref())
                )
            }
            Node::FunctionLeaf { function } => write!(
                f,
                "Function Leaf Node {{ function: {} }}",
                match function {
                    FunctionType::GetCurrentTimestamp { time_source } =>
                        format!("GetCurrentTimestamp {{ time_source: {time_source:?} }}"),
                }
            ),
            Node::MessageBuilder { descriptor, field_assignments, dynamic_message_builder: _ } => {
                write!(
                    f,
                    "Message Builder Node {{ message_type: {}, field_assignments: {field_assignments:?} }}",
                    descriptor.full_name()
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use futures::FutureExt;
    use futures::future;
    use googletest::expect_that;
    use googletest::matchers::eq;
    use googletest::matchers::err;
    use googletest::matchers::ok;
    use googletest::matchers::pat;
    use protobuf::MessageFull;
    use sdv_telemetry_proto_rust::expression::combination_node::{
        Operator as OperatorProto, RelationalOperator,
    };
    use sdv_telemetry_test_proto::test_message::TestMessage;
    use sdv_telemetry_test_proto::test_message::TestNestedMessage;
    use sdv_telemetry_test_utils::derefs_to;
    use sdv_telemetry_test_utils::match_unwrap;
    use std::assert_matches;
    use std::time::SystemTime;

    use crate::dynamic_message::DynamicMessage;
    use crate::mock::mock_dynamic_message_builder;
    use crate::mock::{
        MockDynamicMessage, MockMessageProvider, OP_ABSOLUTE, OP_ADD, OP_AND, OP_CEIL, OP_CONTAINS,
        OP_DIVIDE, OP_EQ, OP_LT, OP_LT_OR_EQ, OP_MULTIPLY, OP_OR, OP_POWER, OP_ROUND,
        OP_UNARY_MINUS, OP_XOR, TEST_DYNAMIC_MESSAGE,
    };
    use crate::node_error::MessageProviderError;

    const ANY_FIELD_NAME: &str = "any_field";
    const BOOL_FIELD_NAME: &str = "bool_field";
    const FLOAT_FIELD_NAME: &str = "float_field";
    const INT_FIELD_NAME: &str = "int_field";
    const MESSAGE_FIELD_NAME: &str = "message_field";
    const KNOWN_PUBLISHER_NAME: &str = "publisher_foo";

    fn create_node_evaluation_context() -> NodeEvaluationContext {
        NodeEvaluationContext::new(None)
    }

    fn build_field_leaf(publisher_name: String) -> Arc<Node> {
        Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name,
                message_provider: Arc::new(MockMessageProvider::with_default_message()),
            },
            fields: vec![FLOAT_FIELD_NAME.to_owned()],
        })
    }

    #[test]
    fn evaluate_logical_operator_success() -> Result<(), NodeEvaluationError> {
        // setup this tree:
        //               XOR
        //          /             \
        //        True             OR
        //                       /        \
        //                    True       False
        let true_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Bool(true) });
        let false_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Bool(false) });
        let or_node = Arc::new(Node::Combination {
            operator: OP_OR.clone(),
            left: Some(Arc::clone(&true_node)),
            right: Some(Arc::clone(&false_node)),
        });
        let xor_node = Node::Combination {
            operator: OP_XOR.clone(),
            left: Some(Arc::clone(&true_node)),
            right: Some(Arc::clone(&or_node)),
        };
        let nodes = [true_node, false_node, or_node, xor_node.into()];

        // we will evaluate every node in `nodes`, and we expect these results:
        let expected_results = [
            NodeValue::Bool(true),  // true_node
            NodeValue::Bool(false), // false_node
            NodeValue::Bool(true),  // true || false = true
            NodeValue::Bool(false), // true ^ (true || false) = false
        ];

        let context = Arc::new(create_node_evaluation_context());
        // assert that evaluated_result[i] == expected_result[i] for all index i
        for (rust_node, expected_val_ref) in nodes.iter().zip(expected_results.iter()) {
            // action + assertion
            assert_eq!(
                rust_node.evaluate(Arc::clone(&context)).now_or_never().unwrap()?,
                *expected_val_ref
            );
        }
        Ok(())
    }

    #[test]
    fn evaluate_arithmetic_operator_success() -> Result<(), NodeEvaluationError> {
        // setup this tree: |-( 5 / 2 * 5^2 )|
        //             ABSOLUTE
        //                 |
        //            UNARY_MINUS
        //                 |
        //              MULTIPLY
        //          /             \
        //       DIVIDE            POWER
        //    /         \        /        \
        //   5          2       5           2
        let five_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(5) });
        let two_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(2) });
        let divide_node = Arc::new(Node::Combination {
            operator: OP_DIVIDE.clone(),
            left: Some(Arc::clone(&five_node)),
            right: Some(Arc::clone(&two_node)),
        });
        let power_node = Arc::new(Node::Combination {
            operator: OP_POWER.clone(),
            left: Some(Arc::clone(&five_node)),
            right: Some(Arc::clone(&two_node)),
        });
        let multiply_node = Arc::new(Node::Combination {
            operator: OP_MULTIPLY.clone(),
            left: Some(Arc::clone(&divide_node)),
            right: Some(Arc::clone(&power_node)),
        });
        let unary_minus_node = Arc::new(Node::Combination {
            operator: OP_UNARY_MINUS.clone(),
            left: Some(Arc::clone(&multiply_node)),
            right: None,
        });
        let absolute_node = Arc::new(Node::Combination {
            operator: OP_ABSOLUTE.clone(),
            left: Some(Arc::clone(&unary_minus_node)),
            right: None,
        });
        let nodes = [
            five_node,
            two_node,
            divide_node,
            power_node,
            multiply_node,
            unary_minus_node,
            absolute_node,
        ];

        // we will evaluate every node in `nodes`, and we expect these results:
        let expected_results = [
            NodeValue::Int32(5),      // index 0 = constant value of 5
            NodeValue::Int32(2),      // index 1 = constant value of 2
            NodeValue::Double(2.5),   // index 2 = 5 / 2 = 2.5
            NodeValue::Int64(25),     // index 3 = 5^2 = 25
            NodeValue::Double(62.5),  // index 4 = 2.5 * 25 = 62.5
            NodeValue::Double(-62.5), // index 5 = -(62.5) = -62.5
            NodeValue::Double(62.5),  // index 6 = |-62.5|= 62.5
        ];

        let context = Arc::new(create_node_evaluation_context());
        // assert that evaluated_result[i] == expected_result[i]  for all index i
        for (rust_node, expected_val_ref) in nodes.iter().zip(expected_results.iter()) {
            assert_eq!(
                rust_node.evaluate(Arc::clone(&context)).now_or_never().unwrap()?,
                *expected_val_ref
            );
        }
        Ok(())
    }

    #[test]
    fn evaluate_relational_operator_success() -> Result<(), NodeEvaluationError> {
        // setup this tree which uses the protobuf message in the expr/mock.rs
        //                                 EQ
        //                           /              \
        //                      CONTAINS                  true
        //               /                  \
        // TestMessage.repeated_doubles       Pi
        let repeated_doubles_node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_string(),
                message_provider: Arc::new(MockMessageProvider::with_default_message()),
            },
            fields: vec!["repeated_doubles".to_string()],
        });
        let pi_node =
            Arc::new(Node::ConstantLeaf { value: NodeValue::Float(std::f32::consts::PI) });
        let contains_node = Arc::new(Node::Combination {
            operator: OP_CONTAINS.clone(),
            left: Some(Arc::clone(&repeated_doubles_node)),
            right: Some(Arc::clone(&pi_node)),
        });
        let eq_node = Arc::new(Node::Combination {
            operator: OP_EQ.clone(),
            left: Some(Arc::clone(&contains_node)),
            right: Some(Arc::new(Node::ConstantLeaf { value: NodeValue::Bool(true) })),
        });
        let nodes = [repeated_doubles_node, pi_node, contains_node, eq_node];

        // we will evaluate every node in `nodes`, and we expect these results:
        let expected_results = [
            // index 0 = [Pi, Tau, e]
            NodeValue::DoubleList(vec![
                std::f64::consts::PI,
                std::f64::consts::TAU,
                std::f64::consts::E,
            ]),
            NodeValue::Float(std::f32::consts::PI), // constant value of Pi
            NodeValue::Bool(true),                  // list contains Pi = true
            NodeValue::Bool(true),                  // true == true
        ];

        let context = Arc::new(create_node_evaluation_context());
        // assert that evaluated_result[i] == expected_result[i]  for all index i
        for (rust_node, expected_val_ref) in nodes.iter().zip(expected_results.iter()) {
            assert_eq!(
                rust_node.evaluate(Arc::clone(&context)).now_or_never().unwrap()?,
                *expected_val_ref
            );
        }
        Ok(())
    }

    #[test]
    fn evaluate_rounding_operator_success() -> Result<(), NodeEvaluationError> {
        let pi_node =
            Arc::new(Node::ConstantLeaf { value: NodeValue::Float(std::f32::consts::PI) });
        let round_node = Arc::new(Node::Combination {
            operator: OP_ROUND.clone(),
            left: Some(Arc::clone(&pi_node)),
            right: None,
        });
        let nodes = [pi_node, round_node];

        // we will evaluate every node in `nodes`, and we expect these results:
        let expected_results = [
            NodeValue::Float(std::f32::consts::PI), // constant value of Pi
            NodeValue::Int64(3),                    // Pi rounded to the nearest int
        ];

        let context = Arc::new(create_node_evaluation_context());
        // assert that evaluated_result[i] == expected_result[i]  for all index i
        for (rust_node, expected_val_ref) in nodes.iter().zip(expected_results.iter()) {
            assert_eq!(
                rust_node.evaluate(Arc::clone(&context)).now_or_never().unwrap()?,
                *expected_val_ref
            );
        }
        Ok(())
    }

    #[test]
    fn evaluate_mixed_operators_success() -> Result<(), NodeEvaluationError> {
        // setup tree containing all 4 types of operators
        //                       logical (&&)
        //                    /               \
        //     relational (LT_OR_EQ)              True
        //            /              \
        // rounding (ceil)      arithmetic (+)
        //         /                   /         \
        //        0.3                5            5
        let point_three_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Float(0.3) });
        let ceil_node = Arc::new(Node::Combination {
            operator: OP_CEIL.clone(),
            left: Some(Arc::clone(&point_three_node)),
            right: None,
        });
        let five_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(5) });
        let add_node = Arc::new(Node::Combination {
            operator: OP_ADD.clone(),
            left: Some(Arc::clone(&five_node)),
            right: Some(Arc::clone(&five_node)),
        });
        let lt_or_eq_node = Arc::new(Node::Combination {
            operator: OP_LT_OR_EQ.clone(),
            left: Some(Arc::clone(&five_node)),
            right: Some(Arc::clone(&add_node)),
        });
        let and_node = Arc::new(Node::Combination {
            operator: OP_AND.clone(),
            left: Some(Arc::clone(&lt_or_eq_node)),
            right: Some(Arc::new(Node::ConstantLeaf { value: NodeValue::Bool(true) })),
        });
        let nodes = [point_three_node, ceil_node, five_node, add_node, lt_or_eq_node, and_node];

        // we will evaluate every node in `nodes`, and we expect these results:
        let expected_results = [
            NodeValue::Float(0.3), // constant of 0.3
            NodeValue::Int64(1),   // 0.3 rounded up
            NodeValue::Int32(5),   // constant of 5
            NodeValue::Int64(10),  // 5+5 = 10
            NodeValue::Bool(true), // True because 5 <= 10
            NodeValue::Bool(true), // True && True = True
        ];

        let context = Arc::new(create_node_evaluation_context());
        // assert that evaluated_result[i] == expected_result[i] for all index i
        for (rust_node, expected_val_ref) in nodes.iter().zip(expected_results.iter()) {
            assert_eq!(
                rust_node.evaluate(Arc::clone(&context)).now_or_never().unwrap()?,
                *expected_val_ref
            );
        }
        Ok(())
    }

    #[test]
    fn evaluate_mixed_leaf_node_types_success() -> Result<(), NodeEvaluationError> {
        // setup this tree which uses the message initialized in expr/mock.rs
        //                           index 4 (<)
        //                       /               \
        //                index 2                  index 3
        //                 DIVIDE                TestMessage.int_field
        //           /                \
        //     index 0               index 1
        // TestMessage.float_field       2
        let message_provider = Arc::new(MockMessageProvider::with_default_message());
        let float_field_node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_string(),
                message_provider: Arc::<MockMessageProvider>::clone(&message_provider),
            },
            fields: vec![FLOAT_FIELD_NAME.to_owned()],
        });
        let divide_node = Arc::new(Node::Combination {
            operator: OP_DIVIDE.clone(),
            left: Some(Arc::clone(&float_field_node)),
            right: Some(Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(2) })),
        });
        let int_field_node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_string(),
                message_provider,
            },
            fields: vec!["int_field".to_string()],
        });
        let lt_node = Arc::new(Node::Combination {
            operator: OP_LT.clone(),
            left: Some(Arc::clone(&divide_node)),
            right: Some(Arc::clone(&int_field_node)),
        });

        let nodes = [float_field_node, divide_node, int_field_node, lt_node];

        // we will evaluate every node in `nodes`, and we expect these results:
        let expected_results = [
            NodeValue::Float(100.0), // field_field has value of 100
            NodeValue::Double(50.0), // 100 / 2 = 50
            NodeValue::Int32(80),    // int_field has value 80
            NodeValue::Bool(true),   // 50 < 80 = true
        ];

        let context = Arc::new(create_node_evaluation_context());
        // assert that evaluated_result[i] == expected_result[i]  for all index i
        for (rust_node, expected_val_ref) in nodes.iter().zip(expected_results.iter()) {
            assert_eq!(
                rust_node.evaluate(Arc::clone(&context)).now_or_never().unwrap()?,
                *expected_val_ref
            );
        }
        Ok(())
    }

    #[test]
    fn evaluate_incompatible_types_fails() {
        let zero_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(0) });
        let true_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Bool(true) });
        let lt_node = Arc::new(Node::Combination {
            operator: OperatorProto::RelationalOperator(RelationalOperator::LT.into()),
            left: Some(zero_node),
            right: Some(true_node),
        });

        let context = Arc::new(create_node_evaluation_context());
        // expr is "0 < True"
        let err = lt_node.evaluate(context).now_or_never().unwrap().unwrap_err();

        // 0 cannot be less than True
        assert_matches!(&err, NodeEvaluationError::ComparisonOperatorIncomptaibleOperands);
    }

    #[test]
    fn evaluate_message_provider_invalid_publisher_name_fails() {
        let node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: String::default(),
                message_provider: Arc::new(MockMessageProvider::new()),
            },
            fields: vec![],
        });

        let context = Arc::new(create_node_evaluation_context());
        let err = node.evaluate(context).now_or_never().unwrap().unwrap_err();

        assert_matches!(&err, NodeEvaluationError::MessageProviderError { .. });
    }

    #[test]
    fn evaluate_no_provided_message_returns_none() {
        let message_provider = Arc::new(MockMessageProvider::new());
        message_provider.set_next_result(future::ready(Ok(None)).boxed());
        let node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: String::default(),
                message_provider,
            },
            fields: vec![],
        });

        let context = Arc::new(create_node_evaluation_context());
        let res = node.evaluate(context).now_or_never().unwrap().unwrap();

        assert_eq!(res, NodeValue::None);
    }

    #[test]
    fn evaluate_uses_message_from_context() {
        let node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_owned(),
                message_provider: Arc::new(MockMessageProvider::new()),
            },
            fields: vec![],
        });
        let msg = Arc::new(MockDynamicMessage::new(TestMessage::descriptor()));
        let context = Arc::new(NodeEvaluationContext::with_publisher_message(
            None,
            KNOWN_PUBLISHER_NAME.to_owned(),
            Arc::<MockDynamicMessage>::clone(&msg),
        ));

        let res = node.evaluate(context).now_or_never().unwrap().unwrap();
        let res_msg = match_unwrap!(res, NodeValue::Message(res_msg) => res_msg);
        assert!(Arc::ptr_eq(&res_msg, &(msg as Arc<dyn DynamicMessage>)));
    }

    #[test]
    fn evaluate_caches_synchronous_provider_message() {
        let message_provider = Arc::new(MockMessageProvider::new());
        let msg = Arc::new(MockDynamicMessage::new(TestMessage::descriptor()));
        message_provider
            .set_next_result(future::ready(Ok(Some(msg as Arc<dyn DynamicMessage>))).boxed());
        let node1 = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_owned(),
                message_provider: Arc::<MockMessageProvider>::clone(&message_provider),
            },
            fields: vec![],
        });
        let node2 = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_owned(),
                message_provider,
            },
            fields: vec![],
        });
        let node3 = Arc::new(Node::Combination {
            operator: OP_EQ.clone(),
            left: Some(node1),
            right: Some(node2),
        });

        let res = node3
            .evaluate(Arc::new(create_node_evaluation_context()))
            .now_or_never()
            .unwrap()
            .unwrap();
        assert_matches!(&res, NodeValue::Bool(value) if *value);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn evaluate_caches_asynchronous_provider_message() {
        let message_provider = Arc::new(MockMessageProvider::new());
        let msg = Arc::new(MockDynamicMessage::new(TestMessage::descriptor()));
        message_provider
            .set_next_result(future::ready(Ok(Some(msg as Arc<dyn DynamicMessage>))).boxed());
        let node1 = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_owned(),
                message_provider: Arc::<MockMessageProvider>::clone(&message_provider),
            },
            fields: vec![],
        });
        let node2 = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_owned(),
                message_provider,
            },
            fields: vec![],
        });
        let node3 = Arc::new(Node::Combination {
            operator: OP_EQ.clone(),
            left: Some(node1),
            right: Some(node2),
        });

        let res = node3.evaluate(Arc::new(create_node_evaluation_context())).await.unwrap();
        assert_matches!(&res, NodeValue::Bool(value) if *value);
    }

    #[test]
    fn evaluate_function_timestamp_time_source_realtime_success() {
        let timestamp_node = Arc::new(Node::FunctionLeaf {
            function: FunctionType::GetCurrentTimestamp { time_source: TimeSource::RealtimeClock },
        });

        let context = Arc::new(create_node_evaluation_context());
        let res = timestamp_node.evaluate(Arc::clone(&context)).now_or_never().unwrap().unwrap();

        assert_eq!(res, NodeValue::Int64(context.unix_timestamp.0));
    }

    #[test]
    fn evaluate_function_timestamp_time_source_realtime_without_mock_success() {
        let timestamp_node = Arc::new(Node::FunctionLeaf {
            function: FunctionType::GetCurrentTimestamp { time_source: TimeSource::RealtimeClock },
        });

        let context = Arc::new(create_node_evaluation_context());
        let expected_timestamp = i64::try_from(
            SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_micros(),
        )
        .unwrap();
        let result = timestamp_node.evaluate(context).now_or_never().unwrap();

        let actual_timestamp = match_unwrap!(
            result,
            Ok(NodeValue::Int64(actual_timestamp)) => actual_timestamp
        );
        assert!((expected_timestamp - actual_timestamp).abs() < 100_000);
    }

    #[test]
    fn evaluate_function_timestamp_time_source_monotonic_since_boot_success() {
        let timestamp_node = Arc::new(Node::FunctionLeaf {
            function: FunctionType::GetCurrentTimestamp {
                time_source: TimeSource::MonotonicTimeSinceBoot,
            },
        });

        let context = Arc::new(create_node_evaluation_context());
        let res = timestamp_node.evaluate(Arc::clone(&context)).now_or_never().unwrap().unwrap();

        assert_eq!(res, NodeValue::Int64(context.monotonic_time_since_boot.0));
    }

    #[test]
    fn evaluate_function_timestamp_time_source_monotonic_since_boot_or_resume_success() {
        let timestamp_node = Arc::new(Node::FunctionLeaf {
            function: FunctionType::GetCurrentTimestamp {
                time_source: TimeSource::MonotonicTimeSinceBootOrResume,
            },
        });

        let context = Arc::new(create_node_evaluation_context());
        let res = timestamp_node.evaluate(Arc::clone(&context)).now_or_never().unwrap().unwrap();

        assert_eq!(res, NodeValue::Int64(context.monotonic_time_since_boot_or_resume.0));
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn evaluate_asynchronous_provider_left_node_propagates_error() {
        let message_provider = Arc::new(MockMessageProvider::new());
        message_provider.set_next_result(
            future::ready(Err(MessageProviderError::InvalidPublisherName)).boxed(),
        );
        let field_node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: String::default(),
                message_provider,
            },
            fields: vec![],
        });
        let constant_node = Arc::new(Node::ConstantLeaf { value: NodeValue::None });
        let combination_node = Arc::new(Node::Combination {
            operator: OperatorProto::RelationalOperator(RelationalOperator::LT.into()),
            left: Some(field_node),
            right: Some(constant_node),
        });

        let context = Arc::new(create_node_evaluation_context());
        let err = combination_node.evaluate(context).await.unwrap_err();

        assert_matches!(
            &err,
            NodeEvaluationError::MessageProviderError { e }
            if matches!(e.as_ref(), MessageProviderError::InvalidPublisherName)
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn evaluate_asynchronous_provider_right_node_propagates_error() {
        let message_provider = Arc::new(MockMessageProvider::new());
        message_provider.set_next_result(
            future::ready(Err(MessageProviderError::InvalidPublisherName)).boxed(),
        );
        let field_node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: String::default(),
                message_provider,
            },
            fields: vec![],
        });
        let constant_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(0) });
        let combination_node = Arc::new(Node::Combination {
            operator: OperatorProto::RelationalOperator(RelationalOperator::LT.into()),
            left: Some(constant_node),
            right: Some(field_node),
        });

        let context = Arc::new(create_node_evaluation_context());
        let err = combination_node.evaluate(context).await.unwrap_err();

        assert_matches!(
            &err,
            NodeEvaluationError::MessageProviderError { e }
            if matches!(e.as_ref(), MessageProviderError::InvalidPublisherName)
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn evaluate_asynchronous_provider_result_success() {
        let left_message_provider = Arc::new(MockMessageProvider::new());
        left_message_provider.set_next_result(
            future::ready(Ok(Some(Arc::clone(&TEST_DYNAMIC_MESSAGE) as Arc<dyn DynamicMessage>)))
                .boxed(),
        );
        let left_field_node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_owned(),
                message_provider: left_message_provider,
            },
            fields: vec![FLOAT_FIELD_NAME.to_owned()],
        });
        let right_message_provider = Arc::new(MockMessageProvider::new());
        right_message_provider.set_next_result(
            future::ready(Ok(Some(Arc::clone(&TEST_DYNAMIC_MESSAGE) as Arc<dyn DynamicMessage>)))
                .boxed(),
        );
        let right_field_node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_owned(),
                message_provider: right_message_provider,
            },
            fields: vec![INT_FIELD_NAME.to_owned()],
        });
        let combination_node = Arc::new(Node::Combination {
            operator: OperatorProto::RelationalOperator(RelationalOperator::GT.into()),
            left: Some(left_field_node),
            right: Some(right_field_node),
        });

        let context = Arc::new(create_node_evaluation_context());
        let res = combination_node.evaluate(context).await.unwrap();

        assert_eq!(&res, &NodeValue::Bool(true));
    }

    #[test]
    fn get_node_publishers_constant_node_success() {
        let constant_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(5) });

        let mut node_publishers = HashSet::new();
        constant_node.get_node_publishers(&mut node_publishers);
        assert_eq!(node_publishers, HashSet::<&str>::new());
    }

    #[test]
    fn get_node_publishers_duplicates_success() {
        let field_node_1 = build_field_leaf(KNOWN_PUBLISHER_NAME.to_owned());
        let field_node_2 = build_field_leaf(KNOWN_PUBLISHER_NAME.to_owned());
        let combination_node = Arc::new(Node::Combination {
            operator: OperatorProto::RelationalOperator(RelationalOperator::EQ.into()),
            left: Some(field_node_1),
            right: Some(field_node_2),
        });

        let mut node_publishers = HashSet::new();
        combination_node.get_node_publishers(&mut node_publishers);
        assert_eq!(node_publishers, [KNOWN_PUBLISHER_NAME].into_iter().collect());
    }

    #[test]
    fn get_node_publishers_combination_success() {
        const PUBLISHER_1_NAME: &str = "publisher1";
        const PUBLISHER_2_NAME: &str = "publisher2";

        // Build combination node 1 with constant and field leaves
        let constant_node = Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(5) });
        let field_node_1 = build_field_leaf(PUBLISHER_1_NAME.to_owned());
        let combination_node_1 = Arc::new(Node::Combination {
            operator: OperatorProto::RelationalOperator(RelationalOperator::GT.into()),
            left: Some(constant_node),
            right: Some(field_node_1),
        });

        // Build combination node 2 with field and None leaves
        let field_node_2 = build_field_leaf(PUBLISHER_2_NAME.to_owned());
        let combination_node_2 = Arc::new(Node::Combination {
            operator: OperatorProto::RelationalOperator(RelationalOperator::LT.into()),
            left: None,
            right: Some(field_node_2),
        });

        // Build root node
        let root_combination_node = Arc::new(Node::Combination {
            operator: OperatorProto::RelationalOperator(RelationalOperator::EQ.into()),
            left: Some(combination_node_1),
            right: Some(combination_node_2),
        });

        // Find publishers present in root node subtree
        let mut node_publishers = HashSet::new();
        root_combination_node.get_node_publishers(&mut node_publishers);

        assert_eq!(node_publishers, [PUBLISHER_1_NAME, PUBLISHER_2_NAME].into_iter().collect());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[googletest::test]
    #[tokio::test]
    async fn evaluate_message_builder_node_success() {
        let message_builder_node = Arc::new(Node::MessageBuilder {
            descriptor: TestMessage::descriptor(),
            field_assignments: HashMap::from([
                (
                    INT_FIELD_NAME.to_owned(),
                    Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(42) }),
                ),
                (
                    FLOAT_FIELD_NAME.to_owned(),
                    Arc::new(Node::ConstantLeaf { value: NodeValue::Float(12.5) }),
                ),
                (
                    BOOL_FIELD_NAME.to_owned(),
                    Arc::new(Node::ConstantLeaf { value: NodeValue::Bool(true) }),
                ),
                (
                    MESSAGE_FIELD_NAME.to_owned(),
                    Arc::new(Node::MessageBuilder {
                        descriptor: TestNestedMessage::descriptor(),
                        field_assignments: HashMap::from([(
                            BOOL_FIELD_NAME.to_owned(),
                            Arc::new(Node::ConstantLeaf { value: NodeValue::Bool(true) }),
                        )]),
                        dynamic_message_builder: mock_dynamic_message_builder,
                    }),
                ),
                (
                    ANY_FIELD_NAME.to_owned(),
                    Arc::new(Node::MessageBuilder {
                        descriptor: TestMessage::descriptor(),
                        field_assignments: HashMap::from([(
                            BOOL_FIELD_NAME.to_owned(),
                            Arc::new(Node::ConstantLeaf { value: NodeValue::Bool(true) }),
                        )]),
                        dynamic_message_builder: mock_dynamic_message_builder,
                    }),
                ),
            ]),
            dynamic_message_builder: mock_dynamic_message_builder,
        });

        let context = Arc::new(create_node_evaluation_context());
        let value = message_builder_node.evaluate(context).await.unwrap();

        let msg = match_unwrap!(value, NodeValue::Message(msg) => msg);
        expect_that!(msg.get_field_value(INT_FIELD_NAME), ok(eq(&NodeValue::Int32(42))));
        expect_that!(msg.get_field_value(FLOAT_FIELD_NAME), ok(eq(&NodeValue::Float(12.5))));
        expect_that!(msg.get_field_value(BOOL_FIELD_NAME), ok(eq(&NodeValue::Bool(true))));

        let nested_val = msg.get_field_value(MESSAGE_FIELD_NAME).unwrap();
        let nested_msg = match_unwrap!(nested_val, NodeValue::Message(msg) => msg);
        expect_that!(
            nested_msg.get_descriptor().full_name(),
            eq(TestNestedMessage::descriptor().full_name())
        );
        expect_that!(nested_msg.get_field_value(BOOL_FIELD_NAME), ok(eq(&NodeValue::Bool(true))));

        let any_val = msg.get_field_value(ANY_FIELD_NAME).unwrap();
        let any_msg = match_unwrap!(any_val, NodeValue::Message(msg) => msg);
        expect_that!(
            any_msg.get_descriptor().full_name(),
            eq(TestMessage::descriptor().full_name())
        );
        expect_that!(any_msg.get_field_value(BOOL_FIELD_NAME), ok(eq(&NodeValue::Bool(true))));
    }

    #[sdv_telemetry_test_utils::timeout]
    #[googletest::test]
    #[tokio::test]
    async fn evaluate_message_builder_node_child_error_propagation() {
        let mock_mp = Arc::new(MockMessageProvider::new());
        mock_mp.set_next_result(
            future::ready(Err(MessageProviderError::InvalidPublisherName)).boxed(),
        );
        let failing_node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: KNOWN_PUBLISHER_NAME.to_owned(),
                message_provider: mock_mp,
            },
            fields: vec![FLOAT_FIELD_NAME.to_owned()],
        });
        let message_builder_node = Arc::new(Node::MessageBuilder {
            descriptor: TestMessage::descriptor(),
            field_assignments: HashMap::from([(FLOAT_FIELD_NAME.to_owned(), failing_node)]),
            dynamic_message_builder: mock_dynamic_message_builder,
        });

        let context = Arc::new(create_node_evaluation_context());
        let result = message_builder_node.evaluate(context).await;

        expect_that!(
            &result,
            err(pat!(NodeEvaluationError::MessageProviderError {
                e: derefs_to(pat!(MessageProviderError::InvalidPublisherName)),
            }))
        );
    }

    #[googletest::test]
    #[test]
    fn get_node_publishers_message_builder_success() {
        let publisher_1 = "publisher_1".to_owned();
        let publisher_2 = "publisher_2".to_owned();
        let field_node_1 = build_field_leaf(publisher_1.clone());
        let field_node_2 = build_field_leaf(publisher_2.clone());
        let nested_message_builder = Arc::new(Node::MessageBuilder {
            descriptor: TestNestedMessage::descriptor(),
            field_assignments: HashMap::from([(BOOL_FIELD_NAME.to_owned(), field_node_2)]),
            dynamic_message_builder: mock_dynamic_message_builder,
        });
        let message_builder_node = Arc::new(Node::MessageBuilder {
            descriptor: TestMessage::descriptor(),
            field_assignments: HashMap::from([
                (INT_FIELD_NAME.to_owned(), field_node_1),
                (MESSAGE_FIELD_NAME.to_owned(), nested_message_builder),
            ]),
            dynamic_message_builder: mock_dynamic_message_builder,
        });

        let mut node_publishers = HashSet::new();
        message_builder_node.get_node_publishers(&mut node_publishers);

        expect_that!(
            node_publishers,
            eq(&HashSet::from([publisher_1.as_str(), publisher_2.as_str()]))
        );
    }

    #[test]
    fn get_node_publishers_field_leaf_with_expression_success() {
        const PUBLISHER_NAME: &str = "publisher_from_expr";
        let expression_node = build_field_leaf(PUBLISHER_NAME.to_owned());
        let node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Expression(expression_node),
            fields: vec!["some_field".to_string()],
        });

        let mut node_publishers = HashSet::new();
        node.get_node_publishers(&mut node_publishers);

        assert_eq!(node_publishers, [PUBLISHER_NAME].into_iter().collect());
    }

    #[test]
    fn evaluate_field_leaf_with_expression_node_success() {
        let expression_node = Arc::new(Node::ConstantLeaf {
            value: NodeValue::Message(Arc::clone(&*TEST_DYNAMIC_MESSAGE) as Arc<dyn DynamicMessage>),
        });
        let node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Expression(expression_node),
            fields: vec![INT_FIELD_NAME.to_string()],
        });

        let context = Arc::new(create_node_evaluation_context());
        let res = node.evaluate(context).now_or_never().unwrap().unwrap();

        assert_eq!(res, NodeValue::Int32(80));
    }

    #[test]
    fn evaluate_field_leaf_with_expression_node_yielding_none_returns_none() {
        let expression_node = Arc::new(Node::ConstantLeaf { value: NodeValue::None });
        let node = Arc::new(Node::FieldLeaf {
            source: MessageSource::Expression(expression_node),
            fields: vec![INT_FIELD_NAME.to_string()],
        });

        let context = Arc::new(create_node_evaluation_context());
        let res = node.evaluate(context).now_or_never().unwrap().unwrap();

        assert_eq!(res, NodeValue::None);
    }
}
