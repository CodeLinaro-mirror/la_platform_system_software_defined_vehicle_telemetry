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
use futures::future::BoxFuture;
use protobuf::reflect::MessageDescriptor;
use sdv_telemetry_proto_rust::expression::FunctionLeafNode as FunctionLeafNodeProto;
use sdv_telemetry_proto_rust::expression::MessageBuilderNode as MessageBuilderNodeProto;
use sdv_telemetry_proto_rust::expression::Node as NodeProto;
use sdv_telemetry_proto_rust::expression::function_leaf_node::Function_type as FunctionLeafNodeTypeProto;
use sdv_telemetry_proto_rust::expression::get_current_timestamp_function::TimeSource as TimeSourceProto;
use sdv_telemetry_proto_rust::expression::message_builder_node::FieldAssignment as FieldAssignmentProto;
use sdv_telemetry_proto_rust::expression::node::Node_type as NodeTypeProto;
use sdv_telemetry_utils::descriptor_utils::FileDescriptorsAndWkts;
use std::collections::HashMap;
use std::marker::Send;
use std::marker::Sync;
use std::sync::Arc;

use crate::dynamic_message::DynamicMessage;
use crate::node::DynamicMessageBuilder;
use crate::node::FunctionType;
use crate::node::MessageSource;
use crate::node::Node;
use crate::node::TimeSource;
use crate::node_error::DescriptorProviderError;
use crate::node_error::FunctionLeafNodeArgumentError;
use crate::node_error::FunctionLeafNodeGetCurrentTimestampArgumentError;
use crate::node_error::MessageProviderError;
use crate::node_error::NodeError;
use crate::node_error::NodeEvaluationError;
use crate::node_value::NodeValue;
use crate::node_value_type::FieldLeafNodeExtension;
use crate::node_value_type::NodeValueType;
use crate::node_value_type::NodeValueTypeExtension;
use crate::node_value_type::OperatorProtoExtension;

/// Creates rust nodes from protobuf expression nodes.
#[cfg_attr(
    any(test, feature = "test_utils"),
    sdv_telemetry_utils::with_super_trait(downcast_rs::Downcast)
)]
pub trait NodeFactory: Send + Sync {
    /// Creates rust Nodes from protobuf Nodes,.
    /// Protobuf nodes use indices to represent left and right children.
    /// Rust nodes have a pointer to the actual children instead of an index.
    /// Returns list of Nodes and their output value types. The two vectors have the
    /// same length.
    fn create_nodes(
        &self,
        proto_nodes: &[NodeProto],
        context: &NodeFactoryCreateContext<'_>,
    ) -> Result<(Vec<Arc<Node>>, Vec<Option<NodeValueType>>), NodeError>;

    /// Validate the expression nodes to ensure they do not contain cyclic dependencies
    /// and all indices are valid.
    fn validate(
        &self,
        proto_nodes: &[NodeProto],
        context: &NodeFactoryValidateContext<'_>,
    ) -> Result<Vec<Option<NodeValueType>>, NodeError>;
}

#[cfg(any(test, feature = "test_utils"))]
downcast_rs::impl_downcast!(NodeFactory);

/// Provides necessary information for node validation.
pub struct NodeFactoryValidateContext<'a> {
    /// Provides descriptors of published data for AST validation and evaluation.
    pub descriptor_provider: &'a dyn DescriptorProvider,

    /// Provides all file descriptors and well known types known to the metrics config.
    pub file_descriptors: &'a FileDescriptorsAndWkts,
}

/// Provides necessary information for node creation.
pub struct NodeFactoryCreateContext<'a> {
    /// Provides published data for FieldLeafNodes.
    pub message_provider: Arc<dyn MessageProvider>,

    /// Provides descriptors of published data for AST validation and evaluation.
    pub descriptor_provider: &'a dyn DescriptorProvider,

    /// Provides all file descriptors and well known types known to the metrics config.
    pub file_descriptors: &'a FileDescriptorsAndWkts,

    /// Provides constructor for dynamic messages.
    pub dynamic_message_builder: DynamicMessageBuilder,
}

/// Context for node validation or creation.
#[derive(Copy, Clone)]
enum NodeFactoryContext<'a> {
    /// Context for validation.
    Validate(&'a NodeFactoryValidateContext<'a>),
    /// Context for creation.
    Create(&'a NodeFactoryCreateContext<'a>),
}

impl<'a> NodeFactoryContext<'a> {
    /// Returns the descriptor provider for type checking and validation.
    pub fn descriptor_provider(&self) -> &'a dyn DescriptorProvider {
        match self {
            Self::Validate(context) => context.descriptor_provider,
            Self::Create(context) => context.descriptor_provider,
        }
    }

    /// Returns the file descriptors and well known types.
    pub fn file_descriptors(&self) -> &'a FileDescriptorsAndWkts {
        match self {
            Self::Validate(context) => context.file_descriptors,
            Self::Create(context) => context.file_descriptors,
        }
    }
}

/// Provides published messages.
pub trait MessageProvider: Send + Sync {
    /// Returns the latest published message for the specified publisher name.
    fn get_message(
        &self,
        publisher_name: &str,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn DynamicMessage>>, MessageProviderError>>;
}

/// Provides descriptors for published message types.
pub trait DescriptorProvider: Send + Sync {
    /// Provides protobuf message descriptor by publisher name.
    fn get_descriptor(
        &self,
        publisher_name: &str,
    ) -> Result<Option<&MessageDescriptor>, DescriptorProviderError>;
}

/// Used for cycle detection in the expression nodes.
#[derive(Clone)]
enum VisitStatus {
    NotVisited,
    Visiting,
    Visited,
}

#[derive(Clone)]
pub struct VisitInfo {
    visit_status: VisitStatus,
    parent_index: Option<usize>,
}

/// Implementation of NodeFactory trait.
pub struct NodeFactoryImpl {}

impl NodeFactoryImpl {
    /// Constructor.
    pub fn new() -> Self {
        Self {}
    }

    /// Vists the node at `index` using post-order traversal.
    /// Ensures that the node specifies valid indices for child nodes, and its
    /// children do not contain cyclic dependencies.
    ///
    /// # Arguments
    ///
    /// * `index` - The index of the node that will be visited.
    /// * `parent_index` - The index of the node that was visited previously or None if the current
    ///   node is the first one to visit.
    /// * `proto_nodes` - The list of expression nodes in the MetricsConfig.
    /// * `visit_info` - Tracks if a node has been visited by index, together with tracking node's parent.
    ///   This information is used to detect and restore cyclic dependencies.
    /// * `nodes` - When creating nodes, it must be filled with `None`s, have the same length as `proto_nodes`
    ///   and will store the created Rust nodes with 1-1 correspondence with the protobuf nodes.
    ///   When validating nodes, it must be empty.
    /// * `node_value_types` - Tracks the output type of the node by index. Allows
    ///   analysis on operator-operand compatibility as the tree
    ///   is built. It must be filled with `None`s and have the same length as `proto_nodes`.
    /// * `context` - Provides information for AST traversal, such as getter functions
    ///   for messages and descriptors for type-checking.
    fn visit(
        index: usize,
        parent_index: Option<usize>,
        proto_nodes: &[NodeProto],
        visit_info: &mut [VisitInfo],
        nodes: &mut [Option<Arc<Node>>],
        node_value_types: &mut [Option<NodeValueType>],
        context: NodeFactoryContext,
    ) -> Result<Option<Arc<Node>>, NodeError> {
        let status = &visit_info
            .get(index)
            .ok_or(NodeError {
                index,
                err: NodeEvaluationError::IndexOutOfBound { n: proto_nodes.len() },
            })?
            .visit_status;

        // detect cycles using visit status, and visit the node
        match status {
            VisitStatus::Visiting => {
                return Err(NodeError {
                    index,
                    err: NodeEvaluationError::CyclicDependency {
                        cycle: Self::restore_cycle(
                            parent_index
                                .expect("parent index should be set in order to restore cycle"),
                            index,
                            visit_info,
                        ),
                    },
                });
            }
            VisitStatus::Visited => {
                return match context {
                    NodeFactoryContext::Validate(_) => Ok(None),
                    NodeFactoryContext::Create(_) => Ok(nodes[index].clone()),
                };
            }
            VisitStatus::NotVisited => {}
        };

        // mark index as "visiting", if visit() comes back to this index, there is a cycle
        visit_info[index].visit_status = VisitStatus::Visiting;
        visit_info[index].parent_index = parent_index;

        // match on the node type and capture value returned by match block
        let rust_node = match &proto_nodes[index].node_type {
            // base case 1: constant leaf node, can return from match block immediately
            Some(NodeTypeProto::ConstantLeafNode(constant_leaf)) => {
                node_value_types[index] = Some(
                    constant_leaf.get_node_value_type().map_err(|err| NodeError { index, err })?,
                );
                Self::maybe_create_node(nodes, index, context, |_| {
                    Ok(Arc::new(Node::ConstantLeaf {
                        value: NodeValue::from_constant_leaf_node(constant_leaf)?,
                    }))
                })?
            }
            // base case 2: function leaf node, can return from match block immediately
            Some(NodeTypeProto::FunctionLeafNode(function_leaf_node)) => {
                node_value_types[index] = Some(
                    function_leaf_node
                        .get_node_value_type()
                        .map_err(|err| NodeError { index, err })?,
                );
                let function = Self::to_function_type(function_leaf_node)
                    .map_err(|err| NodeError { index, err })?;
                Self::maybe_create_node(nodes, index, context, |_| {
                    Ok(Arc::new(Node::FunctionLeaf { function }))
                })?
            }
            Some(NodeTypeProto::FieldLeafNode(field_leaf)) => {
                if field_leaf.expression_node_index.is_none() && field_leaf.source_name.is_empty() {
                    return Err(NodeError {
                        index,
                        err: NodeEvaluationError::SourceNameMustBeNonEmpty,
                    });
                }
                if field_leaf.expression_node_index.is_some() && !field_leaf.source_name.is_empty()
                {
                    return Err(NodeError {
                        index,
                        err: NodeEvaluationError::SourceNameMustBeEmpty,
                    });
                }

                let expression_node = field_leaf
                    .expression_node_index
                    .map(|node_index| {
                        Self::visit(
                            node_index as usize,
                            Some(index),
                            proto_nodes,
                            visit_info,
                            nodes,
                            node_value_types,
                            context,
                        )
                    })
                    .transpose()?
                    .flatten();

                node_value_types[index] = field_leaf
                    .get_node_value_type(context.descriptor_provider(), node_value_types)
                    .map_err(|err| NodeError { index, err })?;

                Self::maybe_create_node(nodes, index, context, move |context| {
                    let source = if field_leaf.expression_node_index.is_none() {
                        // base case 3: field leaf node (without expression)
                        MessageSource::Publisher {
                            publisher_name: field_leaf.source_name.clone(),
                            message_provider: Arc::clone(&context.message_provider),
                        }
                    } else {
                        // When creating (as opposed to validating) nodes, `visit` is guaranteed
                        // to return a `Result<Some<Node>, _>`, which means that `node` is
                        // definitely set. Combination nodes have similar assertions, but those
                        // are checked only later in `Node::evaluate_with_state` instead of
                        // within `visit`.
                        //
                        // TODO: It would, of course, be better to encode this invariant in the
                        // type system (both for combination nodes and message builder nodes).
                        let expression_node = expression_node.unwrap();
                        MessageSource::Expression(expression_node)
                    };
                    Ok(Arc::new(Node::FieldLeaf { source, fields: field_leaf.field_names.clone() }))
                })?
            }
            // recursive case: visit left, right, self
            Some(NodeTypeProto::CombinationNode(combination_node)) => {
                let op = combination_node
                    .operator
                    .as_ref()
                    .ok_or(NodeError { index, err: NodeEvaluationError::OperatorNotSet })?;
                // before recursion, check if the child node is set up correctly
                op.check_right_child(combination_node.right_index)
                    .map_err(|err| NodeError { index, err })?;

                // visit left child
                let left_child_index = combination_node
                    .left_index
                    .ok_or(NodeError { index, err: NodeEvaluationError::LeftChildNotSet })?
                    as usize;
                let left = Self::visit(
                    left_child_index,
                    Some(index),
                    proto_nodes,
                    visit_info,
                    nodes,
                    node_value_types,
                    context,
                )?;

                // visit right child if right child is specified
                let right = if let Some(right_child_index) = combination_node.right_index {
                    Self::visit(
                        right_child_index as usize,
                        Some(index),
                        proto_nodes,
                        visit_info,
                        nodes,
                        node_value_types,
                        context,
                    )?
                } else {
                    None
                };

                // check if right operand is compatible with operator and assign type
                node_value_types[index] = op
                    .get_node_value_type(
                        node_value_types,
                        left_child_index,
                        combination_node.right_index,
                    )
                    .map_err(|err| NodeError { index, err })?;

                // visit self
                Self::maybe_create_node(nodes, index, context, |_| {
                    Ok(Arc::new(Node::Combination { operator: op.clone(), left, right }))
                })?
            } // match arm `Some(CombinationNode)`
            Some(NodeTypeProto::MessageBuilderNode(MessageBuilderNodeProto {
                message_type,
                field_assignments: field_assignment_protos,
                special_fields: _,
            })) => {
                if !sdv_telemetry_flags::message_builder_node_enabled2() {
                    return Err(NodeError {
                        index,
                        err: NodeEvaluationError::NodeTypeNotSupported,
                    });
                }

                let Some(message_type) =
                    message_type.as_ref().filter(|message_type| !message_type.is_empty())
                else {
                    return Err(NodeError {
                        index,
                        err: NodeEvaluationError::MessageBuilderNodeMessageTypeNotSet,
                    });
                };

                let Some(message_descriptor) =
                    context.file_descriptors().find_message_by_full_name(message_type)
                else {
                    return Err(NodeError {
                        index,
                        err: NodeEvaluationError::MessageBuilderNodeDescriptorNotFound {
                            message_type: message_type.to_owned(),
                        },
                    });
                };

                let mut field_assignments = HashMap::new();
                for field_assignment in field_assignment_protos {
                    let (field_name, node) = Self::visit_field_assignment(
                        field_assignment,
                        &message_descriptor,
                        index,
                        |child_index, parent_index| {
                            Self::visit(
                                child_index,
                                parent_index,
                                proto_nodes,
                                visit_info,
                                nodes,
                                node_value_types,
                                context,
                            )
                            .map(|child_node| (child_node, node_value_types[child_index].as_ref()))
                        },
                    )?;
                    if field_assignments.insert(field_name.clone(), node).is_some() {
                        return Err(NodeError {
                            index,
                            err: NodeEvaluationError::MessageBuilderNodeDuplicateFieldAssignment {
                                field_name,
                            },
                        });
                    }
                }

                node_value_types[index] =
                    Some(NodeValueType::Message { descriptor: Some(message_descriptor.clone()) });

                Self::maybe_create_node(nodes, index, context, |context| {
                    let field_assignments = field_assignments
                        .into_iter()
                        .map(|(field_name, node)| {
                            // When creating (as opposed to validating) nodes, `visit` is guaranteed
                            // to return a `Result<Some<Node>, _>`, which means that `node` is
                            // definitely set. Combination nodes have similar assertions, but those
                            // are checked only later in `Node::evaluate_with_state` instead of
                            // within `visit`.
                            //
                            // TODO: It would, of course, be better to encode this invariant in the
                            // type system (both for combination nodes and message builder nodes).
                            let node = node.unwrap();
                            (field_name, node)
                        })
                        .collect::<HashMap<_, _>>();
                    Ok(Arc::new(Node::MessageBuilder {
                        field_assignments,
                        descriptor: message_descriptor,
                        dynamic_message_builder: context.dynamic_message_builder,
                    }))
                })?
            } // match arm `Some(MessageBuilderNode)`
            Some(_) => {
                return Err(NodeError { index, err: NodeEvaluationError::NodeTypeNotSupported });
            }
            None => {
                return Err(NodeError { index, err: NodeEvaluationError::NodeTypeNotSet });
            }
        };

        // mark index as visited and return Ok
        visit_info[index].visit_status = VisitStatus::Visited;
        Ok(rust_node)
    }

    fn to_function_type(
        function_leaf_node: &FunctionLeafNodeProto,
    ) -> Result<FunctionType, NodeEvaluationError> {
        let function_type = function_leaf_node
            .function_type
            .as_ref()
            .ok_or(NodeEvaluationError::FunctionLeafNodeNotSet)?;
        match function_type {
            FunctionLeafNodeTypeProto::GetCurrentTimestamp(get_current_timestamp) => {
                let time_source = get_current_timestamp.time_source.enum_value().map_err(|_| {
                    NodeEvaluationError::FunctionLeafNodeArgumentError {
                        error: FunctionLeafNodeArgumentError::GetCurrentTimestampError(
                            FunctionLeafNodeGetCurrentTimestampArgumentError::TimeSourceNotSupported,
                        ),
                    }
                })?;
                let time_source = match time_source {
                    TimeSourceProto::TIME_SOURCE_UNSPECIFIED => {
                        return Err(NodeEvaluationError::FunctionLeafNodeArgumentError {
                            error: FunctionLeafNodeArgumentError::GetCurrentTimestampError(
                                FunctionLeafNodeGetCurrentTimestampArgumentError::TimeSourceNotSet,
                            ),
                        });
                    }
                    TimeSourceProto::REALTIME_CLOCK => TimeSource::RealtimeClock,
                    TimeSourceProto::MONOTONIC_TIME_SINCE_BOOT => {
                        TimeSource::MonotonicTimeSinceBoot
                    }
                    TimeSourceProto::MONOTONIC_TIME_SINCE_BOOT_OR_RESUME => {
                        TimeSource::MonotonicTimeSinceBootOrResume
                    }
                };
                Ok(FunctionType::GetCurrentTimestamp { time_source })
            }
            _ => Err(NodeEvaluationError::FunctionLeafNodeNotSupported),
        }
    }

    fn visit_field_assignment<'a>(
        FieldAssignmentProto { field_name, expression_node_index, special_fields: _ }: &FieldAssignmentProto,
        message_descriptor: &MessageDescriptor,
        node_index: usize,
        // Self::visit, but with most arguments pre-bound, except for child_index and parent_index
        // (this is so that we can pass fewer arguments to this function).
        visit: impl FnOnce(
            usize,
            Option<usize>,
        ) -> Result<(Option<Arc<Node>>, Option<&'a NodeValueType>), NodeError>,
    ) -> Result<(String, Option<Arc<Node>>), NodeError> {
        let Some(field_name) = field_name.as_ref().filter(|field_name| !field_name.is_empty())
        else {
            return Err(NodeError {
                index: node_index,
                err: NodeEvaluationError::MessageBuilderNodeFieldNameNotSet,
            });
        };

        let Some(field_descriptor) = message_descriptor.field_by_name(field_name) else {
            return Err(NodeError {
                index: node_index,
                err: NodeEvaluationError::FieldNotFound {
                    field_name: field_name.to_owned(),
                    message_name: message_descriptor.name().to_owned(),
                },
            });
        };

        let Some(child_index) = expression_node_index.map(|idx| idx as usize) else {
            return Err(NodeError {
                index: node_index,
                err: NodeEvaluationError::MessageBuilderNodeExpressionNodeNotSet {
                    field_name: field_name.to_owned(),
                },
            });
        };

        let (child_node, child_type) = visit(child_index, Some(node_index))?;

        let expected_type = field_descriptor
            .runtime_field_type()
            .get_node_value_type()
            .map_err(|err| NodeError { index: node_index, err })?;

        // The `child_type` can be `None` if it is, e.g., dependent on the type of a not-yet
        // available data tunnel publisher.
        if let Some(child_type) = child_type {
            if !expected_type.is_compatible(child_type) {
                return Err(NodeError {
                    index: node_index,
                    err: NodeEvaluationError::MessageBuilderNodeFieldAssignmentTypeMismatch {
                        field_name: field_name.to_owned(),
                        expected: expected_type.to_owned(),
                        actual: child_type.to_owned(),
                    },
                });
            }
        }

        Ok((field_name.to_owned(), child_node))
    }

    /// If `context` is `Create`, calls `create_node_func` to create a Rust Node,
    /// puts the node into `nodes` at `index`, and returns that node.
    /// If `context` is `Validate`, returns a success status containing `None`.
    fn maybe_create_node(
        nodes: &mut [Option<Arc<Node>>],
        index: usize,
        context: NodeFactoryContext,
        create_node_func: impl FnOnce(
            &NodeFactoryCreateContext,
        ) -> Result<Arc<Node>, NodeEvaluationError>,
    ) -> Result<Option<Arc<Node>>, NodeError> {
        let context = match context {
            NodeFactoryContext::Validate(_) => return Ok(None),
            NodeFactoryContext::Create(context) => context,
        };
        if index >= nodes.len() {
            return Err(NodeError {
                index,
                err: NodeEvaluationError::IndexOutOfBound { n: nodes.len() },
            });
        }
        match create_node_func(context) {
            Ok(node) => {
                nodes[index] = Some(node);
                Ok(nodes[index].clone())
            }
            Err(err) => Err(NodeError { index, err }),
        }
    }

    fn restore_cycle(
        start_index: usize,
        finish_index: usize,
        visit_info: &mut [VisitInfo],
    ) -> Vec<usize> {
        let mut cycle = vec![];
        let mut current_index = start_index;
        loop {
            cycle.push(current_index);
            if current_index == finish_index {
                break;
            }
            current_index = visit_info[current_index]
                .parent_index
                .expect("each cycle node should have its parent set");
        }

        // For the cycle to look like (0 -> 1 -> 2 -> 0)
        cycle.push(start_index);
        cycle.reverse();
        cycle
    }
}

impl Default for NodeFactoryImpl {
    fn default() -> Self {
        Self::new()
    }
}

impl NodeFactory for NodeFactoryImpl {
    fn validate(
        &self,
        proto_nodes: &[NodeProto],
        context: &NodeFactoryValidateContext<'_>,
    ) -> Result<Vec<Option<NodeValueType>>, NodeError> {
        let n = proto_nodes.len();
        let mut visit_info =
            vec![VisitInfo { visit_status: VisitStatus::NotVisited, parent_index: None }; n];
        let mut node_value_types = vec![None; n];
        for i in 0..n {
            Self::visit(
                i,
                None,
                proto_nodes,
                &mut visit_info,
                &mut [],
                &mut node_value_types,
                NodeFactoryContext::Validate(context),
            )?;
        }
        Ok(node_value_types)
    }

    fn create_nodes(
        &self,
        proto_nodes: &[NodeProto],
        context: &NodeFactoryCreateContext<'_>,
    ) -> Result<(Vec<Arc<Node>>, Vec<Option<NodeValueType>>), NodeError> {
        let n = proto_nodes.len();
        let mut visit_info =
            vec![VisitInfo { visit_status: VisitStatus::NotVisited, parent_index: None }; n];
        let mut node_value_types = vec![None; n];
        let mut rust_nodes: Vec<Option<Arc<Node>>> = vec![None; n];

        for i in 0..n {
            Self::visit(
                i,
                None,
                proto_nodes,
                &mut visit_info,
                &mut rust_nodes,
                &mut node_value_types,
                NodeFactoryContext::Create(context),
            )?;
        }
        // flatten Vec<Option<T>> into Vec<T>, ignoring None values.
        let nodes: Vec<Arc<Node>> = rust_nodes.into_iter().flatten().collect();
        if nodes.len() != n {
            return Err(NodeError {
                index: 0,
                err: NodeEvaluationError::InternalError {
                    msg: format!(
                        "expected to create {} nodes, but created {} nodes",
                        n,
                        nodes.len()
                    ),
                },
            });
        }
        Ok((nodes, node_value_types))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::assert_that;
    use googletest::matcher::Matcher;
    use googletest::matchers::all;
    use googletest::matchers::anything;
    use googletest::matchers::elements_are;
    use googletest::matchers::eq;
    use googletest::matchers::err;
    use googletest::matchers::none;
    use googletest::matchers::ok;
    use googletest::matchers::pat;
    use googletest::matchers::predicate;
    use googletest::matchers::result_of;
    use googletest::matchers::some;
    use googletest::matchers::unordered_elements_are;
    use protobuf::{EnumOrUnknown, MessageFull};
    use sdv_telemetry_flags::set_array_subscript_enabled2;
    use sdv_telemetry_proto_rust::expression::combination_node::{
        ArithmeticOperator, LogicalOperator, Operator as OperatorProto, RelationalOperator,
        RoundingOperator,
    };
    use sdv_telemetry_proto_rust::expression::constant_leaf_node::Node_value as NodeValueProto;
    use sdv_telemetry_proto_rust::expression::{
        CombinationNode, ConstantLeafNode, FieldLeafNode, Node as NodeProto,
    };
    use sdv_telemetry_test_proto::test_message::{TestMessage, TestNestedMessage};
    use sdv_telemetry_test_utils::derefs_to;
    use sdv_telemetry_test_utils::match_unwrap;
    use sdv_telemetry_test_utils::parameterized_test;
    use std::assert_matches;
    use std::sync::LazyLock;

    use crate::mock::*;
    use crate::node::MessageSource;

    const BOOL_FIELD_NAME: &str = "bool_field";
    const FLOAT_FIELD_NAME: &str = "float_field";
    const MESSAGE_FIELD_NAME: &str = "message_field";
    const INT_FIELD_NAME: &str = "int_field";
    const REPEATED_INT_FIELD_NAME: &str = "repeated_i64s";
    const KNOWN_PUBLISHER_NAME: &str = "publisher_foo";
    const UNKNOWN_PUBLISHER_NAME: &str = "publisher_bar";

    static TEST_DESCRIPTOR_PROVIDER: LazyLock<MockDescriptorProvider> = LazyLock::new(|| {
        let mut descriptor_provider = MockDescriptorProvider::new();
        descriptor_provider
            .descriptors
            .insert(KNOWN_PUBLISHER_NAME.to_owned(), TestMessage::descriptor());
        descriptor_provider
    });

    static TEST_FDS: LazyLock<FileDescriptorsAndWkts> = LazyLock::new(|| {
        FileDescriptorsAndWkts::try_from(vec![
            TestMessage::descriptor().file_descriptor().proto().to_owned(),
        ])
        .unwrap()
    });

    static EMPTY_FDS: LazyLock<FileDescriptorsAndWkts> =
        LazyLock::new(|| FileDescriptorsAndWkts::try_from(vec![]).unwrap());

    fn descriptor_eq<'a>(expected: MessageDescriptor) -> impl Matcher<&'a MessageDescriptor> {
        let expected_name = expected.full_name().to_owned();
        all!(
            predicate(move |actual: &MessageDescriptor| { actual.proto() == expected.proto() }),
            result_of!(move |actual: &'a MessageDescriptor| actual.full_name(), eq(expected_name))
        )
    }

    fn make_create_context() -> NodeFactoryCreateContext<'static> {
        make_create_context_with_fds(&EMPTY_FDS)
    }

    fn make_validate_context() -> NodeFactoryValidateContext<'static> {
        make_validate_context_with_fds(&EMPTY_FDS)
    }

    fn make_create_context_with_fds<'a>(
        file_descriptors: &'a FileDescriptorsAndWkts,
    ) -> NodeFactoryCreateContext<'a> {
        NodeFactoryCreateContext {
            message_provider: Arc::new(MockMessageProvider::new()),
            descriptor_provider: &*TEST_DESCRIPTOR_PROVIDER,
            dynamic_message_builder: mock_dynamic_message_builder,
            file_descriptors,
        }
    }

    fn make_validate_context_with_fds<'a>(
        file_descriptors: &'a FileDescriptorsAndWkts,
    ) -> NodeFactoryValidateContext<'a> {
        NodeFactoryValidateContext {
            descriptor_provider: &*TEST_DESCRIPTOR_PROVIDER,
            file_descriptors,
        }
    }

    /// Create a combination node with two leaf nodes.
    fn create_combination_node(
        operator: OperatorProto,
        is_left_known: bool,
        left_field_name: &str,
        is_right_known: bool,
        right_field_name: &str,
    ) -> Vec<NodeProto> {
        let mut left_node = NodeProto::new();
        let left_field_node = left_node.mut_field_leaf_node();

        if is_left_known { KNOWN_PUBLISHER_NAME } else { UNKNOWN_PUBLISHER_NAME }
            .clone_into(&mut left_field_node.source_name);
        left_field_node.field_names = vec![left_field_name.to_owned()];

        let mut right_node = NodeProto::new();
        let right_field_node = right_node.mut_field_leaf_node();
        if is_right_known { KNOWN_PUBLISHER_NAME } else { UNKNOWN_PUBLISHER_NAME }
            .clone_into(&mut right_field_node.source_name);
        right_field_node.field_names = vec![right_field_name.to_owned()];

        let mut node = NodeProto::new();
        let combination_node = node.mut_combination_node();
        combination_node.left_index = Some(0);
        combination_node.right_index = Some(1);
        combination_node.operator = Some(operator);

        vec![left_node, right_node, node]
    }

    /// Create a combination node that checks whether the specified message list
    /// contains a message.
    fn create_contains_message_node(message_list_field_names: &[&str]) -> Vec<NodeProto> {
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();
        let mut node_2 = NodeProto::new();

        let mut message_list_field_leaf = FieldLeafNode::new();
        KNOWN_PUBLISHER_NAME.clone_into(&mut message_list_field_leaf.source_name);
        message_list_field_leaf.field_names =
            message_list_field_names.iter().map(|s| s.to_string()).collect();
        node_0.set_field_leaf_node(message_list_field_leaf);

        let mut message_field_leaf = FieldLeafNode::new();
        KNOWN_PUBLISHER_NAME.clone_into(&mut message_field_leaf.source_name);
        message_field_leaf.field_names = vec![MESSAGE_FIELD_NAME.to_owned()];
        node_1.set_field_leaf_node(message_field_leaf);

        let mut contains_node = CombinationNode::new();
        contains_node.left_index = Some(0); // list of messages
        contains_node.right_index = Some(1); // a single message
        contains_node.set_relational_operator(RelationalOperator::CONTAINS);
        node_2.set_combination_node(contains_node);

        vec![node_0, node_1, node_2]
    }

    /// Helper function that returns this tree:
    ///            index 2 (OPERATOR)
    ///          /              \
    ///    index 0              index 1
    ///    TRUE                  FALSE
    fn create_true_false_branch(op: LogicalOperator) -> Vec<NodeProto> {
        // setup
        let mut leaf_true = NodeProto::new();
        let mut leaf_false = NodeProto::new();
        let mut root_node = NodeProto::new();

        let mut constant_leaf = ConstantLeafNode::new();
        constant_leaf.set_bool_value(true);
        leaf_true.set_constant_leaf_node(constant_leaf.clone());
        constant_leaf.set_bool_value(false);
        leaf_false.set_constant_leaf_node(constant_leaf.clone());

        let mut combination_node = CombinationNode::new();
        combination_node.left_index = Some(0);
        combination_node.right_index = Some(1);
        combination_node.set_logical_operator(op);
        root_node.set_combination_node(combination_node);

        vec![leaf_true, leaf_false, root_node]
    }

    #[test]
    fn create_nodes_success() -> Result<(), NodeError> {
        // setup
        let op = LogicalOperator::AND;
        let node_factory = NodeFactoryImpl {};
        let context = make_create_context();
        let all_proto_nodes = create_true_false_branch(op);

        // action
        let (nodes, node_types) = node_factory.create_nodes(&all_proto_nodes, &context)?;

        // assert 1-1 correspondence between rust node and protobuf node
        for (rust_node, proto_node) in nodes.iter().zip(all_proto_nodes) {
            match rust_node.as_ref() {
                Node::ConstantLeaf { value } => {
                    if let NodeValue::Bool(value) = value {
                        assert_eq!(*value, proto_node.constant_leaf_node().bool_value());
                    } else {
                        panic!(
                            "Input Nodes contain only boolean constants, \
                                    output Node {value:?} is a non-boolean constant"
                        );
                    }
                }
                Node::Combination { operator, left, right } => {
                    assert_eq!(*operator, OperatorProto::LogicalOperator(op.into()));
                    assert!(Arc::ptr_eq(
                        left.as_ref().unwrap(),
                        &nodes[proto_node.combination_node().left_index.unwrap() as usize]
                    ));
                    assert!(Arc::ptr_eq(
                        right.as_ref().unwrap(),
                        &nodes[proto_node.combination_node().right_index.unwrap() as usize]
                    ));
                }
                _ => {
                    panic!(
                        "Output Nodes are expected to contain ConstantLeaf and \
                                Combination enum variants only"
                    )
                }
            }
        }
        // assert all nodes in this tree output boolean results
        assert!(node_types.iter().all(|value_type| *value_type == Some(NodeValueType::Bool)));
        Ok(())
    }

    #[test]
    fn create_nodes_unary_operator_two_children_fails() {
        // setup - root node has 2 child nodes but unary operator (NOT)
        let all_proto_nodes = create_true_false_branch(LogicalOperator::NOT);
        let node_factory = NodeFactoryImpl {};
        let context = make_create_context();

        // action
        let err = node_factory.create_nodes(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(
            &err,
            NodeError { err: NodeEvaluationError::UnaryOperatorIncorrectChildren, .. }
        );
    }

    #[test]
    fn create_nodes_unary_operator_success() {
        // setup
        let node_factory = NodeFactoryImpl {};
        let context = make_create_context();
        let mut leaf_true = NodeProto::new();
        let mut root_node = NodeProto::new();

        let mut constant_leaf = ConstantLeafNode::new();
        constant_leaf.set_bool_value(true);
        leaf_true.set_constant_leaf_node(constant_leaf.clone());

        //            index 1 (NOT)
        //          /              \
        //    index 0              no right child
        //    TRUE
        let mut combination_node = CombinationNode::new();
        combination_node.left_index = Some(0);
        combination_node.set_logical_operator(LogicalOperator::NOT);
        root_node.set_combination_node(combination_node);

        let all_proto_nodes = vec![leaf_true, root_node];

        // action
        node_factory.create_nodes(&all_proto_nodes, &context).unwrap();
    }

    #[test]
    fn create_nodes_binary_operator_no_right_child_fails() {
        // setup
        let node_factory = NodeFactoryImpl {};
        let context = make_create_context();
        let mut leaf_true = NodeProto::new();
        let mut root_node = NodeProto::new();

        let mut constant_leaf = ConstantLeafNode::new();
        constant_leaf.set_bool_value(true);
        leaf_true.set_constant_leaf_node(constant_leaf.clone());

        //            index 1 (AND)
        //          /              \
        //    index 0              no right child
        //    TRUE
        let mut combination_node = CombinationNode::new();
        combination_node.left_index = Some(0);
        combination_node.set_logical_operator(LogicalOperator::AND);
        root_node.set_combination_node(combination_node.clone());

        let all_proto_nodes = vec![leaf_true, root_node];

        // action
        let err = node_factory.create_nodes(&all_proto_nodes, &context).unwrap_err();

        // assert error because binary operator needs 2 children
        assert_matches!(
            &err,
            NodeError { index: 1, err: NodeEvaluationError::BinaryOperatorIncorrectChildren }
        );
    }

    #[test]
    fn create_nodes_index_out_of_bounds_fails() {
        // setup root node with children at index 10 and 20 (out of bound)
        let node_factory = NodeFactoryImpl {};
        let context = make_create_context();
        let mut proto_node = NodeProto::new();
        let mut combination_node = CombinationNode::new();
        combination_node.left_index = Some(10);
        combination_node.right_index = Some(20);
        combination_node.set_logical_operator(LogicalOperator::AND);
        proto_node.set_combination_node(combination_node);

        let all_proto_nodes = vec![proto_node];

        // action
        let err = node_factory.create_nodes(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(
            &err,
            NodeError { index: 10, err: NodeEvaluationError::IndexOutOfBound { .. } }
        );
    }

    #[test]
    fn create_nodes_cyclic_dependency_fails() {
        // setup node_0 depends on node_1 and node_1 depends on node_0
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();
        let mut combination_node = CombinationNode::new();
        combination_node.set_logical_operator(LogicalOperator::NOT);
        combination_node.left_index = Some(1);
        node_0.set_combination_node(combination_node.clone());
        combination_node.left_index = Some(0);
        node_1.set_combination_node(combination_node);
        let all_proto_nodes = vec![node_0, node_1];
        let node_factory = NodeFactoryImpl {};
        let context = make_create_context();

        // action
        let err = node_factory.create_nodes(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(
            &err,
            NodeError {
                err: NodeEvaluationError::CyclicDependency { cycle },
                ..
            }
            if cycle == &vec![1, 0, 1]
        );
    }

    #[test]
    fn validate_node_type_not_set_fails() {
        let all_proto_nodes = vec![NodeProto::new()];
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(&err, NodeError { index: 0, err: NodeEvaluationError::NodeTypeNotSet });
    }

    #[test]
    fn validate_node_value_not_set_fails() {
        let mut node = NodeProto::new();
        node.set_constant_leaf_node(ConstantLeafNode::new());
        let all_proto_nodes = vec![node];
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(&err, NodeError { err: NodeEvaluationError::ConstantValueNotSet, .. });
    }

    #[test]
    fn validate_node_operator_not_set_fails() {
        let mut node = NodeProto::new();
        node.set_combination_node(CombinationNode::new());
        let all_proto_nodes = vec![node];
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(&err, NodeError { err: NodeEvaluationError::OperatorNotSet, .. });
    }

    #[test]
    fn validate_deprecated_all_eq_operator_fails() {
        let mut combination_node = CombinationNode::new();
        combination_node.set_relational_operator(RelationalOperator::ALL_EQ);
        combination_node.left_index = Some(1);
        combination_node.right_index = Some(2);

        let mut node_0 = NodeProto::new();
        node_0.set_combination_node(combination_node);

        // Children are required to be set (values don't matter) because their validation happens first
        let mut constant_leaf_node = ConstantLeafNode::new();
        constant_leaf_node.set_double_value(1.0);
        let mut node_1 = NodeProto::new();
        node_1.set_constant_leaf_node(constant_leaf_node.clone());
        let mut node_2 = NodeProto::new();
        node_2.set_constant_leaf_node(constant_leaf_node);

        let all_proto_nodes = vec![node_0, node_1, node_2];
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        assert_matches!(
            &err,
            NodeError {
                err: NodeEvaluationError::DeprecatedOperator {
                    op: OperatorProto::RelationalOperator(r_op)
                },
                index: 0,
            }
            if r_op.enum_value().unwrap() == RelationalOperator::ALL_EQ
        );
    }

    #[test]
    fn validate_node_has_string_field_success() {
        let mut node_0 = NodeProto::new();
        let mut leaf = FieldLeafNode::new();
        leaf.source_name = KNOWN_PUBLISHER_NAME.to_string();
        leaf.field_names = vec!["string_field".to_string()];
        node_0.set_field_leaf_node(leaf);
        let all_proto_nodes = vec![node_0];
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let nodes = node_factory.validate(&all_proto_nodes, &context);

        // assert
        assert_that!(nodes, ok(anything()));
    }

    #[test]
    fn validate_child_is_self_fails() {
        // setup node_0 whose child is itself
        let mut node_0 = NodeProto::new();
        let mut combination_node = CombinationNode::new();
        combination_node.set_logical_operator(LogicalOperator::NOT);
        combination_node.left_index = Some(0);
        node_0.set_combination_node(combination_node);
        let all_proto_nodes = vec![node_0];
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(
            &err,
            NodeError { err: NodeEvaluationError::CyclicDependency{cycle}, .. }
            if cycle == &vec![0, 0]
        );
    }

    #[test]
    fn validate_cyclic_dependency_fails() {
        // setup node_0 depends on node_1 and node_1 depends on node_0
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();
        let mut combination_node = CombinationNode::new();
        combination_node.set_logical_operator(LogicalOperator::NOT);
        combination_node.left_index = Some(1);
        node_0.set_combination_node(combination_node.clone());
        combination_node.left_index = Some(0);
        node_1.set_combination_node(combination_node);
        let all_proto_nodes = vec![node_0, node_1];
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(
            &err,
            NodeError { err: NodeEvaluationError::CyclicDependency{cycle}, .. }
            if cycle == &vec![1, 0, 1]
        );
    }

    #[test]
    fn validate_child_node_index_out_of_bound_fails() {
        // setup node_0 whose child is at index 42
        let mut node_0 = NodeProto::new();
        let mut combination_node = CombinationNode::new();
        combination_node.set_logical_operator(LogicalOperator::NOT);
        combination_node.left_index = Some(42);
        node_0.set_combination_node(combination_node);
        let all_proto_nodes = vec![node_0];
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(
            &err,
            NodeError { index: 42, err: NodeEvaluationError::IndexOutOfBound { .. } }
        );
    }

    #[test]
    fn validate_combination_node_did_not_specify_operator_fails() {
        let mut node_0 = NodeProto::new();
        node_0.set_combination_node(CombinationNode::new());
        let all_proto_nodes = vec![node_0];
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(&err, NodeError { err: NodeEvaluationError::OperatorNotSet, .. });
    }

    #[test]
    fn validate_missing_left_child_fails() {
        let mut node_0 = NodeProto::new();
        let mut combination_node = CombinationNode::new();
        combination_node.set_relational_operator(RelationalOperator::EQ);
        combination_node.right_index = Some(0);
        node_0.set_combination_node(combination_node);
        let all_proto_nodes = vec![node_0];
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(&err, NodeError { index: 0, err: NodeEvaluationError::LeftChildNotSet });
    }

    #[test]
    fn validate_binary_operator_no_right_child_fails() {
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();
        let mut constant_leaf = ConstantLeafNode::new();
        constant_leaf.set_bool_value(true);
        node_0.set_constant_leaf_node(constant_leaf);
        // binary operator but only specified left child index
        let mut combination_node = CombinationNode::new();
        combination_node.set_relational_operator(RelationalOperator::EQ);
        combination_node.left_index = Some(0);
        node_1.set_combination_node(combination_node);

        let all_proto_nodes = vec![node_0, node_1];
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(
            &err,
            NodeError { index: 1, err: NodeEvaluationError::BinaryOperatorIncorrectChildren }
        );
    }

    #[test]
    fn validate_unary_operator_with_two_children_fails() {
        // setup - root node has 2 child nodes but unary operator (NOT)
        let all_proto_nodes = create_true_false_branch(LogicalOperator::NOT);
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_matches!(
            &err,
            NodeError { err: NodeEvaluationError::UnaryOperatorIncorrectChildren, .. }
        );
    }

    #[test]
    fn validate_unary_operator_no_right_child_ok() {
        // setup
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();
        let mut leaf_true = NodeProto::new();
        let mut root_node = NodeProto::new();

        let mut constant_leaf = ConstantLeafNode::new();
        constant_leaf.set_bool_value(true);
        leaf_true.set_constant_leaf_node(constant_leaf.clone());

        //            index 1 (NOT)
        //          /              \
        //    index 0              no right child
        //    TRUE
        let mut combination_node = CombinationNode::new();
        combination_node.left_index = Some(0);
        combination_node.set_logical_operator(LogicalOperator::NOT);
        root_node.set_combination_node(combination_node);

        let all_proto_nodes = vec![leaf_true, root_node];

        // action
        let nodes = node_factory.validate(&all_proto_nodes, &context);

        // assert
        assert_that!(nodes, ok(anything()));
    }

    #[test]
    fn validate_unary_arithmetic_operator_no_right_child_ok() {
        // setup
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();
        let mut leaf_num = NodeProto::new();
        let mut root_node = NodeProto::new();

        let mut constant_leaf_negative_four_point_eight = ConstantLeafNode::new();
        constant_leaf_negative_four_point_eight.set_float_value(-4.8);
        leaf_num.set_constant_leaf_node(constant_leaf_negative_four_point_eight);

        //            index 1 (ABSOLUTE)
        //          /              \
        //    index 0              no right child
        //    -4.8
        let mut absolute_node = CombinationNode::new();
        absolute_node.left_index = Some(0);
        absolute_node.set_arithmetic_operator(ArithmeticOperator::ABSOLUTE);
        root_node.set_combination_node(absolute_node);

        let all_proto_nodes = vec![leaf_num, root_node];

        // action
        let nodes = node_factory.validate(&all_proto_nodes, &context);

        // assert
        assert_that!(nodes, ok(anything()));
    }

    #[test]
    fn validate_arithmetic_operator_incompatible_types_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();

        let mut constant_leaf_true = ConstantLeafNode::new();
        constant_leaf_true.set_bool_value(true);
        node_0.set_constant_leaf_node(constant_leaf_true);

        let mut add_node = CombinationNode::new();
        add_node.left_index = Some(0); // True
        add_node.right_index = Some(0); // True
        add_node.set_arithmetic_operator(ArithmeticOperator::ADD);
        node_1.set_combination_node(add_node);

        let all_proto_nodes = vec![node_0, node_1];

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        assert_matches!(
            &err,
            NodeError {
                index: 1,
                err: NodeEvaluationError::ArithmeticOperatorIncompatibleOperands
            }
        );
    }

    #[test]
    fn validate_relational_operator_incompatible_types_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();
        let all_proto_nodes = create_contains_message_node(&[MESSAGE_FIELD_NAME, "repeated_i32s"]);

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        assert_matches!(
            &err,
            NodeError { err: NodeEvaluationError::ContainsOperatorIncompatibleOperands, .. }
        );
    }

    #[test]
    fn validate_relational_operator_incompatible_message_types_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();
        let all_proto_nodes = create_contains_message_node(&["repeated_empty"]);

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        assert_matches!(
            &err,
            NodeError { err: NodeEvaluationError::ContainsOperatorIncompatibleOperands, .. }
        );
    }

    #[test]
    fn validate_relational_operator_message_types_success() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();
        let all_proto_nodes = create_contains_message_node(&["repeated_messages"]);

        // action
        node_factory.validate(&all_proto_nodes, &context).unwrap();
    }

    #[test]
    fn validate_logical_operator_incompatible_types_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();

        let mut constant_leaf_one = ConstantLeafNode::new();
        constant_leaf_one.set_int32_value(1);
        node_0.set_constant_leaf_node(constant_leaf_one);

        let mut or_node = CombinationNode::new();
        or_node.left_index = Some(0);
        or_node.right_index = Some(0);
        or_node.set_logical_operator(LogicalOperator::OR);
        node_1.set_combination_node(or_node);

        let all_proto_nodes = vec![node_0, node_1];

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        assert_matches!(
            &err,
            NodeError { index: 1, err: NodeEvaluationError::LogicalOperatorIncompatibleOperands }
        );
    }

    #[test]
    fn validate_rounding_operator_incompatible_types_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();

        let mut constant_leaf_one = ConstantLeafNode::new();
        constant_leaf_one.set_int32_value(10);
        node_0.set_constant_leaf_node(constant_leaf_one);

        let mut floor_node = CombinationNode::new();
        floor_node.left_index = Some(0); // fails because rounding requires floating point
        floor_node.set_rounding_operator(RoundingOperator::FLOOR);
        node_1.set_combination_node(floor_node);

        let all_proto_nodes = vec![node_0, node_1];

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        assert_matches!(
            &err,
            NodeError { index: 1, err: NodeEvaluationError::RoundingOperatorIncompatibleOperands }
        );
    }

    #[test]
    fn validate_rounding_operator_has_two_children_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();

        let mut constant_leaf_one = ConstantLeafNode::new();
        constant_leaf_one.set_int32_value(1);
        node_0.set_constant_leaf_node(constant_leaf_one);

        let mut floor_node = CombinationNode::new();
        floor_node.left_index = Some(0);
        floor_node.right_index = Some(0); // fails for having right child
        floor_node.set_rounding_operator(RoundingOperator::FLOOR);
        node_1.set_combination_node(floor_node);

        let all_proto_nodes = vec![node_0, node_1];

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        assert_matches!(
            &err,
            NodeError { index: 1, err: NodeEvaluationError::UnaryOperatorIncorrectChildren }
        );
    }

    #[test]
    fn validate_rounding_operator_no_right_child_ok() {
        // setup
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();

        let mut constant_leaf_negative_four_point_eight = ConstantLeafNode::new();
        constant_leaf_negative_four_point_eight.set_float_value(-4.8);
        node_0.set_constant_leaf_node(constant_leaf_negative_four_point_eight);

        //            index 1 (CEIL)
        //          /              \
        //    index 0              no right child
        //    -4.8
        let mut ceil_node = CombinationNode::new();
        ceil_node.left_index = Some(0);
        ceil_node.set_rounding_operator(RoundingOperator::CEIL);
        node_1.set_combination_node(ceil_node);

        let all_proto_nodes = vec![node_0, node_1];

        // action
        let nodes = node_factory.validate(&all_proto_nodes, &context);

        // assert
        assert_that!(nodes, ok(anything()));
    }

    #[test]
    fn validate_field_leaf_node_no_descriptor_success() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        let mut node = NodeProto::new();
        let field_leaf = node.mut_field_leaf_node();
        UNKNOWN_PUBLISHER_NAME.clone_into(&mut field_leaf.source_name);
        field_leaf.field_names = vec![INT_FIELD_NAME.to_owned()];

        // action
        let res = node_factory.validate(&[node], &context).unwrap();

        assert_eq!(&res, &[None]);
    }

    #[test]
    fn validate_recursive_field_leaf_node_no_descriptor_success() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        // Node 0: yields message with unknown descriptor (UNKNOWN_PUBLISHER, empty fields)
        let mut node_0 = NodeProto::new();
        let field_leaf_0 = node_0.mut_field_leaf_node();
        UNKNOWN_PUBLISHER_NAME.clone_into(&mut field_leaf_0.source_name);
        field_leaf_0.field_names = vec![];

        // Node 1: child of Node 0, has fields. Should yield None type.
        let mut node_1 = NodeProto::new();
        let field_leaf_1 = node_1.mut_field_leaf_node();
        field_leaf_1.expression_node_index = Some(0);
        field_leaf_1.field_names = vec!["some_field".to_owned()];

        // Node 2: child of Node 0, no fields. Should yield Message { descriptor: None } type.
        let mut node_2 = NodeProto::new();
        let field_leaf_2 = node_2.mut_field_leaf_node();
        field_leaf_2.expression_node_index = Some(0);
        field_leaf_2.field_names = vec![];

        let all_proto_nodes = vec![node_0, node_1, node_2];

        // action
        let res = node_factory.validate(&all_proto_nodes, &context).unwrap();

        // assert
        assert_eq!(res.len(), 3);
        assert_matches!(&res[0], Some(NodeValueType::Message { descriptor: None }));
        assert_eq!(&res[1], &None);
        assert_matches!(&res[2], Some(NodeValueType::Message { descriptor: None }));
    }

    #[test]
    fn validate_field_leaf_node_expression_node_flag_disabled() {
        set_array_subscript_enabled2(false);
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        // Node 0: yields message (KNOWN_PUBLISHER, empty fields)
        let mut node_0 = NodeProto::new();
        let field_leaf_0 = node_0.mut_field_leaf_node();
        KNOWN_PUBLISHER_NAME.clone_into(&mut field_leaf_0.source_name);
        field_leaf_0.field_names = vec![];

        // Node 1: child of Node 0. If flag is disabled, it should ignore expression_node_index
        // and fall back to source_name (which is empty).
        // Since source_name is empty, it should fail to get descriptor (or get None)
        // and yield None type (since field_names is not empty).
        let mut node_1 = NodeProto::new();
        let field_leaf_1 = node_1.mut_field_leaf_node();
        field_leaf_1.expression_node_index = Some(0);
        field_leaf_1.field_names = vec![INT_FIELD_NAME.to_owned()];

        let all_proto_nodes = vec![node_0, node_1];

        // action
        let res = node_factory.validate(&all_proto_nodes, &context).unwrap();

        // assert
        assert_eq!(res.len(), 2);
        // Node 0 should still validate fine because it doesn't use expression_node_index
        assert_matches!(&res[0], Some(NodeValueType::Message { descriptor: Some(_) }));
        // Node 1 should yield None type because it falls back to empty publisher
        assert_eq!(&res[1], &None);
    }

    #[test]
    fn validate_field_leaf_node_source_name_empty_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        let mut node = NodeProto::new();
        let mut field_leaf = FieldLeafNode::new();
        // source_name is empty, expression_node_index is None
        field_leaf.field_names = vec![INT_FIELD_NAME.to_owned()];
        node.set_field_leaf_node(field_leaf);
        let all_proto_nodes = vec![node];

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_eq!(err.index, 0);
        assert_matches!(err.err, NodeEvaluationError::SourceNameMustBeNonEmpty);
    }

    #[test]
    fn validate_field_leaf_node_expression_and_source_name_set_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        // Node 0: yields message (KNOWN_PUBLISHER, empty fields)
        let mut node_0 = NodeProto::new();
        let field_leaf_0 = node_0.mut_field_leaf_node();
        KNOWN_PUBLISHER_NAME.clone_into(&mut field_leaf_0.source_name);
        field_leaf_0.field_names = vec![];

        // Node 1: child of Node 0. Has expression_node_index AND source_name set.
        let mut node_1 = NodeProto::new();
        let field_leaf_1 = node_1.mut_field_leaf_node();
        field_leaf_1.expression_node_index = Some(0);
        KNOWN_PUBLISHER_NAME.clone_into(&mut field_leaf_1.source_name); // Invalid! should be empty
        field_leaf_1.field_names = vec![INT_FIELD_NAME.to_owned()];

        let all_proto_nodes = vec![node_0, node_1];

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        // assert
        assert_eq!(err.index, 1);
        assert_matches!(err.err, NodeEvaluationError::SourceNameMustBeEmpty);
    }

    #[test]
    fn validate_field_leaf_node_descriptor_provider_error_fails() {
        let node_factory = NodeFactoryImpl {};
        // make descriptor provider return error
        let mut descriptor_provider = MockDescriptorProvider::new();
        descriptor_provider
            .error_provider
            .replace(Box::new(|| DescriptorProviderError::InvalidPublisherName));
        let context = NodeFactoryValidateContext {
            descriptor_provider: &descriptor_provider,
            file_descriptors: &EMPTY_FDS,
        };

        let mut node = NodeProto::new();
        let mut field_leaf = FieldLeafNode::new();
        KNOWN_PUBLISHER_NAME.clone_into(&mut field_leaf.source_name);
        field_leaf.field_names = vec![INT_FIELD_NAME.to_owned()];
        node.set_field_leaf_node(field_leaf);
        let all_proto_nodes = vec![node];

        // action
        let err = node_factory.validate(&all_proto_nodes, &context).unwrap_err();

        assert_matches!(
            &err,
            NodeError { index: 0, err: NodeEvaluationError::DescriptorProviderError { .. } }
        );
    }

    // Validates relational operators with different operand availability combinations.
    parameterized_test!(
        #[test]
        validate_combination_node,

        |operator: RelationalOperator, is_left_known, is_right_known, is_list| {
            let node_factory = NodeFactoryImpl {};
            let context = make_validate_context();
            let all_proto_nodes = create_combination_node(
                OperatorProto::RelationalOperator(operator.into()),
                is_left_known,
                if is_list { REPEATED_INT_FIELD_NAME } else { INT_FIELD_NAME },
                is_right_known,
                INT_FIELD_NAME);

            let res = node_factory.validate(&all_proto_nodes, &context).unwrap();

            assert_eq!(&res[2], &Some(NodeValueType::Bool));
        },

        gt_left_unknown_type_success: (RelationalOperator::GT, false, true, false,),
        gt_right_unknown_type_success: (RelationalOperator::GT, true, false, false,),
        gt_both_unknown_types_success: (RelationalOperator::GT, false, false, false,),
        gt_or_eq_left_unknown_type_success: (RelationalOperator::GT_OR_EQ, false, true, false,),
        gt_or_eq_right_unknown_type_success: (RelationalOperator::GT_OR_EQ, true, false, false,),
        gt_or_eq_both_unknown_types_success: (RelationalOperator::GT_OR_EQ, false, false, false,),
        lt_left_unknown_type_success: (RelationalOperator::LT, false, true, false,),
        lt_right_unknown_type_success: (RelationalOperator::LT, true, false, false,),
        lt_both_unknown_types_success: (RelationalOperator::LT, false, false, false,),
        lt_or_eq_left_unknown_type_success: (RelationalOperator::LT_OR_EQ, false, true, false,),
        lt_or_eq_right_unknown_type_success: (RelationalOperator::LT_OR_EQ, true, false, false,),
        lt_or_eq_both_unknown_types_success: (RelationalOperator::LT_OR_EQ, false, false, false,),
        contains_left_unknown_type_success: (RelationalOperator::CONTAINS, false, true, true,),
        contains_right_unknown_type_success: (RelationalOperator::CONTAINS, true, false, true,),
        contains_both_unknown_types_success: (RelationalOperator::CONTAINS, false, false, true,),
        does_not_contain_left_unknown_type_success: (RelationalOperator::DOES_NOT_CONTAIN, false, true, true,),
        does_not_contain_right_unknown_type_success: (RelationalOperator::DOES_NOT_CONTAIN, true, false, true,),
        does_not_contain_both_unknown_types_success: (RelationalOperator::DOES_NOT_CONTAIN, false, false, true,),
        list_eq_left_unknown_type_success: (RelationalOperator::EQ, false, true, true,),
        list_eq_right_unknown_type_success: (RelationalOperator::EQ, true, false, true,),
        list_eq_both_unknown_types_success: (RelationalOperator::EQ, false, false, true,),
    );

    // Validates logical operators with different operand availability combinations.
    parameterized_test!(
        #[test]
        validate_combination_node,

        |operator: LogicalOperator, is_left_known, is_right_known| {
            let node_factory = NodeFactoryImpl {};
            let context = make_validate_context();
            let all_proto_nodes = create_combination_node(
                OperatorProto::LogicalOperator(operator.into()),
                is_left_known,
                BOOL_FIELD_NAME,
                is_right_known,
                BOOL_FIELD_NAME);

            let res = node_factory.validate(&all_proto_nodes, &context).unwrap();

            assert_eq!(&res[2], &Some(NodeValueType::Bool));
        },

        and_left_unknown_type_success: (LogicalOperator::AND, false, true,),
        and_right_unknown_type_success: (LogicalOperator::AND, true, false,),
        and_both_unknown_types_success: (LogicalOperator::AND, false, false,),
        or_left_unknown_type_success: (LogicalOperator::OR, false, true,),
        or_right_unknown_type_success: (LogicalOperator::OR, true, false,),
        or_both_unknown_types_success: (LogicalOperator::OR, false, false,),
        xor_left_unknown_type_success: (LogicalOperator::XOR, false, true,),
        xor_right_unknown_type_success: (LogicalOperator::XOR, true, false,),
        xor_both_unknown_types_success: (LogicalOperator::XOR, false, false,),
    );

    #[test]
    fn validate_combination_node_not_unknown_type_success() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        let mut left_node = NodeProto::new();
        let left_field_node = left_node.mut_field_leaf_node();
        UNKNOWN_PUBLISHER_NAME.clone_into(&mut left_field_node.source_name);
        left_field_node.field_names = vec![BOOL_FIELD_NAME.to_owned()];

        let mut node = NodeProto::new();
        let combination_node = node.mut_combination_node();
        combination_node.left_index = Some(0);
        combination_node.set_logical_operator(LogicalOperator::NOT);

        let all_proto_nodes = &[left_node, node];

        let res = node_factory.validate(all_proto_nodes, &context).unwrap();

        assert_eq!(&res[1], &Some(NodeValueType::Bool));
    }

    // Validates arithmetic operators with different operand availability combinations.
    parameterized_test!(
        #[test]
        validate_combination_node,

        |operator: ArithmeticOperator, are_float_operands, is_left_known, is_right_known, expected_result| {
            let node_factory = NodeFactoryImpl {};
            let context = make_validate_context();
            let all_proto_nodes = create_combination_node(
                OperatorProto::ArithmeticOperator(operator.into()),
                is_left_known,
                if are_float_operands { FLOAT_FIELD_NAME } else { INT_FIELD_NAME },
                is_right_known,
                if are_float_operands { FLOAT_FIELD_NAME } else { INT_FIELD_NAME });

            let res = node_factory.validate(&all_proto_nodes, &context).unwrap();

            assert_eq!(&res[2], &expected_result);
        },

        add_int_left_unknown_type_success: (ArithmeticOperator::ADD, false, false, true, None,),
        add_int_right_unknown_type_success: (ArithmeticOperator::ADD, false, true, false, None,),
        add_int_both_unknown_types_success: (ArithmeticOperator::ADD, false, false, false, None,),
        add_float_left_unknown_type_success: (ArithmeticOperator::ADD, true, false, true, Some(NodeValueType::Float),),
        add_float_right_unknown_type_success: (ArithmeticOperator::ADD, true, true, false, Some(NodeValueType::Float),),
        add_float_both_unknown_types_success: (ArithmeticOperator::ADD, true, false, false, None,),
        subtract_int_left_unknown_type_success: (ArithmeticOperator::SUBTRACT, false, false, true, None,),
        subtract_int_right_unknown_type_success: (ArithmeticOperator::SUBTRACT, false, true, false, None,),
        subtract_int_both_unknown_types_success: (ArithmeticOperator::SUBTRACT, false, false, false, None,),
        subtract_float_left_unknown_type_success: (ArithmeticOperator::SUBTRACT, true, false, true, Some(NodeValueType::Float),),
        subtract_float_right_unknown_type_success: (ArithmeticOperator::SUBTRACT, true, true, false, Some(NodeValueType::Float),),
        subtract_float_both_unknown_types_success: (ArithmeticOperator::SUBTRACT, true, false, false, None,),
        multiply_int_left_unknown_type_success: (ArithmeticOperator::MULTIPLY, false, false, true, None,),
        multiply_int_right_unknown_type_success: (ArithmeticOperator::MULTIPLY, false, true, false, None,),
        multiply_int_both_unknown_types_success: (ArithmeticOperator::MULTIPLY, false, false, false, None,),
        multiply_float_left_unknown_type_success: (ArithmeticOperator::MULTIPLY, true, false, true, Some(NodeValueType::Float),),
        multiply_float_right_unknown_type_success: (ArithmeticOperator::MULTIPLY, true, true, false, Some(NodeValueType::Float),),
        multiply_float_both_unknown_types_success: (ArithmeticOperator::MULTIPLY, true, false, false, None,),
        power_int_left_unknown_type_success: (ArithmeticOperator::POWER, false, false, true, Some(NodeValueType::Float),),
        power_int_right_unknown_type_success: (ArithmeticOperator::POWER, false, true, false, Some(NodeValueType::Float),),
        power_int_both_unknown_types_success: (ArithmeticOperator::POWER, false, false, false, Some(NodeValueType::Float),),
        power_float_left_unknown_type_success: (ArithmeticOperator::POWER, true, false, true, Some(NodeValueType::Float),),
        power_float_right_unknown_type_success: (ArithmeticOperator::POWER, true, true, false, Some(NodeValueType::Float),),
        power_float_both_unknown_types_success: (ArithmeticOperator::POWER, true, false, false, Some(NodeValueType::Float),),
        divide_left_unknown_type_success: (ArithmeticOperator::DIVIDE, false, false, true, Some(NodeValueType::Float),),
        divide_right_unknown_type_success: (ArithmeticOperator::DIVIDE, false, true, false, Some(NodeValueType::Float),),
        divide_both_unknown_types_success: (ArithmeticOperator::DIVIDE, false, false, false, Some(NodeValueType::Float),),
        modulo_trunc_left_unknown_type_success: (ArithmeticOperator::MODULO_TRUNC, false, false, true, Some(NodeValueType::Int),),
        modulo_trunc_right_unknown_type_success: (ArithmeticOperator::MODULO_TRUNC, false, true, false, Some(NodeValueType::Int),),
        modulo_trunc_both_unknown_types_success: (ArithmeticOperator::MODULO_TRUNC, false, false, false, Some(NodeValueType::Int),),
    );

    #[test]
    fn validate_combination_node_rounding_unknown_type_success() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        let mut left_node = NodeProto::new();
        let left_field_node = left_node.mut_field_leaf_node();
        UNKNOWN_PUBLISHER_NAME.clone_into(&mut left_field_node.source_name);
        left_field_node.field_names = vec![INT_FIELD_NAME.to_owned()];

        let mut node = NodeProto::new();
        let combination_node = node.mut_combination_node();
        combination_node.left_index = Some(0);
        combination_node.set_rounding_operator(RoundingOperator::ROUND);

        let all_proto_nodes = &[left_node, node];

        let res = node_factory.validate(all_proto_nodes, &context).unwrap();

        assert_eq!(&res[1], &Some(NodeValueType::Int));
    }

    #[test]
    fn validate_function_node_timestamp_time_source_not_set_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        let mut node = NodeProto::new();
        node.mut_function_leaf_node().mut_get_current_timestamp();

        let result = node_factory.validate(&[node], &context);

        assert_matches!(
            result,
            Err(NodeError {
                index: 0,
                err: NodeEvaluationError::FunctionLeafNodeArgumentError {
                    error: FunctionLeafNodeArgumentError::GetCurrentTimestampError(
                        FunctionLeafNodeGetCurrentTimestampArgumentError::TimeSourceNotSet,
                    ),
                }
            })
        );
    }

    #[test]
    fn validate_function_node_timestamp_time_source_not_supported_fails() {
        let node_factory = NodeFactoryImpl {};
        let context = make_validate_context();

        let mut node = NodeProto::new();
        let timestamp_node = node.mut_function_leaf_node().mut_get_current_timestamp();
        timestamp_node.time_source = EnumOrUnknown::from_i32(9999);

        let result = node_factory.validate(&[node], &context);

        assert_matches!(
            result,
            Err(NodeError {
                index: 0,
                err: NodeEvaluationError::FunctionLeafNodeArgumentError {
                    error: FunctionLeafNodeArgumentError::GetCurrentTimestampError(
                        FunctionLeafNodeGetCurrentTimestampArgumentError::TimeSourceNotSupported,
                    ),
                }
            })
        );
    }

    parameterized_test!(
        #[test]
        validate_function_node_timestamp_time_source,
        |time_source: TimeSourceProto| {
            let node_factory = NodeFactoryImpl {};
            let context = make_validate_context();

            let mut node = NodeProto::new();
            let timestamp_node = node.mut_function_leaf_node().mut_get_current_timestamp();
            timestamp_node.time_source = time_source.into();

            let result = node_factory.validate(&[node], &context);

            assert_that!(result, ok(elements_are![some(eq(&NodeValueType::Int))]));
        },

        realtime: (TimeSourceProto::REALTIME_CLOCK),
        monotonic_time_since_boot: (TimeSourceProto::MONOTONIC_TIME_SINCE_BOOT),
        monotonic_time_since_boot_or_resume: (TimeSourceProto::MONOTONIC_TIME_SINCE_BOOT_OR_RESUME),
    );

    #[test]
    fn validate_success() {
        let node_factory = NodeFactoryImpl::new();
        let context = make_validate_context();
        // setup tree containing all 4 types of operators
        //                    index 4 (NOT)
        //                    /
        //                index 3
        //               LT_OR_EQ
        //              /          \
        //         index 1        index 2
        //          ROUND          MULTIPLY
        //           /           /         \
        //    index 0          index 0    index 0
        //       0.5             0.5         0.5
        let mut node_0 = NodeProto::new();
        let mut node_1 = NodeProto::new();
        let mut node_2 = NodeProto::new();
        let mut node_3 = NodeProto::new();
        let mut node_4 = NodeProto::new();

        let mut constant_leaf_point_five = ConstantLeafNode::new();
        constant_leaf_point_five.set_double_value(0.5);
        node_0.set_constant_leaf_node(constant_leaf_point_five);

        let mut round_node = CombinationNode::new();
        round_node.left_index = Some(0); // 0.5
        round_node.set_rounding_operator(RoundingOperator::ROUND);
        node_1.set_combination_node(round_node);

        let mut multiply_node = CombinationNode::new();
        multiply_node.left_index = Some(0); // 0.5
        multiply_node.right_index = Some(0); // 0.5
        multiply_node.set_arithmetic_operator(ArithmeticOperator::MULTIPLY);
        node_2.set_combination_node(multiply_node);

        let mut lt_eq_node = CombinationNode::new();
        lt_eq_node.left_index = Some(1); // 0.5 rounded = 1
        lt_eq_node.right_index = Some(2); // 0.5 * 0.5 = 0.25
        lt_eq_node.set_relational_operator(RelationalOperator::LT_OR_EQ);
        node_3.set_combination_node(lt_eq_node);

        let mut not_node = CombinationNode::new();
        not_node.left_index = Some(3); // 1 <= 0.25
        not_node.set_logical_operator(LogicalOperator::NOT);
        node_4.set_combination_node(not_node);

        let all_proto_nodes = vec![node_0, node_1, node_2, node_3, node_4];
        let expected_types = vec![
            NodeValueType::Float,
            NodeValueType::Int,
            NodeValueType::Float,
            NodeValueType::Bool,
            NodeValueType::Bool,
        ];

        // action
        let node_value_types = node_factory.validate(&all_proto_nodes, &context).unwrap();

        // assert
        for (actual_type, expected_type) in node_value_types.into_iter().zip(expected_types) {
            assert_eq!(actual_type, Some(expected_type));
        }
    }

    fn constant_proto(val: NodeValueProto) -> NodeProto {
        NodeProto {
            node_type: Some(NodeTypeProto::ConstantLeafNode(ConstantLeafNode {
                node_value: Some(val),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn message_builder_proto(
        message_type: Option<&str>,
        field_assignments: Vec<FieldAssignmentProto>,
    ) -> NodeProto {
        NodeProto {
            node_type: Some(NodeTypeProto::MessageBuilderNode(MessageBuilderNodeProto {
                message_type: message_type.map(ToOwned::to_owned),
                field_assignments,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn field_assignment_proto(
        field_name: Option<&str>,
        index: Option<u32>,
    ) -> FieldAssignmentProto {
        FieldAssignmentProto {
            field_name: field_name.map(ToOwned::to_owned),
            expression_node_index: index,
            ..Default::default()
        }
    }

    #[test]
    fn create_nodes_message_builder_node_success() {
        sdv_telemetry_flags::set_message_builder_node_enabled2(true);

        let proto_nodes = vec![
            constant_proto(NodeValueProto::BoolValue(true)),
            constant_proto(NodeValueProto::Int32Value(42)),
            message_builder_proto(Some("google.sdv.telemetry.test.TestNestedMessage"), vec![]),
            message_builder_proto(
                Some("google.sdv.telemetry.test.TestMessage"),
                vec![
                    field_assignment_proto(Some("bool_field"), Some(0)),
                    field_assignment_proto(Some("int_field"), Some(1)),
                    // Int -> Float conversions are allowed.
                    field_assignment_proto(Some("float_field"), Some(1)),
                    field_assignment_proto(Some("message_field"), Some(2)),
                    // Message -> Any conversions are allowed.
                    field_assignment_proto(Some("any_field"), Some(2)),
                ],
            ),
        ];

        let factory = NodeFactoryImpl::new();
        let context = make_create_context_with_fds(&TEST_FDS);
        let create_result = factory.create_nodes(&proto_nodes, &context);

        let constant_int_42_matcher =
            || pat!(Node::ConstantLeaf { value: eq(&NodeValue::Int32(42)) });
        let constant_bool_true_matcher =
            || pat!(Node::ConstantLeaf { value: eq(&NodeValue::Bool(true)) });
        let nested_message_matcher = || {
            pat!(Node::MessageBuilder {
                descriptor: descriptor_eq(TestNestedMessage::descriptor()),
                field_assignments: unordered_elements_are![],
                ..
            })
        };
        assert_that!(
            create_result,
            ok((
                // nodes
                elements_are![
                    derefs_to(constant_bool_true_matcher()),
                    derefs_to(constant_int_42_matcher()),
                    derefs_to(nested_message_matcher()),
                    derefs_to(pat!(Node::MessageBuilder {
                        descriptor: descriptor_eq(TestMessage::descriptor()),
                        field_assignments: unordered_elements_are![
                            (eq("bool_field"), derefs_to(constant_bool_true_matcher())),
                            (eq("int_field"), derefs_to(constant_int_42_matcher())),
                            (eq("float_field"), derefs_to(constant_int_42_matcher())),
                            (eq("message_field"), derefs_to(nested_message_matcher())),
                            (eq("any_field"), derefs_to(nested_message_matcher())),
                        ],
                        ..
                    }))
                ],
                // node types
                elements_are![
                    some(eq(&NodeValueType::Bool)),
                    some(eq(&NodeValueType::Int)),
                    some(pat!(NodeValueType::Message {
                        descriptor: some(descriptor_eq(TestNestedMessage::descriptor())),
                    })),
                    some(pat!(NodeValueType::Message {
                        descriptor: some(descriptor_eq(TestMessage::descriptor())),
                    })),
                ]
            ))
        );
    }

    #[test]
    fn create_nodes_message_builder_node_flag_disabled_fails() {
        sdv_telemetry_flags::set_message_builder_node_enabled2(false);

        let proto_nodes =
            vec![message_builder_proto(Some("google.sdv.telemetry.test.TestMessage"), vec![])];

        let factory = NodeFactoryImpl::new();
        let context = make_create_context_with_fds(&EMPTY_FDS);
        let result = factory.create_nodes(&proto_nodes, &context);

        assert_that!(
            result,
            err(pat!(NodeError { err: pat!(NodeEvaluationError::NodeTypeNotSupported), .. }))
        );
    }

    parameterized_test!(
        #[test]
        create_nodes_message_builder_node_field_assignment_fails,

        |child_node_proto: NodeProto, field_name: &str, index: Option<u32>, matcher| {
            sdv_telemetry_flags::set_message_builder_node_enabled2(true);

            let proto_nodes = vec![
                child_node_proto,
                message_builder_proto(
                    Some("google.sdv.telemetry.test.TestMessage"),
                    vec![field_assignment_proto(Some(field_name), index)],
                ),
            ];

            let factory = NodeFactoryImpl::new();
            let create_context = make_create_context_with_fds(&TEST_FDS);
            let create_result = factory.create_nodes(&proto_nodes, &create_context);
            assert_that!(create_result, matcher);
        },

        field_name_not_set: (
            constant_proto(NodeValueProto::Int32Value(42)),
            "",
            Some(0),
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::MessageBuilderNodeFieldNameNotSet),
                ..
            })),
        ),
        expression_node_index_not_set: (
            constant_proto(NodeValueProto::Int32Value(42)),
            "int_field",
            None,
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::MessageBuilderNodeExpressionNodeNotSet { field_name: "int_field" }),
                ..
            })),
        ),
        expression_node_index_out_of_bounds: (
            constant_proto(NodeValueProto::Int32Value(42)),
            "int_field",
            Some(999),
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::IndexOutOfBound { n: eq(&2) }),
                ..
            })),
        ),
        primitive_type_mismatch: (
            constant_proto(NodeValueProto::BoolValue(true)),
            "int_field",
            Some(0),
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::MessageBuilderNodeFieldAssignmentTypeMismatch {
                    field_name: eq("int_field"),
                    expected: pat!(NodeValueType::Int),
                    actual: pat!(NodeValueType::Bool),
                }),
                ..
            })),
        ),
        wrong_message_type_mismatch: (
            message_builder_proto(Some("google.sdv.telemetry.test.TestMessage"), vec![]),
            "message_field",
            Some(0),
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::MessageBuilderNodeFieldAssignmentTypeMismatch {
                    field_name: eq("message_field"),
                    expected: pat!(NodeValueType::Message { .. }),
                    actual: pat!(NodeValueType::Message { .. }),
                }),
                ..
            })),
        ),
        field_not_found: (
            constant_proto(NodeValueProto::Int32Value(42)),
            "non_existent_field",
            Some(0),
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::FieldNotFound {
                    field_name: eq("non_existent_field"),
                    message_name: eq("TestMessage"),
                }),
                ..
            })),
        ),
    );

    parameterized_test!(
        #[test]
        create_nodes_message_builder_node_invalid_proto_fails,

        |message_type: Option<&str>, field_assignments: Vec<FieldAssignmentProto>, matcher| {
            sdv_telemetry_flags::set_message_builder_node_enabled2(true);

            let proto_nodes = vec![message_builder_proto(message_type, field_assignments)];

            let factory = NodeFactoryImpl::new();
            let create_context = make_create_context_with_fds(&TEST_FDS);
            let create_result = factory.create_nodes(&proto_nodes, &create_context);
            assert_that!(create_result, matcher);
        },

        message_type_not_set: (
            None,
            vec![],
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::MessageBuilderNodeMessageTypeNotSet),
                ..
            })),
        ),
        message_type_empty_string: (
            Some(""),
            vec![],
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::MessageBuilderNodeMessageTypeNotSet),
                ..
            })),
        ),
        descriptor_not_found: (
            Some("google.sdv.telemetry.test.SomeMissingMessage"),
            vec![],
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::MessageBuilderNodeDescriptorNotFound {
                    message_type: eq("google.sdv.telemetry.test.SomeMissingMessage"),
                }),
                ..
            })),
        ),
        field_node_not_set: (
            Some("google.sdv.telemetry.test.TestMessage"),
            vec![field_assignment_proto(Some("int_field"), None)],
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::MessageBuilderNodeExpressionNodeNotSet { field_name: "int_field" }),
                ..
            })),
        ),
        field_node_index_out_of_bounds: (
            Some("google.sdv.telemetry.test.TestMessage"),
            vec![field_assignment_proto(Some("int_field"), Some(1))],
            err(pat!(NodeError {
                err: pat!(NodeEvaluationError::IndexOutOfBound { n: eq(&1) }),
                ..
            })),
        ),
    );

    #[test]
    fn validate_nodes_message_builder_node_unknown_child_type_success() {
        sdv_telemetry_flags::set_message_builder_node_enabled2(true);

        let proto_nodes = vec![
            NodeProto {
                node_type: Some(NodeTypeProto::FieldLeafNode(FieldLeafNode {
                    source_name: "unknown_publisher".to_owned(),
                    field_names: vec!["some_field".to_owned()],
                    ..Default::default()
                })),
                ..Default::default()
            },
            message_builder_proto(
                Some("google.sdv.telemetry.test.TestMessage"),
                vec![field_assignment_proto(Some("int_field"), Some(0))],
            ),
        ];

        let factory = NodeFactoryImpl::new();
        let validate_context = make_validate_context_with_fds(&TEST_FDS);
        let result = factory.validate(&proto_nodes, &validate_context);
        assert_that!(
            result,
            ok(elements_are![
                none(),
                some(pat!(NodeValueType::Message {
                    descriptor: some(descriptor_eq(TestMessage::descriptor())),
                }))
            ])
        );
    }

    #[test]
    fn create_nodes_message_builder_node_unknown_child_type_success() {
        sdv_telemetry_flags::set_message_builder_node_enabled2(true);

        let proto_nodes = vec![
            NodeProto {
                node_type: Some(NodeTypeProto::FieldLeafNode(FieldLeafNode {
                    source_name: "unknown_publisher".to_owned(),
                    field_names: vec!["some_field".to_owned()],
                    ..Default::default()
                })),
                ..Default::default()
            },
            message_builder_proto(
                Some("google.sdv.telemetry.test.TestMessage"),
                vec![field_assignment_proto(Some("int_field"), Some(0))],
            ),
        ];

        let field_leaf_matcher = || {
            pat!(Node::FieldLeaf {
                source: pat!(MessageSource::Publisher {
                    publisher_name: eq("unknown_publisher"),
                    ..
                }),
                fields: elements_are![eq("some_field")],
                ..
            })
        };

        let factory = NodeFactoryImpl::new();
        let create_context = make_create_context_with_fds(&TEST_FDS);
        let result = factory.create_nodes(&proto_nodes, &create_context);
        assert_that!(
            result,
            ok((
                elements_are![
                    derefs_to(field_leaf_matcher()),
                    derefs_to(pat!(Node::MessageBuilder {
                        descriptor: descriptor_eq(TestMessage::descriptor()),
                        field_assignments: unordered_elements_are![(
                            eq("int_field"),
                            derefs_to(field_leaf_matcher()),
                        )],
                        ..
                    }))
                ],
                elements_are![
                    none(),
                    some(pat!(NodeValueType::Message {
                        descriptor: some(descriptor_eq(TestMessage::descriptor())),
                    })),
                ]
            ))
        );
    }

    #[test]
    fn create_nodes_message_builder_node_duplicate_field_fails() {
        sdv_telemetry_flags::set_message_builder_node_enabled2(true);

        // Node 0: Constant Leaf (int 42)
        // Node 1: MessageBuilder for TestMessage assigning int_field -> Node 0, and int_field -> Node 0 again.
        let proto_nodes = vec![
            constant_proto(NodeValueProto::Int32Value(42)),
            message_builder_proto(
                Some("google.sdv.telemetry.test.TestMessage"),
                vec![
                    field_assignment_proto(Some("int_field"), Some(0)),
                    field_assignment_proto(Some("int_field"), Some(0)),
                ],
            ),
        ];

        let factory = NodeFactoryImpl::new();
        let validate_context = make_validate_context_with_fds(&TEST_FDS);
        let validate_result = factory.validate(&proto_nodes, &validate_context);
        assert_that!(
            validate_result,
            err(pat!(NodeError {
                index: eq(&1),
                err: pat!(NodeEvaluationError::MessageBuilderNodeDuplicateFieldAssignment {
                    field_name: eq("int_field"),
                }),
            }))
        );

        let create_context = make_create_context_with_fds(&TEST_FDS);
        let create_result = factory.create_nodes(&proto_nodes, &create_context);
        assert_that!(
            create_result,
            err(pat!(NodeError {
                index: eq(&1),
                err: pat!(NodeEvaluationError::MessageBuilderNodeDuplicateFieldAssignment {
                    field_name: eq("int_field"),
                }),
            }))
        );
    }

    #[test]
    fn create_nodes_field_leaf_with_expression_node_success() -> Result<(), NodeError> {
        set_array_subscript_enabled2(true);
        let node_factory = NodeFactoryImpl {};
        let context = make_create_context();

        // Node 0: FieldLeafNode returning the message itself (empty fields)
        let mut proto_node_0 = NodeProto::new();
        let field_leaf_0 = proto_node_0.mut_field_leaf_node();
        KNOWN_PUBLISHER_NAME.clone_into(&mut field_leaf_0.source_name);

        // Node 1: FieldLeafNode with expression_node_index pointing to Node 0,
        // selecting "int_field"
        let mut proto_node_1 = NodeProto::new();
        let field_leaf_1 = proto_node_1.mut_field_leaf_node();
        field_leaf_1.expression_node_index = Some(0);
        field_leaf_1.field_names = vec![INT_FIELD_NAME.to_string()];

        let all_proto_nodes = vec![proto_node_0, proto_node_1];

        // action
        let (nodes, node_types) = node_factory.create_nodes(&all_proto_nodes, &context)?;

        // assert
        assert_eq!(nodes.len(), 2);
        assert_eq!(node_types.len(), 2);

        // Assert Node 0 type is Message
        assert_matches!(node_types[0], Some(NodeValueType::Message { descriptor: Some(_) }));

        // Assert Node 1 type is Int (since int_field is int)
        assert_eq!(node_types[1], Some(NodeValueType::Int));

        // Assert Node 1 in Rust is FieldLeaf with expression_node pointing to Node 0
        let expr_node = match_unwrap!(
            nodes[1].as_ref(),
            Node::FieldLeaf { source: MessageSource::Expression(expr_node), fields }
                if fields.len() == 1 && fields[0] == INT_FIELD_NAME => expr_node
        );
        assert!(Arc::ptr_eq(expr_node, &nodes[0]));

        Ok(())
    }
}
