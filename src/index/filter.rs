//! Compiled, typed index-data filters for dataset queries.
//!
//! An [`IndexFilter`] is a typed predicate document over the fixed-length
//! per-entry custom index bytes. [`CompiledIndexFilter`] validates the document,
//! binds every field to a concrete width/endianness/value type, and lowers it to
//! an immutable short-circuit program that can be evaluated without allocating.

use std::collections::HashSet;
use std::sync::Arc;

use super::field::{read_bits, ByteOrder as Endian, FieldKind};
use crate::error::{Result, TmslError};

/// Maximum nesting depth of a filter document.
const MAX_DEPTH: usize = 32;
/// Maximum number of program nodes/conditions, counted before optimization.
const MAX_NODES: usize = 4096;
/// Maximum total number of membership elements and bit positions across a document.
const MAX_MEMBERSHIP: usize = 65536;
/// Sets at or below this size use a linear scan; larger sets use binary search.
const BINARY_SEARCH_THRESHOLD: usize = 16;

/// A typed filter document: ordered key/value pairs treated as an AND.
///
/// The representation preserves insertion order and can represent duplicate
/// keys; the compiler rejects duplicates in every visited object.
pub type IndexFilter = Vec<(String, IndexFilterValue)>;

/// A typed value inside an [`IndexFilter`].
#[derive(Clone, Debug, PartialEq)]
pub enum IndexFilterValue {
    /// A nested object (query object or field operator object).
    Object(IndexFilter),
    /// An array value, used by membership, bitwise, and logical operators.
    Array(Vec<IndexFilterValue>),
    /// A signed integer literal.
    I64(i64),
    /// An unsigned integer literal.
    U64(u64),
    /// A floating point literal.
    F64(f64),
}

/// An immutable, cloneable, compiled index filter.
///
/// The compiled program is shared through an [`Arc`]; cloning is cheap and does
/// not revalidate the document. Create one with `DataSet::compile_index_filter`.
#[derive(Clone)]
pub struct CompiledIndexFilter {
    program: Arc<FilterProgram>,
}

impl CompiledIndexFilter {
    /// Compile and bind a document against an index-data width.
    pub(crate) fn compile(filter: &IndexFilter, index_data_size: u32) -> Result<Self> {
        let mut compiler = Compiler {
            index_data_size,
            node_count: 0,
            membership_count: 0,
        };
        let expr = compiler.compile_query_object(filter, 1, "")?;
        let optimized = optimize(expr);
        let mut nodes = Vec::new();
        let mut child_refs = Vec::new();
        let root = serialize(optimized, &mut nodes, &mut child_refs);
        let program = FilterProgram {
            index_data_size,
            nodes: nodes.into_boxed_slice(),
            child_refs: child_refs.into_boxed_slice(),
            root,
        };
        Ok(Self {
            program: Arc::new(program),
        })
    }

    /// Verify that this filter was compiled for the given index-data width.
    pub(crate) fn validate_size(&self, index_data_size: u32) -> Result<()> {
        if self.program.index_data_size == index_data_size {
            Ok(())
        } else {
            Err(TmslError::InvalidData(format!(
                "compiled index filter width {} does not match dataset index_data_size {}",
                self.program.index_data_size, index_data_size
            )))
        }
    }

    /// Evaluate the filter against one candidate's timestamp and custom index bytes.
    ///
    /// The slice should be exactly `index_data_size` long; a shorter slice can
    /// never satisfy a compiled field predicate. Timestamp predicates use the
    /// supplied timestamp directly, so no extra index lookup is needed.
    pub(crate) fn matches(&self, timestamp: i64, bytes: &[u8]) -> bool {
        if bytes.len() < self.program.index_data_size as usize {
            return false;
        }
        self.program.eval(self.program.root, timestamp, bytes)
    }
}

// ── Compiled program ────────────────────────────────────────────────────────

struct FilterProgram {
    index_data_size: u32,
    nodes: Box<[Node]>,
    child_refs: Box<[u32]>,
    root: u32,
}

impl FilterProgram {
    fn eval(&self, index: u32, timestamp: i64, bytes: &[u8]) -> bool {
        match &self.nodes[index as usize] {
            Node::AlwaysTrue => true,
            Node::All {
                children_start,
                children_len,
            } => {
                let start = *children_start as usize;
                let end = start + *children_len as usize;
                self.child_refs[start..end]
                    .iter()
                    .all(|&child| self.eval(child, timestamp, bytes))
            }
            Node::Any {
                children_start,
                children_len,
            } => {
                let start = *children_start as usize;
                let end = start + *children_len as usize;
                self.child_refs[start..end]
                    .iter()
                    .any(|&child| self.eval(child, timestamp, bytes))
            }
            Node::Not(child) => !self.eval(*child, timestamp, bytes),
            Node::Field(predicate) => predicate.matches(timestamp, bytes),
        }
    }
}

enum Node {
    AlwaysTrue,
    All {
        children_start: u32,
        children_len: u32,
    },
    Any {
        children_start: u32,
        children_len: u32,
    },
    Not(u32),
    Field(FieldPredicate),
}

// ── Intermediate expression tree ────────────────────────────────────────────

enum Expr {
    AlwaysTrue,
    All(Vec<Expr>),
    Any(Vec<Expr>),
    Not(Box<Expr>),
    Field(FieldPredicate),
}

/// Flatten same-kind logical nodes and elide single-child / neutral nodes.
fn optimize(expr: Expr) -> Expr {
    match expr {
        Expr::All(children) => {
            let mut flat = Vec::new();
            for child in children {
                match optimize(child) {
                    Expr::All(inner) => flat.extend(inner),
                    Expr::AlwaysTrue => {}
                    other => flat.push(other),
                }
            }
            match flat.len() {
                0 => Expr::AlwaysTrue,
                1 => flat.remove(0),
                _ => Expr::All(flat),
            }
        }
        Expr::Any(children) => {
            let mut flat = Vec::new();
            let mut tautology = false;
            for child in children {
                match optimize(child) {
                    Expr::Any(inner) => flat.extend(inner),
                    Expr::AlwaysTrue => tautology = true,
                    other => flat.push(other),
                }
            }
            if tautology {
                Expr::AlwaysTrue
            } else {
                match flat.len() {
                    0 => Expr::Any(flat),
                    1 => flat.remove(0),
                    _ => Expr::Any(flat),
                }
            }
        }
        Expr::Not(inner) => match optimize(*inner) {
            Expr::Not(child) => *child,
            other => Expr::Not(Box::new(other)),
        },
        other => other,
    }
}

/// Emit a post-order contiguous program, returning the root node index.
fn serialize(expr: Expr, nodes: &mut Vec<Node>, child_refs: &mut Vec<u32>) -> u32 {
    match expr {
        Expr::AlwaysTrue => {
            let index = nodes.len() as u32;
            nodes.push(Node::AlwaysTrue);
            index
        }
        Expr::Field(predicate) => {
            let index = nodes.len() as u32;
            nodes.push(Node::Field(predicate));
            index
        }
        Expr::Not(child) => {
            let child_index = serialize(*child, nodes, child_refs);
            let index = nodes.len() as u32;
            nodes.push(Node::Not(child_index));
            index
        }
        Expr::All(children) => {
            let roots: Vec<u32> = children
                .into_iter()
                .map(|child| serialize(child, nodes, child_refs))
                .collect();
            let children_start = child_refs.len() as u32;
            let children_len = roots.len() as u32;
            child_refs.extend_from_slice(&roots);
            let index = nodes.len() as u32;
            nodes.push(Node::All {
                children_start,
                children_len,
            });
            index
        }
        Expr::Any(children) => {
            let roots: Vec<u32> = children
                .into_iter()
                .map(|child| serialize(child, nodes, child_refs))
                .collect();
            let children_start = child_refs.len() as u32;
            let children_len = roots.len() as u32;
            child_refs.extend_from_slice(&roots);
            let index = nodes.len() as u32;
            nodes.push(Node::Any {
                children_start,
                children_len,
            });
            index
        }
    }
}

// ── Field predicates ────────────────────────────────────────────────────────

#[derive(Clone, Copy)]
enum FieldSource {
    Bytes { offset: u32, endian: Endian },
    Timestamp { modulus: i64 },
}

#[derive(Clone, Copy)]
struct FieldSpec {
    source: FieldSource,
    kind: FieldKind,
}

enum FieldPredicate {
    Int {
        source: FieldSource,
        signed: bool,
        width: u8,
        checks: Box<[IntCheck]>,
    },
    Float {
        offset: u32,
        endian: Endian,
        width: u8,
        checks: Box<[FloatCheck]>,
    },
}

impl FieldPredicate {
    fn matches(&self, timestamp: i64, bytes: &[u8]) -> bool {
        match self {
            FieldPredicate::Int {
                source,
                signed,
                width,
                checks,
            } => {
                let value: i128 = match source {
                    FieldSource::Bytes { offset, endian } => {
                        let raw = match read_bits(bytes, *offset, *width as usize, *endian) {
                            Some(raw) => raw,
                            None => return false,
                        };
                        let bits = *width as u32 * 8;
                        if *signed {
                            let shift = 64 - bits;
                            ((raw << shift) as i64 >> shift) as i128
                        } else {
                            raw as i128
                        }
                    }
                    FieldSource::Timestamp { modulus } => timestamp.rem_euclid(*modulus) as i128,
                };
                checks.iter().all(|check| check.matches(value))
            }
            FieldPredicate::Float {
                offset,
                endian,
                width,
                checks,
            } => {
                let raw = match read_bits(bytes, *offset, *width as usize, *endian) {
                    Some(raw) => raw,
                    None => return false,
                };
                let value = if *width == 4 {
                    f32::from_bits(raw as u32) as f64
                } else {
                    f64::from_bits(raw)
                };
                checks.iter().all(|check| check.matches(value))
            }
        }
    }
}

enum IntCheck {
    Eq(i128),
    Ne(i128),
    Gt(i128),
    Gte(i128),
    Lt(i128),
    Lte(i128),
    In(IntSet),
    Nin(IntSet),
    Bits(BitOp, u64),
}

enum BitOp {
    AllClear,
    AllSet,
    AnyClear,
    AnySet,
}

impl IntCheck {
    fn matches(&self, value: i128) -> bool {
        match self {
            IntCheck::Eq(c) => value == *c,
            IntCheck::Ne(c) => value != *c,
            IntCheck::Gt(c) => value > *c,
            IntCheck::Gte(c) => value >= *c,
            IntCheck::Lt(c) => value < *c,
            IntCheck::Lte(c) => value <= *c,
            IntCheck::In(set) => set.contains(value),
            IntCheck::Nin(set) => !set.contains(value),
            IntCheck::Bits(op, mask) => {
                let selected = (value as u64) & mask;
                match op {
                    BitOp::AllClear => selected == 0,
                    BitOp::AllSet => selected == *mask,
                    BitOp::AnyClear => selected != *mask,
                    BitOp::AnySet => selected != 0,
                }
            }
        }
    }
}

enum FloatCheck {
    Eq(f64),
    Ne(f64),
    Gt(f64),
    Gte(f64),
    Lt(f64),
    Lte(f64),
    In(FloatSet),
    Nin(FloatSet),
}

impl FloatCheck {
    fn matches(&self, value: f64) -> bool {
        match self {
            FloatCheck::Eq(c) => value == *c,
            FloatCheck::Ne(c) => value != *c,
            FloatCheck::Gt(c) => value > *c,
            FloatCheck::Gte(c) => value >= *c,
            FloatCheck::Lt(c) => value < *c,
            FloatCheck::Lte(c) => value <= *c,
            FloatCheck::In(set) => set.contains(value),
            FloatCheck::Nin(set) => !set.contains(value),
        }
    }
}

struct IntSet {
    values: Box<[i128]>,
}

impl IntSet {
    fn new(mut values: Vec<i128>) -> Self {
        values.sort_unstable();
        values.dedup();
        Self {
            values: values.into_boxed_slice(),
        }
    }

    fn contains(&self, value: i128) -> bool {
        if self.values.len() <= BINARY_SEARCH_THRESHOLD {
            self.values.contains(&value)
        } else {
            self.values.binary_search(&value).is_ok()
        }
    }
}

struct FloatSet {
    values: Box<[f64]>,
}

impl FloatSet {
    fn new(mut values: Vec<f64>) -> Self {
        values.retain(|value| value.is_finite());
        values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let mut deduped: Vec<f64> = Vec::with_capacity(values.len());
        for value in values {
            if deduped.last().is_none_or(|last| *last != value) {
                deduped.push(value);
            }
        }
        Self {
            values: deduped.into_boxed_slice(),
        }
    }

    fn contains(&self, value: f64) -> bool {
        if value.is_nan() {
            return false;
        }
        if self.values.len() <= BINARY_SEARCH_THRESHOLD {
            self.values.contains(&value)
        } else {
            self.values
                .binary_search_by(|probe| {
                    probe
                        .partial_cmp(&value)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .is_ok()
        }
    }
}

// ── Compiler ────────────────────────────────────────────────────────────────

struct Compiler {
    index_data_size: u32,
    node_count: usize,
    membership_count: usize,
}

impl Compiler {
    fn bump_node(&mut self, path: &str) -> Result<()> {
        self.node_count += 1;
        if self.node_count > MAX_NODES {
            return Err(invalid(path, format!("node limit {MAX_NODES} exceeded")));
        }
        Ok(())
    }

    fn add_membership(&mut self, count: usize, path: &str) -> Result<()> {
        let next = self
            .membership_count
            .checked_add(count)
            .ok_or_else(|| invalid(path, "membership element count overflow"))?;
        if next > MAX_MEMBERSHIP {
            return Err(invalid(
                path,
                format!("membership element limit {MAX_MEMBERSHIP} exceeded"),
            ));
        }
        self.membership_count = next;
        Ok(())
    }

    fn make_all(&mut self, children: Vec<Expr>, path: &str) -> Result<Expr> {
        self.bump_node(path)?;
        Ok(Expr::All(children))
    }

    fn make_any(&mut self, children: Vec<Expr>, path: &str) -> Result<Expr> {
        self.bump_node(path)?;
        Ok(Expr::Any(children))
    }

    fn make_not(&mut self, inner: Expr, path: &str) -> Result<Expr> {
        self.bump_node(path)?;
        Ok(Expr::Not(Box::new(inner)))
    }

    fn combine_and(&mut self, mut parts: Vec<Expr>, path: &str) -> Result<Expr> {
        match parts.len() {
            0 => {
                self.bump_node(path)?;
                Ok(Expr::AlwaysTrue)
            }
            1 => Ok(parts.remove(0)),
            _ => self.make_all(parts, path),
        }
    }

    fn compile_query_object(
        &mut self,
        filter: &IndexFilter,
        depth: usize,
        path: &str,
    ) -> Result<Expr> {
        if depth > MAX_DEPTH {
            return Err(invalid(path, format!("max depth {MAX_DEPTH} exceeded")));
        }
        check_duplicate_keys(filter, path)?;

        let mut parts = Vec::new();
        for (key, value) in filter {
            if let Some(operator) = key.strip_prefix('$') {
                let operator_path = join_path(path, key);
                match operator {
                    "and" | "or" | "nor" => {
                        let items = match value {
                            IndexFilterValue::Array(items) => items,
                            _ => {
                                return Err(invalid(
                                    &operator_path,
                                    "requires an array of query objects",
                                ))
                            }
                        };
                        if items.is_empty() {
                            return Err(invalid(&operator_path, "must be a non-empty array"));
                        }
                        let mut children = Vec::with_capacity(items.len());
                        for (index, item) in items.iter().enumerate() {
                            let child_path = format!("{operator_path}[{index}]");
                            let object = match item {
                                IndexFilterValue::Object(object) => object,
                                _ => return Err(invalid(&child_path, "must be a query object")),
                            };
                            children.push(self.compile_query_object(
                                object,
                                depth + 1,
                                &child_path,
                            )?);
                        }
                        let expr = match operator {
                            "and" => self.make_all(children, &operator_path)?,
                            "or" => self.make_any(children, &operator_path)?,
                            _ => {
                                let any = self.make_any(children, &operator_path)?;
                                self.make_not(any, &operator_path)?
                            }
                        };
                        parts.push(expr);
                    }
                    "not" => {
                        let object = match value {
                            IndexFilterValue::Object(object) => object,
                            _ => return Err(invalid(&operator_path, "requires a query object")),
                        };
                        let inner = self.compile_query_object(object, depth + 1, &operator_path)?;
                        parts.push(self.make_not(inner, &operator_path)?);
                    }
                    _ => {
                        return Err(invalid(
                            &operator_path,
                            format!("unknown query operator '{key}'"),
                        ))
                    }
                }
            } else {
                parts.push(self.compile_field(key, value, depth, path)?);
            }
        }

        self.combine_and(parts, path)
    }

    fn compile_field(
        &mut self,
        key: &str,
        value: &IndexFilterValue,
        depth: usize,
        parent_path: &str,
    ) -> Result<Expr> {
        let field_path = join_path(parent_path, key);
        let spec = parse_field_key(key, self.index_data_size, &field_path)?;
        match value {
            IndexFilterValue::I64(_) | IndexFilterValue::U64(_) | IndexFilterValue::F64(_) => {
                let predicate = self.make_field_predicate(spec, value, &field_path)?;
                Ok(predicate)
            }
            IndexFilterValue::Object(operators) => {
                self.compile_field_ops(operators, spec, depth + 1, &field_path)
            }
            IndexFilterValue::Array(_) => Err(invalid(
                &field_path,
                "array field value is not allowed; use $in/$nin",
            )),
        }
    }

    fn make_field_predicate(
        &mut self,
        spec: FieldSpec,
        value: &IndexFilterValue,
        path: &str,
    ) -> Result<Expr> {
        let predicate = match spec.kind {
            FieldKind::Int { signed, width } => {
                let constant = convert_int(value, spec.kind, path)?;
                FieldPredicate::Int {
                    source: spec.source,
                    signed,
                    width,
                    checks: vec![IntCheck::Eq(constant)].into_boxed_slice(),
                }
            }
            FieldKind::Float { width } => {
                let constant = convert_float(value, spec.kind, path)?;
                let FieldSource::Bytes { offset, endian } = spec.source else {
                    return Err(invalid(path, "timestamp field cannot be floating point"));
                };
                FieldPredicate::Float {
                    offset,
                    endian,
                    width,
                    checks: vec![FloatCheck::Eq(constant)].into_boxed_slice(),
                }
            }
        };
        self.bump_node(path)?;
        Ok(Expr::Field(predicate))
    }

    fn compile_field_ops(
        &mut self,
        operators: &IndexFilter,
        spec: FieldSpec,
        depth: usize,
        field_path: &str,
    ) -> Result<Expr> {
        if depth > MAX_DEPTH {
            return Err(invalid(
                field_path,
                format!("max depth {MAX_DEPTH} exceeded"),
            ));
        }
        if operators.is_empty() {
            return Err(invalid(
                field_path,
                "field operator object must not be empty",
            ));
        }
        check_duplicate_keys(operators, field_path)?;

        let mut int_checks: Vec<IntCheck> = Vec::new();
        let mut float_checks: Vec<FloatCheck> = Vec::new();
        let mut logical: Vec<Expr> = Vec::new();

        for (operator, value) in operators {
            let operator_path = join_path(field_path, operator);
            match operator.as_str() {
                "$eq" | "$ne" | "$gt" | "$gte" | "$lt" | "$lte" => match spec.kind {
                    FieldKind::Int { .. } => {
                        let constant = convert_int(value, spec.kind, &operator_path)?;
                        int_checks.push(build_int_check(operator, constant));
                    }
                    FieldKind::Float { .. } => {
                        let constant = convert_float(value, spec.kind, &operator_path)?;
                        float_checks.push(build_float_check(operator, constant));
                    }
                },
                "$in" | "$nin" => {
                    let items = match value {
                        IndexFilterValue::Array(items) => items,
                        _ => return Err(invalid(&operator_path, "requires an array operand")),
                    };
                    self.add_membership(items.len(), &operator_path)?;
                    match spec.kind {
                        FieldKind::Int { .. } => {
                            let mut constants = Vec::with_capacity(items.len());
                            for (index, item) in items.iter().enumerate() {
                                constants.push(convert_int(
                                    item,
                                    spec.kind,
                                    &format!("{operator_path}[{index}]"),
                                )?);
                            }
                            let set = IntSet::new(constants);
                            int_checks.push(if operator == "$in" {
                                IntCheck::In(set)
                            } else {
                                IntCheck::Nin(set)
                            });
                        }
                        FieldKind::Float { .. } => {
                            let mut constants = Vec::with_capacity(items.len());
                            for (index, item) in items.iter().enumerate() {
                                constants.push(convert_float(
                                    item,
                                    spec.kind,
                                    &format!("{operator_path}[{index}]"),
                                )?);
                            }
                            let set = FloatSet::new(constants);
                            float_checks.push(if operator == "$in" {
                                FloatCheck::In(set)
                            } else {
                                FloatCheck::Nin(set)
                            });
                        }
                    }
                }
                "$not" => {
                    let nested = match value {
                        IndexFilterValue::Object(object) => object,
                        _ => {
                            return Err(invalid(&operator_path, "requires a field operator object"))
                        }
                    };
                    let inner = self.compile_field_ops(nested, spec, depth + 1, &operator_path)?;
                    logical.push(self.make_not(inner, &operator_path)?);
                }
                other => {
                    let op = match other {
                        "$bitsAllClear" => BitOp::AllClear,
                        "$bitsAllSet" => BitOp::AllSet,
                        "$bitsAnyClear" => BitOp::AnyClear,
                        "$bitsAnySet" => BitOp::AnySet,
                        _ => {
                            return Err(invalid(
                                &operator_path,
                                format!("unknown field operator '{other}'"),
                            ));
                        }
                    };
                    let mask = self.compile_bit_mask(value, spec.kind, &operator_path)?;
                    int_checks.push(IntCheck::Bits(op, mask));
                }
            }
        }

        let mut parts = Vec::new();
        match spec.kind {
            FieldKind::Int { signed, width } if !int_checks.is_empty() => {
                self.bump_node(field_path)?;
                parts.push(Expr::Field(FieldPredicate::Int {
                    source: spec.source,
                    signed,
                    width,
                    checks: int_checks.into_boxed_slice(),
                }));
            }
            FieldKind::Float { width } if !float_checks.is_empty() => {
                let FieldSource::Bytes { offset, endian } = spec.source else {
                    return Err(invalid(
                        field_path,
                        "timestamp field cannot be floating point",
                    ));
                };
                self.bump_node(field_path)?;
                parts.push(Expr::Field(FieldPredicate::Float {
                    offset,
                    endian,
                    width,
                    checks: float_checks.into_boxed_slice(),
                }));
            }
            _ => {}
        }
        parts.extend(logical);
        self.combine_and(parts, field_path)
    }

    fn compile_bit_mask(
        &mut self,
        value: &IndexFilterValue,
        kind: FieldKind,
        path: &str,
    ) -> Result<u64> {
        let FieldKind::Int {
            signed: false,
            width,
        } = kind
        else {
            return Err(invalid(
                path,
                "bitwise operator requires an unsigned integer field",
            ));
        };
        let IndexFilterValue::Array(positions) = value else {
            return Ok(convert_int(value, kind, path)? as u64);
        };

        self.add_membership(positions.len(), path)?;
        let bit_width = u64::from(width) * 8;
        let mut mask = 0;
        for (index, position) in positions.iter().enumerate() {
            let position = match position {
                IndexFilterValue::I64(bit) if *bit >= 0 => *bit as u64,
                IndexFilterValue::U64(bit) => *bit,
                _ => {
                    return Err(invalid(
                        &format!("{path}[{index}]"),
                        "bit position must be a nonnegative integer",
                    ));
                }
            };
            if position >= bit_width {
                return Err(invalid(
                    &format!("{path}[{index}]"),
                    format!("bit position {position} is out of range for a {bit_width}-bit field"),
                ));
            }
            mask |= 1u64 << position;
        }
        Ok(mask)
    }
}

fn build_int_check(operator: &str, constant: i128) -> IntCheck {
    match operator {
        "$eq" => IntCheck::Eq(constant),
        "$ne" => IntCheck::Ne(constant),
        "$gt" => IntCheck::Gt(constant),
        "$gte" => IntCheck::Gte(constant),
        "$lt" => IntCheck::Lt(constant),
        _ => IntCheck::Lte(constant),
    }
}

fn build_float_check(operator: &str, constant: f64) -> FloatCheck {
    match operator {
        "$eq" => FloatCheck::Eq(constant),
        "$ne" => FloatCheck::Ne(constant),
        "$gt" => FloatCheck::Gt(constant),
        "$gte" => FloatCheck::Gte(constant),
        "$lt" => FloatCheck::Lt(constant),
        _ => FloatCheck::Lte(constant),
    }
}

fn check_duplicate_keys(filter: &IndexFilter, path: &str) -> Result<()> {
    let mut seen = HashSet::with_capacity(filter.len());
    for (key, _) in filter {
        if !seen.insert(key.as_str()) {
            return Err(invalid(path, format!("duplicate key '{key}'")));
        }
    }
    Ok(())
}

fn parse_field_key(key: &str, index_data_size: u32, path: &str) -> Result<FieldSpec> {
    let bytes = key.as_bytes();
    let (prefixed_endian, rest) = match bytes.first() {
        Some(b'<') => (Some(Endian::Little), &bytes[1..]),
        Some(b'>') => (Some(Endian::Big), &bytes[1..]),
        _ => (None, bytes),
    };
    let type_code = match rest.first() {
        Some(code) => *code,
        None => return Err(invalid(path, "field key is missing a type code")),
    };

    if type_code == b'T' {
        if prefixed_endian.is_some() {
            return Err(invalid(
                path,
                "timestamp field does not accept a byte-order prefix",
            ));
        }
        let digits = &rest[1..];
        let modulus = parse_decimal_digits(digits, path, "timestamp modulus")?;
        let modulus: i64 = modulus
            .parse()
            .map_err(|_| invalid(path, "timestamp modulus is out of range"))?;
        if modulus < 1 {
            return Err(invalid(path, "timestamp modulus must be at least 1"));
        }
        return Ok(FieldSpec {
            source: FieldSource::Timestamp { modulus },
            kind: FieldKind::Int {
                signed: true,
                width: 8,
            },
        });
    }

    let endian = prefixed_endian.unwrap_or(Endian::Big);
    let kind = FieldKind::from_code(type_code).ok_or_else(|| {
        invalid(
            path,
            format!("unknown field type code '{}'", type_code as char),
        )
    })?;
    let digits = &rest[1..];
    let offset_text = parse_decimal_digits(digits, path, "field offset")?;
    let offset: u32 = offset_text
        .parse()
        .map_err(|_| invalid(path, "field offset is out of range"))?;
    let width = kind.width();
    let end = offset as u64 + width as u64;
    if end > index_data_size as u64 {
        return Err(invalid(
            path,
            format!("field range [{offset}, {end}) exceeds index_data_size {index_data_size}"),
        ));
    }
    Ok(FieldSpec {
        source: FieldSource::Bytes { offset, endian },
        kind,
    })
}

/// Validate ASCII decimal digits before parsing so malformed non-ASCII keys
/// cannot panic on a UTF-8 slice boundary.
fn parse_decimal_digits<'a>(digits: &'a [u8], path: &str, label: &str) -> Result<&'a str> {
    if digits.is_empty() || !digits.iter().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid(
            path,
            format!("{label} requires one or more decimal digits"),
        ));
    }
    std::str::from_utf8(digits).map_err(|_| invalid(path, format!("{label} is not valid ASCII")))
}

fn convert_int(value: &IndexFilterValue, kind: FieldKind, path: &str) -> Result<i128> {
    let raw = match value {
        IndexFilterValue::I64(value) => *value as i128,
        IndexFilterValue::U64(value) => *value as i128,
        _ => return Err(invalid(path, "integer field requires an integer operand")),
    };
    let FieldKind::Int { signed, width } = kind else {
        return Err(invalid(path, "internal integer field mismatch"));
    };
    let bits = width as u32 * 8;
    let (min, max) = if signed {
        let half = 1i128 << (bits - 1);
        (-half, half - 1)
    } else {
        (0, (1i128 << bits) - 1)
    };
    if raw < min || raw > max {
        return Err(invalid(
            path,
            format!("integer constant {raw} is out of range for the bound field"),
        ));
    }
    Ok(raw)
}

fn convert_float(value: &IndexFilterValue, kind: FieldKind, path: &str) -> Result<f64> {
    let FieldKind::Float { width } = kind else {
        return Err(invalid(path, "internal float field mismatch"));
    };
    let raw = match value {
        IndexFilterValue::F64(value) => {
            if !value.is_finite() {
                return Err(invalid(path, "float constant must be finite"));
            }
            *value
        }
        IndexFilterValue::I64(value) => *value as f64,
        IndexFilterValue::U64(value) => *value as f64,
        _ => return Err(invalid(path, "float field requires a numeric operand")),
    };
    if width == 4 {
        let narrowed = raw as f32;
        if !narrowed.is_finite() {
            return Err(invalid(
                path,
                "float constant overflows the bound f32 field",
            ));
        }
        Ok(narrowed as f64)
    } else {
        Ok(raw)
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn join_path(parent: &str, key: &str) -> String {
    if parent.is_empty() {
        key.to_string()
    } else {
        format!("{parent}.{key}")
    }
}

fn invalid(path: &str, message: impl Into<String>) -> TmslError {
    let message = message.into();
    if path.is_empty() {
        TmslError::InvalidData(message)
    } else {
        TmslError::InvalidData(format!("{path}: {message}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Test helpers ────────────────────────────────────────────────────────

    fn f(entries: Vec<(&str, IndexFilterValue)>) -> IndexFilter {
        entries
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect()
    }

    fn obj(entries: Vec<(&str, IndexFilterValue)>) -> IndexFilterValue {
        IndexFilterValue::Object(f(entries))
    }

    fn arr(values: Vec<IndexFilterValue>) -> IndexFilterValue {
        IndexFilterValue::Array(values)
    }

    fn i(value: i64) -> IndexFilterValue {
        IndexFilterValue::I64(value)
    }

    fn u(value: u64) -> IndexFilterValue {
        IndexFilterValue::U64(value)
    }

    fn fl(value: f64) -> IndexFilterValue {
        IndexFilterValue::F64(value)
    }

    fn compile(filter: &IndexFilter, size: u32) -> Result<CompiledIndexFilter> {
        CompiledIndexFilter::compile(filter, size)
    }

    fn matches(entries: Vec<(&str, IndexFilterValue)>, size: u32, bytes: &[u8]) -> bool {
        matches_at(0, entries, size, bytes)
    }

    fn matches_at(
        timestamp: i64,
        entries: Vec<(&str, IndexFilterValue)>,
        size: u32,
        bytes: &[u8],
    ) -> bool {
        compile(&f(entries), size)
            .unwrap()
            .matches(timestamp, bytes)
    }

    fn expect_error(entries: Vec<(&str, IndexFilterValue)>, size: u32) -> String {
        match compile(&f(entries), size) {
            Ok(_) => panic!("expected compile error"),
            Err(error) => error.to_string(),
        }
    }

    fn put(bytes: &mut [u8], offset: usize, width: usize, endian: Endian, raw: u64) {
        for index in 0..width {
            let shift = match endian {
                Endian::Little => 8 * index,
                Endian::Big => 8 * (width - 1 - index),
            };
            bytes[offset + index] = ((raw >> shift) & 0xFF) as u8;
        }
    }

    // ── Foundations ─────────────────────────────────────────────────────────

    #[test]
    fn empty_filter_matches_everything() {
        let filter = compile(&IndexFilter::new(), 0).unwrap();
        assert!(filter.matches(0, &[]));
        let filter = compile(&IndexFilter::new(), 4).unwrap();
        assert!(filter.matches(0, &[0, 0, 0, 0]));
    }

    #[test]
    fn zero_size_dataset_cannot_reference_a_field() {
        assert!(compile(&IndexFilter::new(), 0).is_ok());
        let message = expect_error(vec![("<I0", i(0))], 0);
        assert!(message.contains("index_data_size"), "{message}");
    }

    #[test]
    fn validates_size_after_compilation() {
        let filter = compile(&f(vec![("<I0", i(0))]), 4).unwrap();
        assert!(filter.validate_size(4).is_ok());
        assert!(filter.validate_size(8).is_err());
    }

    #[test]
    fn short_slices_never_match_field_predicates() {
        let filter = compile(&f(vec![("<I0", i(0))]), 4).unwrap();
        assert!(!filter.matches(0, &[]));
        assert!(!filter.matches(0, &[0, 0]));
        assert!(filter.matches(0, &[0, 0, 0, 0]));
    }

    // ── Field decoding ──────────────────────────────────────────────────────

    #[test]
    fn decodes_every_integer_width_endian_and_signedness() {
        let cases: &[(u8, usize, bool)] = &[
            (b'b', 1, true),
            (b'B', 1, false),
            (b'h', 2, true),
            (b'H', 2, false),
            (b'i', 4, true),
            (b'l', 4, true),
            (b'I', 4, false),
            (b'L', 4, false),
            (b'q', 8, true),
            (b'Q', 8, false),
        ];
        for &(code, width, signed) in cases {
            for endian in [Endian::Little, Endian::Big] {
                let marker = if endian == Endian::Little { '<' } else { '>' };
                let key = format!("{marker}{}0", code as char);
                let (raw, expected) = if signed {
                    ((-5i64) as u64, -5)
                } else {
                    (5u64, 5)
                };
                let mut bytes = vec![0u8; width];
                put(&mut bytes, 0, width, endian, raw);
                let filter = f(vec![(key.as_str(), i(expected))]);
                let compiled = compile(&filter, width as u32).unwrap();
                assert!(
                    compiled.matches(0, &bytes),
                    "code {} width {} {:?}",
                    code as char,
                    width,
                    endian
                );
            }
        }
    }

    #[test]
    fn decodes_float_widths_and_endianness() {
        for endian in [Endian::Little, Endian::Big] {
            let marker = if endian == Endian::Little { '<' } else { '>' };

            let mut bytes = vec![0u8; 4];
            put(&mut bytes, 0, 4, endian, 1.5f32.to_bits() as u64);
            let filter = f(vec![(format!("{marker}f0").as_str(), fl(1.5))]);
            assert!(compile(&filter, 4).unwrap().matches(0, &bytes));

            let mut bytes = vec![0u8; 8];
            put(&mut bytes, 0, 8, endian, 1.5f64.to_bits());
            let filter = f(vec![(format!("{marker}d0").as_str(), fl(1.5))]);
            assert!(compile(&filter, 8).unwrap().matches(0, &bytes));
        }
    }

    #[test]
    fn supports_unaligned_and_overlapping_offsets() {
        let mut bytes = vec![0u8; 16];
        put(&mut bytes, 3, 4, Endian::Little, 0x0102_0304);
        // Smallest field is a single byte.
        put(&mut bytes, 7, 2, Endian::Big, 0xABCD);
        let filter = f(vec![("<I3", i(0x0102_0304)), (">H7", i(0xABCD))]);
        assert!(compile(&filter, 16).unwrap().matches(0, &bytes));
    }

    #[test]
    fn custom_fields_default_to_big_endian() {
        let bytes = [0u8, 2u8];
        assert!(matches(vec![("H0", i(2))], 2, &bytes));
        assert!(matches(vec![(">H0", i(2))], 2, &bytes));
        assert!(!matches(vec![("<H0", i(2))], 2, &bytes));
    }

    #[test]
    fn bitwise_operators_match_the_selected_bits() {
        for (op, expected, zero_mask) in [
            ("$bitsAllClear", [true, false, false], true),
            ("$bitsAllSet", [false, false, true], true),
            ("$bitsAnyClear", [true, true, false], false),
            ("$bitsAnySet", [false, true, true], false),
        ] {
            for operand in [i(9), u(9), arr(vec![i(0), u(3), i(0)])] {
                let filter = compile(&f(vec![("B0", obj(vec![(op, operand)]))]), 1).unwrap();
                for (value, expected) in [0, 1, 9].into_iter().zip(expected) {
                    assert_eq!(filter.matches(0, &[value]), expected, "{op} on {value}");
                }
                assert!(!filter.matches(0, &[]));
            }
            for operand in [u(0), arr(vec![])] {
                assert_eq!(
                    matches(vec![("B0", obj(vec![(op, operand)]))], 1, &[255]),
                    zero_mask,
                    "{op} with no selected bits"
                );
            }
        }
    }

    #[test]
    fn bitwise_respects_unsigned_width_and_numeric_byte_order() {
        for (key, bytes, position) in [
            ("B0", &[0x80][..], 7),
            ("<H0", &[0, 0x80][..], 15),
            ("I0", &[0x80, 0, 0, 0][..], 31),
            (">L0", &[0x80, 0, 0, 0][..], 31),
            ("Q0", &[0x80, 0, 0, 0, 0, 0, 0, 0][..], 63),
        ] {
            assert!(matches(
                vec![(key, obj(vec![("$bitsAllSet", arr(vec![u(position)]))]))],
                bytes.len() as u32,
                bytes
            ));
        }
        let bit_15 = obj(vec![("$bitsAnySet", u(0x8000))]);
        assert!(matches(vec![("H0", bit_15.clone())], 2, &[0x80, 0]));
        assert!(!matches(vec![("<H0", bit_15)], 2, &[0x80, 0]));
        assert!(matches(
            vec![("Q0", obj(vec![("$bitsAllSet", u(u64::MAX))]))],
            8,
            &[0xff; 8]
        ));
    }

    #[test]
    fn bitwise_rejects_invalid_fields_and_operands_with_paths() {
        for key in ["b0", "q0", "f0", "d0", "T10"] {
            let error = expect_error(vec![(key, obj(vec![("$bitsAllSet", u(1))]))], 8);
            assert!(error.contains(&format!("{key}.$bitsAllSet:")), "{error}");
            assert!(error.contains("unsigned integer field"), "{error}");
        }
        for (operand, path) in [
            (i(-1), "B0.$bitsAnyClear:"),
            (fl(1.0), "B0.$bitsAnyClear:"),
            (u(256), "B0.$bitsAnyClear:"),
            (obj(vec![]), "B0.$bitsAnyClear:"),
            (arr(vec![u(0), i(-1)]), "B0.$bitsAnyClear[1]:"),
            (arr(vec![u(0), fl(1.0)]), "B0.$bitsAnyClear[1]:"),
            (arr(vec![u(0), u(8)]), "B0.$bitsAnyClear[1]:"),
            (arr(vec![u(0), arr(vec![u(1)])]), "B0.$bitsAnyClear[1]:"),
        ] {
            let error = expect_error(vec![("B0", obj(vec![("$bitsAnyClear", operand)]))], 1);
            assert!(error.contains(path), "{error}");
            assert!(!error.contains("unknown field operator"), "{error}");
        }
        let error = expect_error(
            vec![("Q0", obj(vec![("$bitsAnySet", arr(vec![u(64)]))]))],
            8,
        );
        assert!(error.contains("Q0.$bitsAnySet[0]:"), "{error}");
    }

    #[test]
    fn bitwise_combines_with_comparisons_and_field_not() {
        let filter = compile(
            &f(vec![(
                "B0",
                obj(vec![
                    ("$gt", u(1)),
                    ("$bitsAllSet", u(1)),
                    ("$not", obj(vec![("$bitsAnySet", u(8))])),
                ]),
            )]),
            1,
        )
        .unwrap();
        for (value, expected) in [(1, false), (2, false), (3, true), (9, false)] {
            assert_eq!(filter.matches(0, &[value]), expected, "value {value}");
        }
    }

    #[test]
    fn bitwise_positions_share_membership_limit_before_deduplication() {
        let document = |positions| {
            f(vec![(
                "B0",
                obj(vec![
                    ("$in", arr(vec![u(1)])),
                    ("$bitsAllSet", arr(vec![u(0); positions])),
                ]),
            )])
        };
        assert!(compile(&document(65_535), 1).unwrap().matches(0, &[1]));
        assert!(matches!(
            compile(&document(65_536), 1),
            Err(TmslError::InvalidData(message)) if message.contains("membership element limit")
        ));
    }

    #[test]
    fn malformed_non_ascii_field_key_is_rejected_without_panicking() {
        assert!(compile(&f(vec![("Hé", i(1))]), 8).is_err());
        assert!(compile(&f(vec![("é", i(1))]), 8).is_err());
    }

    // ── Timestamp remainder ─────────────────────────────────────────────────

    #[test]
    fn timestamp_remainder_matches_without_index_bytes() {
        assert!(matches_at(-1, vec![("T100", i(99))], 0, &[]));
        assert!(matches_at(99, vec![("T100", i(99))], 0, &[]));
        assert!(!matches_at(0, vec![("T100", i(99))], 0, &[]));
        assert!(matches_at(i64::MIN, vec![("T100", i(92))], 0, &[]));
        assert!(matches_at(
            150,
            vec![("T100", obj(vec![("$gte", i(50)), ("$lt", i(99))]))],
            0,
            &[]
        ));
        assert!(matches_at(
            0,
            vec![("T100", obj(vec![("$ne", i(-1))]))],
            0,
            &[]
        ));
    }

    #[test]
    fn rejects_invalid_timestamp_field_keys() {
        for key in ["T", "T0", "T-100", "<T100", ">T100", "T9223372036854775808"] {
            assert!(compile(&f(vec![(key, i(0))]), 0).is_err(), "{key}");
        }
        assert!(compile(&f(vec![("T1", i(0))]), 0).is_ok());
        assert!(compile(&f(vec![("T9223372036854775807", i(0))]), 0).is_ok());
    }

    // ── Integer operators ───────────────────────────────────────────────────

    #[test]
    fn bare_integer_is_equality() {
        let mut bytes = vec![0u8; 4];
        put(&mut bytes, 0, 4, Endian::Big, 5);
        assert!(matches(vec![(">I0", i(5))], 4, &bytes));
        assert!(!matches(vec![(">I0", i(6))], 4, &bytes));
    }

    #[test]
    fn integer_comparison_operators() {
        let mut bytes = vec![0u8; 4];
        put(&mut bytes, 0, 4, Endian::Big, 5);
        let cases = [
            ("$eq", 5, true),
            ("$eq", 6, false),
            ("$ne", 6, true),
            ("$ne", 5, false),
            ("$gt", 4, true),
            ("$gt", 5, false),
            ("$gte", 5, true),
            ("$gte", 6, false),
            ("$lt", 6, true),
            ("$lt", 5, false),
            ("$lte", 5, true),
            ("$lte", 4, false),
        ];
        for (operator, constant, expected) in cases {
            let filter = f(vec![(">I0", obj(vec![(operator, i(constant))]))]);
            assert_eq!(
                compile(&filter, 4).unwrap().matches(0, &bytes),
                expected,
                "{operator} {constant}"
            );
        }
    }

    #[test]
    fn multiple_comparisons_on_one_field_are_and_ed() {
        let mut bytes = vec![0u8; 4];
        put(&mut bytes, 0, 4, Endian::Little, 15);
        let filter = f(vec![("<I0", obj(vec![("$gte", i(10)), ("$lt", i(20))]))]);
        assert!(compile(&filter, 4).unwrap().matches(0, &bytes));
        put(&mut bytes, 0, 4, Endian::Little, 25);
        assert!(!compile(&filter, 4).unwrap().matches(0, &bytes));
    }

    #[test]
    fn integer_membership_and_empty_sets() {
        let mut bytes = vec![0u8; 4];
        put(&mut bytes, 0, 4, Endian::Big, 5);
        assert!(matches(
            vec![(">I0", obj(vec![("$in", arr(vec![i(1), i(5), i(9)]))]))],
            4,
            &bytes
        ));
        assert!(!matches(
            vec![(">I0", obj(vec![("$in", arr(vec![i(1), i(9)]))]))],
            4,
            &bytes
        ));
        assert!(matches(
            vec![(">I0", obj(vec![("$nin", arr(vec![i(1), i(9)]))]))],
            4,
            &bytes
        ));
        assert!(!matches(
            vec![(">I0", obj(vec![("$in", arr(vec![]))]))],
            4,
            &bytes
        ));
        assert!(matches(
            vec![(">I0", obj(vec![("$nin", arr(vec![]))]))],
            4,
            &bytes
        ));
    }

    #[test]
    fn large_membership_set_uses_sorted_lookup() {
        let values: Vec<IndexFilterValue> = (0..200u64).map(|value| u(value * 2)).collect();
        let mut bytes = vec![0u8; 4];
        put(&mut bytes, 0, 4, Endian::Big, 100);
        let filter = f(vec![(">I0", obj(vec![("$in", arr(values.clone()))]))]);
        assert!(compile(&filter, 4).unwrap().matches(0, &bytes));
        put(&mut bytes, 0, 4, Endian::Big, 101);
        assert!(!compile(&filter, 4).unwrap().matches(0, &bytes));
    }

    // ── Numeric coercion and precision ──────────────────────────────────────

    #[test]
    fn exact_u64_max_constant_is_supported() {
        let bytes = vec![0xFFu8; 8];
        assert!(matches(vec![(">Q0", u(u64::MAX))], 8, &bytes));
        assert!(matches(
            vec![("<Q0", obj(vec![("$gte", u(u64::MAX))]))],
            8,
            &bytes
        ));
    }

    #[test]
    fn integer_coercion_checks_representability() {
        let mut bytes = vec![0u8; 8];
        put(&mut bytes, 0, 8, Endian::Big, 5);
        assert!(matches(vec![(">q0", u(5))], 8, &bytes));

        assert!(expect_error(vec![(">q0", u(u64::MAX))], 8).contains("out of range"));
        assert!(expect_error(vec![(">Q0", i(-1))], 8).contains("out of range"));
        assert!(expect_error(vec![(">B0", u(256))], 1).contains("out of range"));
        assert!(matches(vec![(">B0", u(255))], 1, &[0xFF]));

        let minus_one = [0xFFu8];
        assert!(matches(vec![(">b0", i(-1))], 1, &minus_one));
        assert!(expect_error(vec![(">b0", i(-129))], 1).contains("out of range"));
    }

    #[test]
    fn rejects_non_finite_and_overflowing_float_constants() {
        assert!(expect_error(vec![("<d0", fl(f64::NAN))], 8).contains("finite"));
        assert!(expect_error(vec![("<d0", fl(f64::INFINITY))], 8).contains("finite"));
        assert!(expect_error(vec![("<f0", fl(1e300))], 4).contains("f32"));
    }

    #[test]
    fn f32_constants_are_rounded_to_field_precision() {
        let mut bytes = vec![0u8; 4];
        put(&mut bytes, 0, 4, Endian::Little, 0.1f32.to_bits() as u64);
        let filter = f(vec![("<f0", fl(0.1))]);
        assert!(compile(&filter, 4).unwrap().matches(0, &bytes));
    }

    #[test]
    fn float_zero_equality_and_membership() {
        let mut bytes = vec![0u8; 8];
        put(&mut bytes, 0, 8, Endian::Little, (-0.0f64).to_bits());
        assert!(matches(vec![("<d0", fl(0.0))], 8, &bytes));
        assert!(matches(
            vec![("<d0", obj(vec![("$in", arr(vec![fl(0.0)]))]))],
            8,
            &bytes
        ));
        assert!(!matches(
            vec![("<d0", obj(vec![("$nin", arr(vec![fl(0.0)]))]))],
            8,
            &bytes
        ));
    }

    #[test]
    fn float_nan_semantics_match_ieee() {
        let mut bytes = vec![0u8; 8];
        put(&mut bytes, 0, 8, Endian::Little, f64::NAN.to_bits());
        assert!(!matches(vec![("<d0", fl(1.0))], 8, &bytes));
        assert!(matches(
            vec![("<d0", obj(vec![("$ne", fl(1.0))]))],
            8,
            &bytes
        ));
        for operator in ["$gt", "$gte", "$lt", "$lte"] {
            assert!(
                !matches(vec![("<d0", obj(vec![(operator, fl(1.0))]))], 8, &bytes),
                "{operator}"
            );
        }
        assert!(!matches(
            vec![("<d0", obj(vec![("$in", arr(vec![fl(1.0)]))]))],
            8,
            &bytes
        ));
        assert!(matches(
            vec![("<d0", obj(vec![("$nin", arr(vec![fl(1.0)]))]))],
            8,
            &bytes
        ));
    }

    #[test]
    fn logical_not_is_not_rewritten_for_nan() {
        let mut bytes = vec![0u8; 8];
        put(&mut bytes, 0, 8, Endian::Little, f64::NAN.to_bits());
        let negated = f(vec![(
            "<d0",
            obj(vec![("$not", obj(vec![("$gt", fl(1.0))]))]),
        )]);
        let lte = f(vec![("<d0", obj(vec![("$lte", fl(1.0))]))]);
        assert!(compile(&negated, 8).unwrap().matches(0, &bytes));
        assert!(!compile(&lte, 8).unwrap().matches(0, &bytes));
    }

    // ── Logical operators ───────────────────────────────────────────────────

    #[test]
    fn and_or_nor_and_query_not() {
        let bytes = [5u8, 10u8];
        let b0_is = |value: i64| obj(vec![(">B0", i(value))]);
        let b1_is = |value: i64| obj(vec![(">B1", i(value))]);

        let and = f(vec![(">B0", i(5)), (">B1", i(10))]);
        assert!(compile(&and, 2).unwrap().matches(0, &bytes));

        let or = f(vec![("$or", arr(vec![b0_is(99), b1_is(10)]))]);
        assert!(compile(&or, 2).unwrap().matches(0, &bytes));

        let nor = f(vec![("$nor", arr(vec![b0_is(99), b1_is(10)]))]);
        assert!(!compile(&nor, 2).unwrap().matches(0, &bytes));

        let not = f(vec![("$not", b0_is(99))]);
        assert!(compile(&not, 2).unwrap().matches(0, &bytes));
        let not = f(vec![("$not", b0_is(5))]);
        assert!(!compile(&not, 2).unwrap().matches(0, &bytes));
    }

    #[test]
    fn rejects_empty_or_malformed_logical_operands() {
        assert!(expect_error(vec![("$or", arr(vec![]))], 4).contains("non-empty"));
        assert!(expect_error(vec![("$and", arr(vec![i(1)]))], 4).contains("query object"));
        assert!(expect_error(vec![("$not", i(1))], 4).contains("query object"));
        assert!(expect_error(vec![("$bogus", arr(vec![]))], 4).contains("unknown query operator"));
    }

    // ── Validation of unreachable branches ──────────────────────────────────

    #[test]
    fn dead_branch_after_tautology_still_validates() {
        let message = expect_error(
            vec![("$or", arr(vec![obj(vec![]), obj(vec![("<Z0", i(1))])]))],
            8,
        );
        assert!(message.contains("$or[1]"), "{message}");

        let message = expect_error(
            vec![(
                "$or",
                arr(vec![
                    obj(vec![]),
                    obj(vec![("<I100", obj(vec![("$in", arr(vec![]))]))]),
                ]),
            )],
            4,
        );
        assert!(message.contains("index_data_size"), "{message}");

        let message = expect_error(
            vec![(
                "$or",
                arr(vec![
                    obj(vec![]),
                    obj(vec![("<I0", obj(vec![("$eq", arr(vec![]))]))]),
                ]),
            )],
            4,
        );
        assert!(message.contains("integer field requires"), "{message}");
    }

    // ── Field key / operand shape validation ────────────────────────────────

    #[test]
    fn rejects_malformed_field_keys() {
        assert!(compile(&f(vec![("I0", i(1))]), 4).is_ok());
        assert!(expect_error(vec![("<", i(1))], 8).contains("type code"));
        assert!(expect_error(vec![("<Z0", i(1))], 8).contains("type code"));
        assert!(expect_error(vec![("<I", i(1))], 8).contains("decimal digits"));
        assert!(expect_error(vec![("<Ix", i(1))], 8).contains("decimal digits"));
        assert!(expect_error(vec![("<I999999999999999999999", i(1))], 8).contains("out of range"));
        assert!(expect_error(vec![("<I5", i(1))], 8).contains("index_data_size"));
    }

    #[test]
    fn rejects_invalid_field_operand_shapes() {
        assert!(expect_error(vec![("<I0", obj(vec![]))], 4).contains("must not be empty"));
        assert!(expect_error(vec![("<I0", arr(vec![i(1)]))], 4).contains("array field value"));
        assert!(expect_error(vec![("<I0", obj(vec![("$bogus", i(1))]))], 4)
            .contains("unknown field operator"));
        assert!(expect_error(vec![("<I0", obj(vec![("$in", i(1))]))], 4).contains("array operand"));
        assert!(expect_error(vec![("<I0", obj(vec![("$not", i(1))]))], 4)
            .contains("field operator object"));
        assert!(
            expect_error(vec![("<I0", obj(vec![("$eq", obj(vec![]))]))], 4)
                .contains("integer field requires")
        );
    }

    #[test]
    fn rejects_duplicate_keys_in_every_object() {
        assert!(expect_error(vec![("<I0", i(0)), ("<I0", i(1))], 4).contains("duplicate key"));
        assert!(
            expect_error(vec![("<I0", obj(vec![("$eq", i(0)), ("$eq", i(1))]))], 4)
                .contains("duplicate key")
        );
        assert!(expect_error(
            vec![("$or", arr(vec![obj(vec![("<I0", i(0)), ("<I0", i(1))])]),)],
            4
        )
        .contains("duplicate key"));
    }

    // ── Limits ──────────────────────────────────────────────────────────────

    fn nested_not_query(depth: usize) -> IndexFilter {
        let mut filter = IndexFilter::new();
        for _ in 1..depth {
            filter = vec![("$not".to_string(), IndexFilterValue::Object(filter))];
        }
        filter
    }

    #[test]
    fn enforces_depth_limit() {
        assert!(compile(&nested_not_query(32), 0).is_ok());
        assert!(compile(&nested_not_query(33), 0)
            .unwrap_err_message()
            .contains("max depth"));
    }

    fn many_fields(count: usize) -> IndexFilter {
        (0..count)
            .map(|index| (format!(">B{index}"), IndexFilterValue::I64(0)))
            .collect()
    }

    #[test]
    fn enforces_node_limit() {
        // n fields compile to n Field nodes plus one implicit All node.
        assert!(compile(&many_fields(4095), 4095).is_ok());
        match compile(&many_fields(4096), 4096) {
            Ok(_) => panic!("expected node limit error"),
            Err(error) => assert!(error.to_string().contains("node limit")),
        }
    }

    fn membership_filter(count: usize) -> IndexFilter {
        let values: Vec<IndexFilterValue> = (0..count).map(|value| u(value as u64)).collect();
        f(vec![("<I0", obj(vec![("$in", arr(values))]))])
    }

    #[test]
    fn enforces_membership_limit() {
        assert!(compile(&membership_filter(65536), 4).is_ok());
        match compile(&membership_filter(65537), 4) {
            Ok(_) => panic!("expected membership limit error"),
            Err(error) => assert!(error.to_string().contains("membership element limit")),
        }
    }

    /// Small helper so limit tests can read an error message without `Debug`.
    trait UnwrapErrMessage {
        fn unwrap_err_message(self) -> String;
    }

    impl UnwrapErrMessage for Result<CompiledIndexFilter> {
        fn unwrap_err_message(self) -> String {
            match self {
                Ok(_) => panic!("expected error"),
                Err(error) => error.to_string(),
            }
        }
    }
}
