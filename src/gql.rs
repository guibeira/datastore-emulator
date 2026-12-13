//! Translate Datastore GQL SELECT queries to the same protobuf used by structured queries.
use crate::google::datastore::v1::{
    ArrayValue, CompositeFilter, Filter, GqlQuery, Key, KindExpression, Projection, PropertyFilter,
    PropertyOrder, PropertyReference, Query, Value, composite_filter,
    filter::FilterType,
    gql_query_parameter::ParameterType,
    key::{PathElement, path_element::IdType},
    property_filter::Operator,
    property_order::Direction,
    value::ValueType,
};
use tonic::Status;

type Result<T> = std::result::Result<T, Status>;
fn invalid(message: &str) -> Status {
    Status::invalid_argument(message)
}

// Tokens borrow the source. Keep delimiters on quoted tokens so a quoted keyword
// is never mistaken for syntax, and a quoted dot remains part of an identifier.
fn tokens(mut s: &str) -> Result<Vec<&str>> {
    let mut out = Vec::new();
    while !s.trim_start().is_empty() {
        s = s.trim_start();
        let bytes = s.as_bytes();
        let first = bytes[0];
        let mut i = 1;
        match first {
            b'\'' | b'"' | b'`' => loop {
                let Some(&b) = bytes.get(i) else {
                    return Err(invalid("Unterminated GQL quote"));
                };
                i += 1;
                if b == first {
                    if bytes.get(i) == Some(&first) {
                        i += 1
                    } else {
                        break;
                    }
                }
            },
            b'a'..=b'z' | b'A'..=b'Z' | b'_' | b'$' | b'@' => {
                while bytes
                    .get(i)
                    .is_some_and(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'))
                {
                    i += 1;
                }
            }
            b'0'..=b'9' | b'-' | b'+' | b'.'
                if first != b'.' || bytes.get(1).is_some_and(u8::is_ascii_digit) =>
            {
                while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                    i += 1;
                }
                if bytes.get(i) == Some(&b'.') {
                    i += 1;
                    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                        i += 1;
                    }
                }
                if matches!(bytes.get(i), Some(b'e' | b'E')) {
                    i += 1;
                    if matches!(bytes.get(i), Some(b'+' | b'-')) {
                        i += 1;
                    }
                    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                        i += 1;
                    }
                }
            }
            b'<' | b'>' | b'!' if bytes.get(1) == Some(&b'=') || s.starts_with("<>") => i += 1,
            b'.' | b',' | b'*' | b'(' | b')' | b'=' | b'<' | b'>' => {}
            _ => return Err(invalid("Unexpected character in GQL query")),
        }
        out.push(&s[..i]);
        s = &s[i..];
    }
    Ok(out)
}

fn unquote(token: &str) -> String {
    let delimiter = &token[..1];
    token[1..token.len() - 1].replace(&delimiter.repeat(2), delimiter)
}

struct Parser<'a> {
    input: std::vec::IntoIter<&'a str>,
    gql: &'a GqlQuery,
    kind: Option<String>,
}

impl<'a> Parser<'a> {
    fn next(&mut self) -> Result<&'a str> {
        self.input
            .next()
            .ok_or_else(|| invalid("Unexpected end of GQL query"))
    }
    fn eat(&mut self, expected: &str) -> bool {
        if self
            .input
            .as_slice()
            .first()
            .is_some_and(|s| s.eq_ignore_ascii_case(expected))
        {
            self.input.next();
            true
        } else {
            false
        }
    }
    fn expect(&mut self, expected: &str) -> Result<()> {
        if self.eat(expected) {
            Ok(())
        } else {
            Err(Status::invalid_argument(format!(
                "Expected {expected} in GQL query"
            )))
        }
    }
    fn name(&mut self) -> Result<String> {
        let s = self.next()?;
        if s.starts_with('`') {
            Ok(unquote(s))
        } else if (s.as_bytes()[0].is_ascii_alphabetic() || s.starts_with(['_', '$']))
            && ![
                "AGGREGATE",
                "ANCESTOR",
                "AND",
                "AS",
                "ASC",
                "BY",
                "CONTAINS",
                "DESC",
                "DISTINCT",
                "FALSE",
                "FROM",
                "GROUP",
                "HAS",
                "IN",
                "IS",
                "LIMIT",
                "NOT",
                "NULL",
                "OFFSET",
                "ON",
                "OR",
                "ORDER",
                "OVER",
                "SELECT",
                "TRUE",
                "WHERE",
            ]
            .iter()
            .any(|word| s.eq_ignore_ascii_case(word))
        {
            Ok(s.to_owned())
        } else {
            Err(invalid("Expected a GQL identifier"))
        }
    }
    fn path(&mut self) -> Result<Vec<String>> {
        let mut path = vec![self.name()?];
        while self.eat(".") {
            path.push(self.name()?);
        }
        Ok(path)
    }
    fn paths(&mut self) -> Result<Vec<Vec<String>>> {
        let mut paths = vec![self.path()?];
        while self.eat(",") {
            paths.push(self.path()?);
        }
        Ok(paths)
    }
    fn property(&self, path: &[String]) -> PropertyReference {
        let qualified = path.len() > 1 && self.kind.as_ref() == path.first();
        PropertyReference {
            name: path[usize::from(qualified)..].join("."),
        }
    }
    fn binding(&self, token: &str) -> Result<&ParameterType> {
        let name = &token[1..];
        let param = if name.bytes().all(|b| b.is_ascii_digit()) {
            name.parse::<usize>()
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|n| self.gql.positional_bindings.get(n))
        } else {
            self.gql.named_bindings.get(name)
        };
        param
            .and_then(|p| p.parameter_type.as_ref())
            .ok_or_else(|| invalid("Missing GQL parameter binding"))
    }
    fn value(&mut self, depth: usize) -> Result<Value> {
        if depth > 32 {
            return Err(invalid("GQL nesting is too deep"));
        }
        let token = self.next()?;
        if token.starts_with('@') {
            return match self.binding(token)? {
                ParameterType::Value(v) => Ok(v.clone()),
                _ => Err(invalid("Expected a value, not a cursor")),
            };
        }
        if !self.gql.allow_literals {
            return Err(invalid("Literals are not allowed in this GQL query"));
        }
        let ty = if token.starts_with(['\'', '"']) {
            ValueType::StringValue(unquote(token))
        } else if token.eq_ignore_ascii_case("TRUE") || token.eq_ignore_ascii_case("FALSE") {
            ValueType::BooleanValue(token.eq_ignore_ascii_case("TRUE"))
        } else if token.eq_ignore_ascii_case("NULL") {
            ValueType::NullValue(0)
        } else if token.eq_ignore_ascii_case("KEY") {
            self.expect("(")?;
            let mut path = Vec::new();
            loop {
                let kind = self.name()?;
                self.expect(",")?;
                let id = self.next()?;
                let id_type = if id.starts_with(['\'', '"']) {
                    IdType::Name(unquote(id))
                } else {
                    IdType::Id(id.parse().map_err(|_| invalid("Invalid GQL key ID"))?)
                };
                path.push(PathElement {
                    kind,
                    id_type: Some(id_type),
                });
                if !self.eat(",") {
                    break;
                }
            }
            self.expect(")")?;
            ValueType::KeyValue(Key {
                path,
                partition_id: Some(Default::default()),
            })
        } else if token.eq_ignore_ascii_case("DATETIME") {
            self.expect("(")?;
            let s = self.next()?;
            if !s.starts_with(['\'', '"']) {
                return Err(invalid("Expected quoted DATETIME"));
            }
            let t = chrono::DateTime::parse_from_rfc3339(&unquote(s))
                .map_err(|_| invalid("Invalid GQL timestamp"))?;
            self.expect(")")?;
            ValueType::TimestampValue(pbjson_types::Timestamp {
                seconds: t.timestamp(),
                nanos: t.timestamp_subsec_nanos() as i32,
            })
        } else if token.eq_ignore_ascii_case("ARRAY") {
            self.expect("(")?;
            let mut values = Vec::new();
            if !self.eat(")") {
                loop {
                    values.push(self.value(depth + 1)?);
                    if !self.eat(",") {
                        break;
                    }
                }
                self.expect(")")?;
            }
            ValueType::ArrayValue(ArrayValue { values })
        } else if token.as_bytes()[0].is_ascii_digit() || token.starts_with(['+', '-', '.']) {
            if token.contains(['.', 'e', 'E']) {
                ValueType::DoubleValue(token.parse().map_err(|_| invalid("Invalid GQL number"))?)
            } else {
                ValueType::IntegerValue(token.parse().map_err(|_| invalid("Invalid GQL integer"))?)
            }
        } else {
            return Err(invalid("Expected a GQL value"));
        };
        Ok(Value {
            value_type: Some(ty),
            ..Default::default()
        })
    }
    fn operator(&mut self) -> Result<Operator> {
        let op = self.next()?;
        Ok(match op.to_ascii_uppercase().as_str() {
            "=" | "CONTAINS" => Operator::Equal,
            "IS" if self
                .input
                .as_slice()
                .first()
                .is_some_and(|s| s.eq_ignore_ascii_case("NULL")) =>
            {
                Operator::Equal
            }
            "<" => Operator::LessThan,
            "<=" => Operator::LessThanOrEqual,
            ">" => Operator::GreaterThan,
            ">=" => Operator::GreaterThanOrEqual,
            "!=" | "<>" => Operator::NotEqual,
            "IN" => Operator::In,
            "NOT" => {
                self.expect("IN")?;
                Operator::NotIn
            }
            "HAS" => {
                self.expect("ANCESTOR")?;
                Operator::HasAncestor
            }
            _ => return Err(invalid("Invalid GQL comparison")),
        })
    }
    fn predicate(&mut self, depth: usize) -> Result<Filter> {
        if depth > 32 {
            return Err(invalid("GQL nesting is too deep"));
        }
        if self.eat("(") {
            let filter = self.expression(depth + 1, true)?;
            self.expect(")")?;
            return Ok(filter);
        }
        let s = self
            .input
            .as_slice()
            .first()
            .copied()
            .ok_or_else(|| invalid("Missing GQL predicate"))?;
        let value_first = s.starts_with(['@', '+', '-', '\'', '"'])
            || s.as_bytes()[0].is_ascii_digit()
            || s.starts_with('.')
            || ["true", "false", "null"]
                .iter()
                .any(|x| s.eq_ignore_ascii_case(x))
            || self.input.as_slice().get(1) == Some(&"(");
        let (path, op, value) = if value_first {
            let value = self.value(0)?;
            let op = match self.operator()? {
                Operator::LessThan => Operator::GreaterThan,
                Operator::LessThanOrEqual => Operator::GreaterThanOrEqual,
                Operator::GreaterThan => Operator::LessThan,
                Operator::GreaterThanOrEqual => Operator::LessThanOrEqual,
                op @ (Operator::Equal | Operator::NotEqual) => op,
                _ => return Err(invalid("Invalid reversed GQL comparison")),
            };
            (self.path()?, op, value)
        } else {
            (self.path()?, self.operator()?, self.value(0)?)
        };
        Ok(Filter {
            filter_type: Some(FilterType::PropertyFilter(PropertyFilter {
                property: Some(self.property(&path)),
                op: op as i32,
                value: Some(value),
            })),
        })
    }
    fn expression(&mut self, depth: usize, or: bool) -> Result<Filter> {
        let operand = |p: &mut Self| {
            if or {
                p.expression(depth, false)
            } else {
                p.predicate(depth)
            }
        };
        let first = operand(self)?;
        let sep = if or { "OR" } else { "AND" };
        if !self.eat(sep) {
            return Ok(first);
        }
        let mut filters = vec![first];
        loop {
            filters.push(operand(self)?);
            if !self.eat(sep) {
                break;
            }
        }
        let op = if or {
            composite_filter::Operator::Or
        } else {
            composite_filter::Operator::And
        };
        Ok(Filter {
            filter_type: Some(FilterType::CompositeFilter(CompositeFilter {
                op: op as i32,
                filters,
            })),
        })
    }
    fn page_bound(&mut self, cursor: &mut Vec<u8>) -> Result<Option<i32>> {
        if let Some(t) = self
            .input
            .as_slice()
            .first()
            .copied()
            .filter(|t| t.starts_with('@'))
            && let ParameterType::Cursor(c) = self.binding(t)?
        {
            cursor.clone_from(c);
            self.next()?;
            return Ok(None);
        }
        match self.value(0)?.value_type {
            Some(ValueType::IntegerValue(n)) if n >= 0 => Ok(Some(
                i32::try_from(n).map_err(|_| invalid("GQL page bound is too large"))?,
            )),
            _ => Err(invalid("Expected a non-negative integer or cursor")),
        }
    }
    fn query(&mut self) -> Result<Query> {
        self.expect("SELECT")?;
        let mut q = Query::default();
        let distinct = self.eat("DISTINCT");
        let distinct_on = if distinct && self.eat("ON") {
            self.expect("(")?;
            let p = self.paths()?;
            self.expect(")")?;
            Some(p)
        } else {
            None
        };
        let projections = if self.eat("*") {
            Vec::new()
        } else {
            self.paths()?
        };
        if self.eat("FROM") {
            let name = self.name()?;
            self.kind = Some(name.clone());
            q.kind.push(KindExpression { name });
        }
        if distinct {
            let on = distinct_on.as_deref().unwrap_or(&projections);
            if on.is_empty() {
                return Err(invalid("DISTINCT requires projected properties"));
            }
            q.distinct_on = on.iter().map(|p| self.property(p)).collect();
        }
        let mut projected = std::collections::HashSet::new();
        for path in projections {
            let property = self.property(&path);
            if !projected.insert(property.name.clone()) {
                return Err(invalid("Cannot project a property multiple times"));
            }
            q.projection.push(Projection {
                property: Some(property),
            });
        }
        if self.eat("WHERE") {
            q.filter = Some(self.expression(0, true)?);
        }
        if self.eat("ORDER") {
            self.expect("BY")?;
            loop {
                let path = self.path()?;
                let direction = if self.eat("DESC") {
                    Direction::Descending
                } else {
                    self.eat("ASC");
                    Direction::Ascending
                };
                q.order.push(PropertyOrder {
                    property: Some(self.property(&path)),
                    direction: direction as i32,
                });
                if !self.eat(",") {
                    break;
                }
            }
        }
        if self.eat("LIMIT") {
            q.limit = self
                .page_bound(&mut q.end_cursor)?
                .map(|value| pbjson_types::Int32Value { value });
        }
        if self.eat("OFFSET") {
            q.offset = self.page_bound(&mut q.start_cursor)?.unwrap_or_default();
        }
        if self.input.next().is_some() {
            return Err(invalid("Unexpected trailing GQL input"));
        }
        Ok(q)
    }
}

pub(crate) fn parse(gql: &GqlQuery) -> Result<Query> {
    Parser {
        input: tokens(&gql.query_string)?.into_iter(),
        gql,
        kind: None,
    }
    .query()
}
