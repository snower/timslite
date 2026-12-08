//! Strict JSON parser for timslite index filter documents.
//!
//! The parser is the single JSON entry point shared by the C, Java and .NET
//! wrappers. It preserves integer token exactness (`i64`/`u64`), distinguishes
//! integer tokens from floating point tokens, rejects duplicate object keys,
//! and bounds nesting. Operator and field semantics are validated later by the
//! core compiler.

use std::collections::HashSet;

use timslite::{IndexFilter, IndexFilterValue, TmslError};

/// Core filter document maximum semantic depth.
///
/// Mirrors the core compiler's limit so wrappers reject an over-deep document
/// before handing it to the compiler.
const MAX_FILTER_DEPTH: usize = 32;

/// Maximum raw JSON container nesting accepted before the semantic limit.
///
/// This only guards recursion through arrays, which are semantically
/// transparent for the core depth count.
const MAX_CONTAINER_DEPTH: usize = 128;

/// Parse a JSON index filter document into a typed [`IndexFilter`].
///
/// The root value must be a JSON object. Object keys must be unique, values may
/// only be objects, arrays, or JSON numbers, and integer tokens outside the
/// `i64`/`u64` ranges are rejected instead of being rounded to floating point.
pub fn parse_index_filter(json: &str) -> timslite::Result<IndexFilter> {
    let mut parser = Parser {
        input: json,
        bytes: json.as_bytes(),
        pos: 0,
    };
    parser.skip_whitespace();
    if parser.eof() {
        return Err(parser.invalid("$", "empty document"));
    }
    let filter = match parser.peek_byte() {
        Some(b'{') => parser.parse_object(1, 1, "$")?,
        Some(_) => return Err(parser.invalid("$", "root must be a JSON object")),
        None => return Err(parser.invalid("$", "empty document")),
    };
    parser.skip_whitespace();
    if !parser.eof() {
        return Err(parser.invalid("$", "trailing characters after root object"));
    }
    Ok(filter)
}

struct Parser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn invalid(&self, path: &str, message: impl Into<String>) -> TmslError {
        TmslError::InvalidData(format!(
            "invalid index filter JSON at {path}: {}",
            message.into()
        ))
    }

    fn eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn peek_byte(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_whitespace(&mut self) {
        while let Some(byte) = self.peek_byte() {
            if matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn expect(&mut self, byte: u8, path: &str, message: &str) -> timslite::Result<()> {
        if self.peek_byte() == Some(byte) {
            self.pos += 1;
            Ok(())
        } else {
            Err(self.invalid(path, message))
        }
    }

    fn check_depth(
        &self,
        semantic_depth: usize,
        container_depth: usize,
        path: &str,
    ) -> timslite::Result<()> {
        if semantic_depth > MAX_FILTER_DEPTH {
            return Err(self.invalid(path, format!("max depth {MAX_FILTER_DEPTH} exceeded")));
        }
        if container_depth > MAX_CONTAINER_DEPTH {
            return Err(self.invalid(
                path,
                format!("maximum container depth {MAX_CONTAINER_DEPTH} exceeded"),
            ));
        }
        Ok(())
    }

    fn parse_object(
        &mut self,
        semantic_depth: usize,
        container_depth: usize,
        path: &str,
    ) -> timslite::Result<IndexFilter> {
        self.check_depth(semantic_depth, container_depth, path)?;
        self.expect(b'{', path, "expected '{'")?;
        self.skip_whitespace();
        let mut fields = Vec::new();
        let mut keys: HashSet<String> = HashSet::new();
        if self.peek_byte() == Some(b'}') {
            self.pos += 1;
            return Ok(fields);
        }
        loop {
            self.skip_whitespace();
            if self.peek_byte() != Some(b'"') {
                return Err(self.invalid(path, "expected string object key"));
            }
            let key = self.parse_string(path)?;
            let child_path = join_path(path, &key);
            self.skip_whitespace();
            self.expect(b':', &child_path, "expected ':' after object key")?;
            self.skip_whitespace();
            let value = self.parse_value(semantic_depth, container_depth, &child_path)?;
            if !keys.insert(key.clone()) {
                return Err(self.invalid(&child_path, format!("duplicate key '{key}'")));
            }
            fields.push((key, value));
            self.skip_whitespace();
            match self.peek_byte() {
                Some(b',') => {
                    self.pos += 1;
                    self.skip_whitespace();
                    if self.peek_byte() == Some(b'}') {
                        return Err(self.invalid(path, "trailing comma in object"));
                    }
                }
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(fields);
                }
                Some(_) => return Err(self.invalid(path, "expected ',' or '}' in object")),
                None => return Err(self.invalid(path, "unterminated object")),
            }
        }
    }

    fn parse_array(
        &mut self,
        semantic_depth: usize,
        container_depth: usize,
        path: &str,
    ) -> timslite::Result<Vec<IndexFilterValue>> {
        self.check_depth(semantic_depth, container_depth, path)?;
        self.expect(b'[', path, "expected '['")?;
        self.skip_whitespace();
        let mut items = Vec::new();
        if self.peek_byte() == Some(b']') {
            self.pos += 1;
            return Ok(items);
        }
        let mut index = 0usize;
        loop {
            self.skip_whitespace();
            let child_path = format!("{path}[{index}]");
            // Arrays are semantically transparent: an object element sits at
            // the same semantic depth as a direct object child of the parent.
            items.push(self.parse_value(semantic_depth, container_depth, &child_path)?);
            index += 1;
            self.skip_whitespace();
            match self.peek_byte() {
                Some(b',') => {
                    self.pos += 1;
                    self.skip_whitespace();
                    if self.peek_byte() == Some(b']') {
                        return Err(self.invalid(path, "trailing comma in array"));
                    }
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(items);
                }
                Some(_) => return Err(self.invalid(path, "expected ',' or ']' in array")),
                None => return Err(self.invalid(path, "unterminated array")),
            }
        }
    }

    fn parse_value(
        &mut self,
        parent_semantic_depth: usize,
        parent_container_depth: usize,
        path: &str,
    ) -> timslite::Result<IndexFilterValue> {
        let Some(byte) = self.peek_byte() else {
            return Err(self.invalid(path, "expected value"));
        };
        match byte {
            b'{' => Ok(IndexFilterValue::Object(self.parse_object(
                parent_semantic_depth + 1,
                parent_container_depth + 1,
                path,
            )?)),
            b'[' => Ok(IndexFilterValue::Array(self.parse_array(
                parent_semantic_depth,
                parent_container_depth + 1,
                path,
            )?)),
            b'"' => {
                self.parse_string(path)?;
                Err(self.invalid(path, "string values are not supported"))
            }
            b't' => {
                self.expect_literal("true", path)?;
                Err(self.invalid(path, "boolean values are not supported"))
            }
            b'f' => {
                self.expect_literal("false", path)?;
                Err(self.invalid(path, "boolean values are not supported"))
            }
            b'n' => {
                self.expect_literal("null", path)?;
                Err(self.invalid(path, "null values are not supported"))
            }
            b'-' | b'0'..=b'9' => self.parse_number(path),
            other => Err(self.invalid(path, format!("unexpected character '{}'", other as char))),
        }
    }

    fn parse_number(&mut self, path: &str) -> timslite::Result<IndexFilterValue> {
        let start = self.pos;
        let negative = self.peek_byte() == Some(b'-');
        if negative {
            self.pos += 1;
        }
        match self.peek_byte() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek_byte(), Some(b'0'..=b'9')) {
                    return Err(self.invalid(path, "leading zero in number"));
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek_byte(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(self.invalid(path, "invalid number")),
        }

        let mut is_float = false;
        if self.peek_byte() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek_byte(), Some(b'0'..=b'9')) {
                return Err(self.invalid(path, "expected fraction digits"));
            }
            while matches!(self.peek_byte(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek_byte(), Some(b'e') | Some(b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek_byte(), Some(b'+') | Some(b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek_byte(), Some(b'0'..=b'9')) {
                return Err(self.invalid(path, "expected exponent digits"));
            }
            while matches!(self.peek_byte(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }

        let token = &self.input[start..self.pos];
        if is_float {
            let value: f64 = token.parse().map_err(|_| {
                self.invalid(path, format!("invalid floating point literal {token}"))
            })?;
            if !value.is_finite() {
                return Err(
                    self.invalid(path, format!("non-finite floating point literal {token}"))
                );
            }
            Ok(IndexFilterValue::F64(value))
        } else if negative {
            let value: i64 = token
                .parse()
                .map_err(|_| self.invalid(path, format!("integer literal {token} out of range")))?;
            Ok(IndexFilterValue::I64(value))
        } else {
            let value: u64 = token
                .parse()
                .map_err(|_| self.invalid(path, format!("integer literal {token} out of range")))?;
            Ok(IndexFilterValue::U64(value))
        }
    }

    fn parse_string(&mut self, path: &str) -> timslite::Result<String> {
        self.expect(b'"', path, "expected string")?;
        let mut out = String::new();
        loop {
            let Some(byte) = self.peek_byte() else {
                return Err(self.invalid(path, "unterminated string"));
            };
            match byte {
                b'"' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.pos += 1;
                    self.parse_escape(path, &mut out)?;
                }
                0x00..=0x1f => {
                    return Err(self.invalid(path, "unescaped control character in string"))
                }
                _ => {
                    let ch = self.input[self.pos..]
                        .chars()
                        .next()
                        .expect("non-empty UTF-8 slice");
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
        }
    }

    fn parse_escape(&mut self, path: &str, out: &mut String) -> timslite::Result<()> {
        let Some(escape) = self.peek_byte() else {
            return Err(self.invalid(path, "unterminated escape sequence"));
        };
        self.pos += 1;
        match escape {
            b'"' => out.push('"'),
            b'\\' => out.push('\\'),
            b'/' => out.push('/'),
            b'b' => out.push('\u{0008}'),
            b'f' => out.push('\u{000C}'),
            b'n' => out.push('\n'),
            b'r' => out.push('\r'),
            b't' => out.push('\t'),
            b'u' => {
                let first = self.parse_hex4(path)?;
                if (0xD800..=0xDBFF).contains(&first) {
                    if self.peek_byte() != Some(b'\\') {
                        return Err(self.invalid(path, "unpaired high surrogate"));
                    }
                    self.pos += 1;
                    if self.peek_byte() != Some(b'u') {
                        return Err(self.invalid(path, "unpaired high surrogate"));
                    }
                    self.pos += 1;
                    let second = self.parse_hex4(path)?;
                    if !(0xDC00..=0xDFFF).contains(&second) {
                        return Err(self.invalid(path, "invalid low surrogate"));
                    }
                    let code = 0x10000 + ((first as u32 - 0xD800) << 10) + (second as u32 - 0xDC00);
                    let ch = char::from_u32(code)
                        .ok_or_else(|| self.invalid(path, "invalid surrogate pair"))?;
                    out.push(ch);
                } else if (0xDC00..=0xDFFF).contains(&first) {
                    return Err(self.invalid(path, "unpaired low surrogate"));
                } else {
                    let ch = char::from_u32(first as u32)
                        .ok_or_else(|| self.invalid(path, "invalid unicode escape"))?;
                    out.push(ch);
                }
            }
            other => {
                return Err(self.invalid(path, format!("invalid escape '\\{}'", other as char)))
            }
        }
        Ok(())
    }

    fn parse_hex4(&mut self, path: &str) -> timslite::Result<u16> {
        let mut value: u16 = 0;
        for _ in 0..4 {
            let Some(byte) = self.peek_byte() else {
                return Err(self.invalid(path, "incomplete unicode escape"));
            };
            let digit = match byte {
                b'0'..=b'9' => byte - b'0',
                b'a'..=b'f' => byte - b'a' + 10,
                b'A'..=b'F' => byte - b'A' + 10,
                _ => return Err(self.invalid(path, "invalid unicode escape")),
            };
            value = (value << 4) | digit as u16;
            self.pos += 1;
        }
        Ok(value)
    }

    fn expect_literal(&mut self, literal: &str, path: &str) -> timslite::Result<()> {
        let end = self.pos + literal.len();
        if self.bytes.get(self.pos..end) == Some(literal.as_bytes()) {
            self.pos = end;
            Ok(())
        } else {
            Err(self.invalid(path, format!("invalid literal; expected {literal}")))
        }
    }
}

fn join_path(parent: &str, key: &str) -> String {
    if parent == "$" {
        format!("$.{key}")
    } else {
        format!("{parent}.{key}")
    }
}
