//! Tokens for the SQL subset. Identifiers and keywords are case-insensitive;
//! string literals use single quotes with `''` as the escape.

use crate::error::{Error, Result};

#[derive(Clone, Debug, PartialEq)]
pub enum Token {
    Ident(String),
    Int(i64),
    Float(f64),
    Str(String),
    /// Punctuation and operators: ( ) , ; . * = <> != < <= > >= + - / %
    Sym(&'static str),
    Eof,
}

impl Token {
    pub fn is_kw(&self, kw: &str) -> bool {
        matches!(self, Token::Ident(s) if s.eq_ignore_ascii_case(kw))
    }
}

pub fn lex(src: &str) -> Result<Vec<Token>> {
    let b = src.as_bytes();
    let mut i = 0;
    let mut out = Vec::new();
    let err = |msg: String| Error::InvalidArgument(format!("syntax error: {msg}"));
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if c == b'-' && b.get(i + 1) == Some(&b'-') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if c.is_ascii_alphabetic() || c == b'_' {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            out.push(Token::Ident(src[s..i].to_string()));
            continue;
        }
        if c == b'"' {
            let s = i + 1;
            i += 1;
            while i < b.len() && b[i] != b'"' {
                i += 1;
            }
            if i >= b.len() {
                return Err(err("unterminated quoted identifier".into()));
            }
            out.push(Token::Ident(src[s..i].to_string()));
            i += 1;
            continue;
        }
        if c.is_ascii_digit() || (c == b'.' && b.get(i + 1).is_some_and(|d| d.is_ascii_digit())) {
            let s = i;
            let mut is_float = false;
            while i < b.len()
                && (b[i].is_ascii_digit()
                    || b[i] == b'.'
                    || b[i] == b'e'
                    || b[i] == b'E'
                    || ((b[i] == b'-' || b[i] == b'+') && matches!(b[i - 1], b'e' | b'E')))
            {
                if b[i] == b'.' || b[i] == b'e' || b[i] == b'E' {
                    is_float = true;
                }
                i += 1;
            }
            let text = &src[s..i];
            if is_float {
                out.push(Token::Float(
                    text.parse()
                        .map_err(|_| err(format!("bad number {text}")))?,
                ));
            } else {
                out.push(Token::Int(
                    text.parse()
                        .map_err(|_| err(format!("bad integer {text}")))?,
                ));
            }
            continue;
        }
        if c == b'\'' {
            let mut s = String::new();
            i += 1;
            loop {
                if i >= b.len() {
                    return Err(err("unterminated string".into()));
                }
                if b[i] == b'\'' {
                    if b.get(i + 1) == Some(&b'\'') {
                        s.push('\'');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                // Copy one UTF-8 scalar.
                let ch = src[i..].chars().next().unwrap();
                s.push(ch);
                i += ch.len_utf8();
            }
            out.push(Token::Str(s));
            continue;
        }
        let two = if i + 1 < b.len() { &src[i..i + 2] } else { "" };
        let sym: &'static str = match two {
            "<>" => "<>",
            "!=" => "<>",
            "<=" => "<=",
            ">=" => ">=",
            _ => match c {
                b'(' => "(",
                b')' => ")",
                b',' => ",",
                b';' => ";",
                b'.' => ".",
                b'*' => "*",
                b'=' => "=",
                b'<' => "<",
                b'>' => ">",
                b'+' => "+",
                b'-' => "-",
                b'/' => "/",
                b'%' => "%",
                _ => return Err(err(format!("unexpected character {:?}", c as char))),
            },
        };
        i += if matches!(two, "<>" | "!=" | "<=" | ">=") {
            2
        } else {
            1
        };
        out.push(Token::Sym(sym));
    }
    out.push(Token::Eof);
    Ok(out)
}
