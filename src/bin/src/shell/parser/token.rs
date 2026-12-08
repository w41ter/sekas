// Copyright 2024-present The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::{Comparison, Coord, ParseError, ParseResult, SqlValue};

pub(crate) trait TokenRule<'a>
where
    Self: Sized,
{
    fn parse(tokenizer: &mut Tokenizer<'a>) -> ParseResult<Self>;

    #[allow(unused)]
    fn coord(&self) -> Coord;

    #[allow(unused)]
    fn content(&self) -> &[u8];
}

macro_rules! keyword {
    ($name:ident) => {
        paste::paste! {
            #[derive(Debug, Clone, Copy)]
            pub(crate) struct [<$name:camel>]<'a> {
                content: &'a [u8],
                coord: Coord,
            }

            impl<'a> TokenRule<'a> for [<$name:camel>]<'a> {
                fn parse(tokenizer: &mut Tokenizer<'a>) -> ParseResult<Self> {
                    let keyword = stringify!($name).as_bytes();
                    let Some((candidate, rest)) = tokenizer.input.split_at_checked(keyword.len()) else {
                        return Err(ParseError::Expect(concat!("keyword ", stringify!($name)).to_owned(), tokenizer.coord));
                    };
                    if !candidate.eq_ignore_ascii_case(keyword) || rest.first().is_some_and(|c| is_ident_byte(*c)) {
                        return Err(ParseError::Expect(concat!("keyword ", stringify!($name)).to_owned(), tokenizer.coord));
                    }
                    let (content, coord) = tokenizer.split_at(stringify!($name).len());
                    Ok(Self { content, coord })
                }

                #[inline]
                fn coord(&self) -> Coord { self.coord }

                #[inline]
                fn content(&self) -> &[u8] { self.content }
            }
        }
    };
}

keyword!(alter);
keyword!(asc);
keyword!(by);
keyword!(config);
keyword!(create);
keyword!(database);
keyword!(debug);
keyword!(delete);
keyword!(desc);
keyword!(describe);
keyword!(echo);
keyword!(execute);
keyword!(exists);
keyword!(explain);
keyword!(from);
keyword!(get);
keyword!(help);
keyword!(if);
keyword!(into);
keyword!(limit);
keyword!(not);
keyword!(order);
keyword!(put);
keyword!(select);
keyword!(set);
keyword!(table);
keyword!(where);
keyword!(with);

macro_rules! symbol {
    ($name:ident, $value:literal) => {
        paste::paste! {
            pub(crate) struct [<$name:camel>] {
                coord: Coord,
            }

            impl<'a> TokenRule<'a> for [<$name:camel>] {
                fn parse(tokenizer: &mut Tokenizer<'a>) -> ParseResult<Self> {
                    if tokenizer.input.starts_with($value) {
                        let (_, coord) = tokenizer.split_at($value.len());
                        Ok(Self { coord })
                    } else {
                        Err(ParseError::Expect(format!("symbol {}", String::from_utf8_lossy($value)), tokenizer.coord))
                    }
                }

                #[inline]
                fn content(&self) -> &[u8] { $value }

                #[inline]
                fn coord(&self) -> Coord { self.coord }
            }
        }
    };
}

symbol!(Dot, b".");
symbol!(Star, b"*");
symbol!(Comma, b",");
symbol!(Equals, b"=");
symbol!(OpenParen, b"(");
symbol!(CloseParen, b")");

pub(crate) struct Semicolon {
    coord: Coord,
}

impl<'a> TokenRule<'a> for Semicolon {
    fn parse(tokenizer: &mut Tokenizer<'a>) -> ParseResult<Self> {
        let coord = tokenizer.coord();
        if !tokenizer.input.starts_with(b";") && !tokenizer.input.is_empty() {
            return Err(ParseError::Expect("symbol ;".to_owned(), coord));
        }

        if !tokenizer.input.is_empty() {
            tokenizer.split_at(1);
        }
        Ok(Semicolon { coord })
    }

    #[inline]
    fn coord(&self) -> Coord {
        self.coord
    }

    #[inline]
    fn content(&self) -> &[u8] {
        b";"
    }
}

fn is_ident_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-')
}

// An ident must be utf8 encoded.
#[derive(Debug, Clone)]
pub(crate) struct Ident<'a> {
    content: &'a [u8],
    coord: Coord,
}

impl<'a> Ident<'a> {
    #[inline]
    pub fn value(&self) -> &str {
        std::str::from_utf8(self.content).expect("an ident must be utf8 encoded, see Ident::parse")
    }
}

impl<'a> TokenRule<'a> for Ident<'a> {
    fn parse(tokenizer: &mut Tokenizer<'a>) -> ParseResult<Self> {
        let (content, coord) = tokenizer.split_when(|c| !is_ident_byte(c));
        if content.is_empty() {
            return Err(ParseError::Expect("ident [a-zA-Z0-9_]*".to_owned(), coord));
        }
        if std::str::from_utf8(content).is_err() {
            return Err(ParseError::InvalidEncoding(coord));
        }
        Ok(Self { content, coord })
    }

    #[inline]
    fn coord(&self) -> Coord {
        self.coord
    }

    #[inline]
    fn content(&self) -> &[u8] {
        self.content
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Literal<'a> {
    value: Vec<u8>,
    content: &'a [u8],
    coord: Coord,
}

impl<'a> Literal<'a> {
    pub fn value(&self) -> &[u8] {
        &self.value
    }
}

impl<'a> TokenRule<'a> for Literal<'a> {
    fn parse(tokenizer: &mut Tokenizer<'a>) -> ParseResult<Self> {
        if tokenizer.input.starts_with(b"\"") {
            let mut value = vec![];
            let len = tokenizer.input.len();
            let mut i = 1;
            let mut closed = false;
            while i < len {
                match tokenizer.input[i] {
                    b'\\' => {
                        if i + 1 == len {
                            return Err(ParseError::UnexpectedEOS("escape value".to_owned()));
                        }
                        match tokenizer.input[i + 1] {
                            b'n' => value.push(b'\n'),
                            b't' => value.push(b'\t'),
                            b'r' => value.push(b'\r'),
                            b' ' => value.push(b' '),
                            b'\\' => value.push(b'\\'),
                            c => {
                                return Err(ParseError::Unknown(
                                    format!("escape value: {}", c),
                                    tokenizer.coord(),
                                ));
                            }
                        }
                        i += 2;
                    }
                    b'"' => {
                        i += 1;
                        closed = true;
                        break;
                    }
                    c => {
                        value.push(c);
                        i += 1;
                    }
                }
            }
            if !closed {
                Err(ParseError::Expect("close \"".to_owned(), tokenizer.coord))
            } else {
                let (content, coord) = tokenizer.split_at(i);
                Ok(Self { value, content, coord })
            }
        } else {
            let (content, coord) =
                tokenizer.split_when(|c| matches!(c, b' ' | b'\t' | b'\r' | b'\n'));
            if content.is_empty() {
                Err(ParseError::Expect("literal".to_owned(), coord))
            } else {
                Ok(Literal { value: Vec::from(content), content, coord })
            }
        }
    }

    fn content(&self) -> &[u8] {
        self.content
    }

    fn coord(&self) -> Coord {
        self.coord
    }
}

macro_rules! Token {
    // keywords
    [asc] =>            { $crate::shell::parser::token::Asc };
    [by] =>             { $crate::shell::parser::token::By };
    [config] =>         { $crate::shell::parser::token::Config };
    [create] =>         { $crate::shell::parser::token::Create };
    [database] =>       { $crate::shell::parser::token::Database };
    [debug] =>          { $crate::shell::parser::token::Debug };
    [delete] =>         { $crate::shell::parser::token::Delete };
    [desc] =>           { $crate::shell::parser::token::Desc };
    [describe] =>       { $crate::shell::parser::token::Describe };
    [echo] =>           { $crate::shell::parser::token::Echo };
    [exists] =>         { $crate::shell::parser::token::Exists };
    [from] =>           { $crate::shell::parser::token::From };
    [get] =>            { $crate::shell::parser::token::Get };
    [help] =>           { $crate::shell::parser::token::Help };
    [if] =>             { $crate::shell::parser::token::If };
    [into] =>           { $crate::shell::parser::token::Into };
    [limit] =>          { $crate::shell::parser::token::Limit };
    [order] =>          { $crate::shell::parser::token::Order };
    [select] =>         { $crate::shell::parser::token::Select };
    [where] =>          { $crate::shell::parser::token::Where };
    [not] =>            { $crate::shell::parser::token::Not };
    [put] =>            { $crate::shell::parser::token::Put };
    [set] =>            { $crate::shell::parser::token::Set };
    [table] =>          { $crate::shell::parser::token::Table };

    // symbols
    [*] =>              { $crate::shell::parser::token::Star };
    [,] =>              { $crate::shell::parser::token::Comma };
    [.] =>              { $crate::shell::parser::token::Dot };
    [;] =>              { $crate::shell::parser::token::Semicolon }; // ; or END

    [ident] =>          { $crate::shell::parser::token::Ident };
    [literal] =>        { $crate::shell::parser::token::Literal };
}

pub(super) use Token;

#[derive(Debug, Clone)]
pub struct Tokenizer<'a> {
    input: &'a [u8],
    coord: Coord,
}

impl<'a> Tokenizer<'a> {
    pub fn new(input: &'a str) -> Self {
        Tokenizer { input: input.as_bytes(), coord: Coord { row: 1, col: 1, pos: 0 } }
    }

    #[inline]
    pub fn coord(&self) -> Coord {
        self.coord
    }

    pub fn peek<T: TokenRule<'a>>(&mut self) -> bool {
        self.clone().next::<T>().is_ok()
    }

    pub fn next<T: TokenRule<'a>>(&mut self) -> ParseResult<T> {
        self.skip_whitespace();
        T::parse(self)
    }

    pub fn comparison(&mut self) -> ParseResult<Comparison> {
        self.skip_whitespace();
        const OPERATORS: &[(&[u8], Comparison)] = &[
            (b"==", Comparison::Eq),
            (b"!=", Comparison::Ne),
            (b"<>", Comparison::Ne),
            (b"<=", Comparison::Le),
            (b">=", Comparison::Ge),
            (b"=", Comparison::Eq),
            (b"<", Comparison::Lt),
            (b">", Comparison::Gt),
        ];
        for &(symbol, comparison) in OPERATORS {
            if self.input.starts_with(symbol) {
                self.split_at(symbol.len());
                return Ok(comparison);
            }
        }
        Err(ParseError::Expect("comparison operator".to_owned(), self.coord))
    }

    pub fn sql_value(&mut self) -> ParseResult<SqlValue> {
        self.skip_whitespace();
        let coord = self.coord;
        let quote = match self.input.first() {
            Some(b'\'' | b'"') => self.input[0],
            _ => {
                let (text, _) = self.split_when(|c| {
                    c.is_ascii_whitespace()
                        || matches!(
                            c,
                            b';' | b',' | b'=' | b'!' | b'<' | b'>' | b'(' | b')' | b'\'' | b'"'
                        )
                });
                if text.is_empty() {
                    return Err(ParseError::Expect("value".to_owned(), coord));
                }
                let text =
                    std::str::from_utf8(text).map_err(|_| ParseError::InvalidEncoding(coord))?;
                return Ok(SqlValue { text: text.to_owned(), quoted: false });
            }
        };

        self.split_at(1);
        let mut value = Vec::new();
        loop {
            let (chunk, _) = self.split_when(|c| c == quote);
            value.extend_from_slice(chunk);
            if self.input.is_empty() {
                return Err(ParseError::Expect(format!("closing {}", char::from(quote)), coord));
            }
            self.split_at(1);
            if self.input.first() != Some(&quote) {
                let text =
                    String::from_utf8(value).map_err(|_| ParseError::InvalidEncoding(coord))?;
                return Ok(SqlValue { text, quoted: true });
            }
            self.split_at(1);
            value.push(quote);
        }
    }

    pub fn has_more(&mut self) -> bool {
        self.skip_whitespace();
        !self.input.is_empty()
    }

    fn split_at(&mut self, pos: usize) -> (&'a [u8], Coord) {
        let coord = self.coord;
        self.coord.col += pos;
        self.coord.pos += pos;
        let (left, right) = self.input.split_at(pos);
        self.input = right;
        (left, coord)
    }

    fn split_when<P>(&mut self, pred: P) -> (&'a [u8], Coord)
    where
        P: Fn(u8) -> bool,
    {
        let n = self.input.len();
        let mut i = 0usize;
        while i < n && !pred(self.input[i]) {
            i += 1;
        }
        let coord = self.coord;
        let content = &self.input[..i];
        self.input = &self.input[i..];
        self.coord.col += i;
        self.coord.pos += i;
        (content, coord)
    }

    fn skip_whitespace(&mut self) {
        let n = self.input.len();
        let mut i = 0usize;
        while i < n {
            match self.input[i] {
                b'\n' => {
                    self.coord.row += 1;
                    self.coord.col = 1;
                }
                b' ' | b'\t' | b'\r' => {
                    self.coord.col += 1;
                }
                _ => {
                    break;
                }
            }
            i += 1;
        }
        self.coord.pos += i;
        self.input = &self.input[i..];
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skip_whitespace() {
        let input = "    ";
        let mut tok = Tokenizer::new(input);
        tok.skip_whitespace();
        assert!(tok.input.is_empty());
    }

    #[test]
    fn parse_semicolon_or_end() {
        {
            let input = "   ;";
            let mut tok = Tokenizer::new(input);
            assert!(tok.next::<Token![;]>().is_ok());
        }

        {
            let input = "   ";
            let mut tok = Tokenizer::new(input);
            assert!(tok.next::<Token![;]>().is_ok());
        }
    }

    #[test]
    fn parse_literal() {
        {
            let input = r#""literal with quotation""#;
            let mut tokenizer = Tokenizer::new(input);
            let tok = tokenizer.next::<Token![literal]>();
            assert!(tok.is_ok());
            assert_eq!(tok.unwrap().value(), b"literal with quotation");
        }

        {
            let input = r#""literal with missing quotation"#;
            let mut tokenizer = Tokenizer::new(input);
            let tok = tokenizer.next::<Token![literal]>();
            assert!(tok.is_err());
        }

        {
            let input = r#"literal-without-quotation"#;
            let mut tokenizer = Tokenizer::new(input);
            let tok = tokenizer.next::<Token![literal]>();
            assert!(tok.is_ok());
            assert_eq!(tok.unwrap().value(), b"literal-without-quotation");
        }

        {
            // espacing
            let input = r#""\n\t\r\ \\""#;
            let mut tokenizer = Tokenizer::new(input);
            let tok = tokenizer.next::<Token![literal]>();
            assert!(tok.is_ok());
            assert_eq!(tok.unwrap().value(), b"\n\t\r \\");
        }
    }
}
