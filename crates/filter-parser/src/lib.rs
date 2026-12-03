//! BNF grammar:
//!
//! ```text
//! filter         = expression EOF
//! expression     = or
//! or             = and ("OR" WS+ and)*
//! and            = not ("AND" WS+ not)*
//! not            = ("NOT" WS+ not) | primary
//! primary        = (WS* "(" WS* expression WS* ")" WS*) | geoRadius | in | condition | exists | not_exists | to
//! in             = value "IN" WS* "[" value_list "]"
//! condition      = value ("=" | "!=" | ">" | ">=" | "<" | "<=") value
//! exists         = value "EXISTS"
//! not_exists     = value "NOT" WS+ "EXISTS"
//! to             = value value "TO" WS+ value
//! value          = WS* ( word | singleQuoted | doubleQuoted) WS+
//! value_list     = (value ("," value)* ","?)?
//! singleQuoted   = "'" .* all but quotes "'"
//! doubleQuoted   = "\"" .* all but double quotes "\""
//! word           = (alphanumeric | _ | - | .)+
//! geoRadius      = "_geoRadius(" WS* float WS* "," WS* float WS* "," float WS* ")"
//! geoBoundingBox = "_geoBoundingBox([" WS * float WS* "," WS* float WS* "], [" WS* float WS* "," WS* float WS* "]")
//! geoPolygon     = "_geoPolygon([[" WS* float WS* "," WS* float WS* "],+])"
//! ```
//!
//! Other BNF grammar used to handle some specific errors:
//! ```text
//! geoPoint       = WS* "_geoPoint(" (float ",")* ")"
//! ```
//!
//! Specific errors:
//! ================
//! - If a user try to use a geoPoint, as a primary OR as a value we must throw an error.
//! ```text
//! field = _geoPoint(12, 13, 14)
//! field < 12 AND _geoPoint(1, 2)
//! ```
//!
//! - If a user try to use a geoRadius as a value we must throw an error.
//! ```text
//! field = _geoRadius(12, 13, 14)
//! ```
//!

mod condition;
mod constraint;
mod error;
mod value;

use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

pub use condition::{parse_condition, parse_to, Condition};
use condition::{
    parse_contains, parse_exists, parse_is_empty, parse_is_not_empty, parse_is_not_null,
    parse_is_null, parse_not_contains, parse_not_exists, parse_not_starts_with, parse_starts_with,
};
pub use constraint::{
    ConstraintCondition, ConstraintConditionKind, ConstraintTarget, FilterConstraintFuel,
    FilterConstraints,
};
use error::{cut_with_err, ExpectedValueKind, NomErrorExt};
pub use error::{Error, ErrorKind};
use nom::branch::alt;
use nom::bytes::complete::tag;
use nom::character::complete::{char, multispace0};
use nom::combinator::{cut, eof, map, opt};
use nom::multi::{many0, separated_list1};
use nom::number::complete::recognize_float;
use nom::sequence::{delimited, preceded, separated_pair, terminated, tuple};
use nom::Slice as _;
use nom_locate::LocatedSpan;
pub(crate) use value::parse_value;
use value::word_exact;

use crate::condition::parse_vectors_exists;
use crate::error::IResultExt;

pub type Span<'a> = LocatedSpan<&'a str, Arc<String>>;

type IResult<'a, Ret> = nom::IResult<Span<'a>, Ret, Error>;

const MAX_FILTER_DEPTH: usize = 150;

#[derive(Debug, Clone)]
pub struct OwnedSpan {
    original: Arc<String>,
    // points in range of the `original` string
    range: Range<usize>,
}

pub trait TokenLike {
    /// The fragment of the token.
    fn fragment(&self) -> &str;
    /// Returns a new token with the modified fragment.
    fn with_modified_fragment(self, modified_fragment: Option<String>) -> Self;
    /// Modifies the fragment of the token.
    fn modify_fragment(&mut self, new: String);
    /// Returns the span of the token.
    fn span(&self) -> OwnedSpan;

    /// The fragment with escaped double quotes.
    fn escaped_fragment(&self) -> String {
        serde_json::to_string(self.fragment()).unwrap()
    }
}

impl OwnedSpan {
    pub fn from_raw_text(s: String) -> Self {
        Self { range: 0..s.len(), original: Arc::new(s) }
    }

    pub fn fragment(&self) -> &str {
        // Panic: range is in range of the original
        &self.original()[self.range.clone()]
    }

    pub fn original(&self) -> &str {
        self.original.as_str()
    }

    pub fn as_span(&self) -> LocatedSpan<&str> {
        let original_span = LocatedSpan::new(self.original());
        original_span.slice(self.range.clone())
    }
}

impl From<Span<'_>> for OwnedSpan {
    fn from(span: Span) -> Self {
        let offset = span.location_offset();
        let (fragment, extra) = span.into_fragment_and_extra();
        // defensive cropping of end_range to the end of the referenced string and start_range to at most end_range
        // this guarantees that begin_range..end_range is in range of extra
        let end_range = usize::min(extra.len(), offset + fragment.len());
        let begin_range = usize::min(offset, end_range);
        OwnedSpan { original: extra, range: begin_range..end_range }
    }
}

#[derive(Debug, Clone)]
pub struct Token {
    /// The token in the original input, it should be used when possible.
    span: OwnedSpan,
    /// If you need to modify the original input you can use the `modified_fragment` field
    /// to store your modified input.
    modified_fragment: Option<String>,
}

impl PartialEq for Token {
    fn eq(&self, other: &Self) -> bool {
        self.original_fragment() == other.original_fragment()
    }
}

impl Eq for Token {}

impl PartialOrd for Token {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Token {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.original_fragment().cmp(other.original_fragment())
    }
}

impl TokenLike for Token {
    /// Return the fragment of the token.
    /// If the token has been modified, the modified value is returned.
    fn fragment(&self) -> &str {
        self.modified_fragment.as_ref().map_or(self.span.fragment(), |v| v)
    }

    fn with_modified_fragment(self, modified_fragment: Option<String>) -> Self {
        Self { span: self.span, modified_fragment }
    }

    fn modify_fragment(&mut self, new: String) {
        self.modified_fragment = Some(new);
    }

    fn span(&self) -> OwnedSpan {
        self.span.clone()
    }
}

impl Token {
    pub fn from_raw_text(text: String) -> Self {
        Self { span: OwnedSpan::from_raw_text(text), modified_fragment: None }
    }

    /// Returns the original fragment of the token.
    pub fn original_fragment(&self) -> &str {
        self.span.fragment()
    }

    /// Returns the original text of the filter.
    pub fn original(&self) -> &str {
        self.span.original()
    }

    /// Returns the modified value of the token.
    /// This is only useful in the tests. You should always use
    /// the fragment.
    #[cfg(test)]
    pub fn modified_fragment(&self) -> Option<&str> {
        self.modified_fragment.as_deref()
    }

    pub fn to_external_error(&self, error: impl std::string::ToString) -> Error {
        Error::new_from_external(self.span.clone(), error)
    }

    pub fn parse_finite_float(&self) -> Result<f64, Error> {
        let value: f64 = self.fragment().parse().map_err(|e| self.to_external_error(e))?;
        if value.is_finite() {
            Ok(value)
        } else {
            Err(Error::new_from_kind(self.span.clone(), ErrorKind::NonFiniteFloat))
        }
    }
}

impl<T: Into<OwnedSpan>> From<T> for Token {
    fn from(span: T) -> Self {
        Token { span: span.into(), modified_fragment: None }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorFilter {
    Fragment(Token),
    DocumentTemplate,
    UserProvided,
    Regenerate,
    RenderingError,
    EmbeddingError,
    None,
}

impl VectorFilter {
    pub fn into_owned(self) -> VectorFilter {
        match self {
            Self::Fragment(token) => VectorFilter::Fragment(token),
            Self::DocumentTemplate => VectorFilter::DocumentTemplate,
            Self::UserProvided => VectorFilter::UserProvided,
            Self::Regenerate => VectorFilter::Regenerate,
            Self::RenderingError => VectorFilter::RenderingError,
            Self::EmbeddingError => VectorFilter::EmbeddingError,
            Self::None => VectorFilter::None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexFilterCondition {
    Not(Box<Self>),
    Condition { fid: Token, op: Condition },
    In { fid: Token, els: Vec<Token> },
    Or(Vec<Self>),
    And(Vec<Self>),
    VectorExists { fid: Token, embedder: Option<Token>, filter: VectorFilter },
    GeoLowerThan { point: [Token; 2], radius: Token, resolution: Option<Token> },
    GeoBoundingBox { top_right_point: [Token; 2], bottom_left_point: [Token; 2] },
    GeoPolygon { points: Vec<[Token; 2]> },
}

impl IndexFilterCondition {
    pub fn fids(&self, depth: usize) -> impl Iterator<Item = &Token> {
        FidIter { stack: vec![(depth, self)] }
    }

    pub fn from_filter_condition<E, F>(
        condition: FilterCondition,
        on_foreign_filter: &mut F,
    ) -> Result<IndexFilterCondition, E>
    where
        F: FnMut(Token, Box<FilterCondition>) -> Result<IndexFilterCondition, E>,
    {
        match condition {
            FilterCondition::Not(filter) => Self::from_filter_condition(*filter, on_foreign_filter)
                .map(Box::new)
                .map(IndexFilterCondition::Not),
            FilterCondition::Condition { fid, op } => {
                Ok(IndexFilterCondition::Condition { fid, op })
            }
            FilterCondition::In { fid, els } => Ok(IndexFilterCondition::In { fid, els }),
            FilterCondition::Or(filters) => filters
                .into_iter()
                .map(|filter| Self::from_filter_condition(filter, on_foreign_filter))
                .collect::<Result<_, E>>()
                .map(IndexFilterCondition::Or),

            FilterCondition::And(filters) => filters
                .into_iter()
                .map(|filter| Self::from_filter_condition(filter, on_foreign_filter))
                .collect::<Result<_, E>>()
                .map(IndexFilterCondition::And),

            FilterCondition::VectorExists { fid, embedder, filter } => {
                Ok(IndexFilterCondition::VectorExists { fid, embedder, filter })
            }
            FilterCondition::GeoLowerThan { point, radius, resolution } => {
                Ok(IndexFilterCondition::GeoLowerThan { point, radius, resolution })
            }
            FilterCondition::GeoBoundingBox { top_right_point, bottom_left_point } => {
                Ok(IndexFilterCondition::GeoBoundingBox { top_right_point, bottom_left_point })
            }
            FilterCondition::GeoPolygon { points } => {
                Ok(IndexFilterCondition::GeoPolygon { points })
            }
            FilterCondition::Foreign { fid, op } => on_foreign_filter(fid, op),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterCondition {
    Not(Box<Self>),
    Condition { fid: Token, op: Condition },
    In { fid: Token, els: Vec<Token> },
    Or(Vec<Self>),
    And(Vec<Self>),
    VectorExists { fid: Token, embedder: Option<Token>, filter: VectorFilter },
    GeoLowerThan { point: [Token; 2], radius: Token, resolution: Option<Token> },
    GeoBoundingBox { top_right_point: [Token; 2], bottom_left_point: [Token; 2] },
    GeoPolygon { points: Vec<[Token; 2]> },
    Foreign { fid: Token, op: Box<Self> },
}

pub enum TraversedElement<'a> {
    FilterCondition(&'a FilterCondition),
    Condition(&'a Condition),
}

impl FilterCondition {
    pub fn use_contains_operator(&self) -> Option<&Token> {
        match self {
            FilterCondition::Condition { fid: _, op } => match op {
                Condition::GreaterThan(_)
                | Condition::GreaterThanOrEqual(_)
                | Condition::Equal(_)
                | Condition::NotEqual(_)
                | Condition::Null
                | Condition::Empty
                | Condition::Exists
                | Condition::LowerThan(_)
                | Condition::LowerThanOrEqual(_)
                | Condition::Between { .. }
                | Condition::StartsWith { .. } => None,
                Condition::Contains { keyword, word: _ } => Some(keyword),
            },
            FilterCondition::Not(this) => this.use_contains_operator(),
            FilterCondition::Or(seq) | FilterCondition::And(seq) => {
                seq.iter().find_map(|filter| filter.use_contains_operator())
            }
            FilterCondition::VectorExists { .. }
            | FilterCondition::GeoLowerThan { .. }
            | FilterCondition::GeoBoundingBox { .. }
            | FilterCondition::GeoPolygon { .. }
            | FilterCondition::In { .. } => None,
            FilterCondition::Foreign { fid: _, op } => op.use_contains_operator(),
        }
    }

    pub fn use_vector_filter(&self) -> Option<&Token> {
        match self {
            FilterCondition::Condition { .. } => None,
            FilterCondition::Not(this) => this.use_vector_filter(),
            FilterCondition::Or(seq) | FilterCondition::And(seq) => {
                seq.iter().find_map(|filter| filter.use_vector_filter())
            }
            FilterCondition::GeoLowerThan { .. }
            | FilterCondition::GeoBoundingBox { .. }
            | FilterCondition::GeoPolygon { .. }
            | FilterCondition::In { .. } => None,
            FilterCondition::VectorExists { fid, .. } => Some(fid),
            FilterCondition::Foreign { fid: _, op } => op.use_vector_filter(),
        }
    }

    pub fn use_fragment_filter(&self) -> Option<&Token> {
        match self {
            FilterCondition::Condition { .. } => None,
            FilterCondition::Not(this) => this.use_fragment_filter(),
            FilterCondition::Or(seq) | FilterCondition::And(seq) => {
                seq.iter().find_map(|filter| filter.use_fragment_filter())
            }
            FilterCondition::GeoLowerThan { .. }
            | FilterCondition::GeoBoundingBox { .. }
            | FilterCondition::GeoPolygon { .. }
            | FilterCondition::In { .. } => None,
            FilterCondition::VectorExists { fid, filter, .. } => match &filter {
                VectorFilter::Fragment(_) => Some(fid),
                _ => None,
            },
            FilterCondition::Foreign { fid: _, op } => op.use_fragment_filter(),
        }
    }

    pub fn use_field(&self, field: &str) -> Option<&Token> {
        match self {
            FilterCondition::Condition { fid, .. } | FilterCondition::In { fid, .. } => {
                (fid.fragment() == field).then_some(fid)
            }
            FilterCondition::Not(this) => this.use_field(field),
            FilterCondition::Or(seq) | FilterCondition::And(seq) => {
                seq.iter().find_map(|filter| filter.use_field(field))
            }
            FilterCondition::GeoLowerThan { .. }
            | FilterCondition::GeoBoundingBox { .. }
            | FilterCondition::GeoPolygon { .. }
            | FilterCondition::VectorExists { .. } => None,
            FilterCondition::Foreign { fid, op } => {
                (fid.fragment() == field).then_some(fid).or_else(|| op.use_field(field))
            }
        }
    }

    pub fn use_foreign_operator(&self) -> Option<&Token> {
        ForeignFilterIter { stack: vec![(MAX_FILTER_DEPTH, self)] }.next().map(|(fid, _)| fid)
    }

    pub fn list_foreign_filters(&self) -> impl Iterator<Item = (&Token, &FilterCondition)> {
        ForeignFilterIter { stack: vec![(MAX_FILTER_DEPTH, self)] }
    }

    pub fn fids(&self, depth: usize) -> impl Iterator<Item = &Token> {
        FidIter { stack: vec![(depth, self)] }
    }

    /// Returns the first token found at the specified depth, `None` if no token at this depth.
    pub fn token_at_depth(&self, depth: usize) -> Option<&Token> {
        match self {
            FilterCondition::Condition { fid, .. } if depth == 0 => Some(fid),
            FilterCondition::Or(subfilters) => {
                let depth = depth.saturating_sub(1);
                for f in subfilters.iter() {
                    if let Some(t) = f.token_at_depth(depth) {
                        return Some(t);
                    }
                }
                None
            }
            FilterCondition::And(subfilters) => {
                let depth = depth.saturating_sub(1);
                for f in subfilters.iter() {
                    if let Some(t) = f.token_at_depth(depth) {
                        return Some(t);
                    }
                }
                None
            }
            FilterCondition::GeoLowerThan { point: [point, _], .. } if depth == 0 => Some(point),
            _ => None,
        }
    }

    pub fn parse(input: &str) -> Result<Option<Self>, Error> {
        if input.trim().is_empty() {
            return Ok(None);
        }
        let all_input = Arc::new(input.to_string());
        let span = Span::new_extra(input, all_input);
        match parse_filter(span.clone()) {
            Ok((_rem, output)) => Ok(Some(output)),
            Err(nom::Err::Error(e) | nom::Err::Failure(e)) => Err(e),
            Err(nom::Err::Incomplete(needed)) => {
                Err(Error::new_from_kind(span.into(), ErrorKind::Incomplete(needed)))
            }
        }
    }
}

/// Iterator listing the `Foreign` filters of a filter condition.
struct ForeignFilterIter<'a> {
    stack: Vec<(usize, &'a FilterCondition)>,
}

impl<'a> Iterator for ForeignFilterIter<'a> {
    type Item = (&'a Token, &'a FilterCondition);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (depth, current) = self.stack.pop()?;

            match current {
                FilterCondition::Foreign { fid, op } => return Some((fid, op)),

                FilterCondition::Not(next) if depth > 0 => {
                    self.stack.push((depth - 1, next));
                }

                FilterCondition::And(others) | FilterCondition::Or(others) if depth > 0 => {
                    self.stack.extend(std::iter::repeat(depth - 1).zip(others.iter()));
                }

                _ => {}
            }
        }
    }
}

/// Iterator listing the `fids` of a filter condition or an index filter condition.
struct FidIter<'a, T> {
    stack: Vec<(usize, &'a T)>,
}

impl<'a> Iterator for FidIter<'a, FilterCondition> {
    type Item = &'a Token;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (depth, current) = self.stack.pop()?;

            match current {
                FilterCondition::Condition { fid, .. } | FilterCondition::In { fid, .. } => {
                    return Some(fid)
                }

                FilterCondition::Not(next) if depth > 0 => {
                    self.stack.push((depth - 1, next));
                }

                FilterCondition::And(others) | FilterCondition::Or(others) if depth > 0 => {
                    self.stack.extend(std::iter::repeat(depth - 1).zip(others.iter()));
                }

                FilterCondition::Foreign { fid, .. } => return Some(fid),

                _ => {}
            }
        }
    }
}

impl<'a> Iterator for FidIter<'a, IndexFilterCondition> {
    type Item = &'a Token;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (depth, current) = self.stack.pop()?;

            match current {
                IndexFilterCondition::Condition { fid, .. }
                | IndexFilterCondition::In { fid, .. } => return Some(fid),

                IndexFilterCondition::Not(next) if depth > 0 => {
                    self.stack.push((depth - 1, next));
                }

                IndexFilterCondition::And(others) | IndexFilterCondition::Or(others)
                    if depth > 0 =>
                {
                    self.stack.extend(std::iter::repeat(depth - 1).zip(others.iter()));
                }

                _ => {}
            }
        }
    }
}

/// remove OPTIONAL whitespaces before AND after the provided parser.
fn ws<'a, O>(inner: impl FnMut(Span<'a>) -> IResult<O>) -> impl FnMut(Span<'a>) -> IResult<O> {
    delimited(multispace0, inner, multispace0)
}

/// value_list = (value ("," value)* ","?)?
fn parse_value_list<'a, T>(input: Span<'a>) -> IResult<'a, Vec<T>>
where
    T: From<Span<'a>> + TokenLike,
{
    let (input, first_value) = opt(parse_value)(input)?;
    if let Some(first_value) = first_value {
        let value_list_el_parser = preceded(ws(tag(",")), parse_value);

        let (input, mut values) = many0(value_list_el_parser)(input)?;
        let (input, _) = opt(ws(tag(",")))(input)?;
        values.insert(0, first_value);

        Ok((input, values))
    } else {
        Ok((input, vec![]))
    }
}

/// "IN" WS* "[" value_list "]"
fn parse_in_body(input: Span) -> IResult<Vec<Token>> {
    let (input, _) = ws(word_exact("IN"))(input)?;

    // everything after `IN` can be a failure
    let (input, _) = tag("[")(input).map_cut(ErrorKind::InOpeningBracket)?;

    let (input, content) = cut(parse_value_list)(input.clone())?;

    // everything after `IN` can be a failure
    let (input, _) = cut_with_err(ws(tag("]")), |_| {
        if eof::<_, ()>(input.clone()).is_ok() {
            Error::new_from_kind(input.clone().into(), ErrorKind::InClosingBracket)
        } else {
            let expected_value_kind = match parse_value::<Token>(input.clone()) {
                Err(nom::Err::Error(e)) => match e.kind() {
                    ErrorKind::ReservedKeyword(_) => ExpectedValueKind::ReservedKeyword,
                    _ => ExpectedValueKind::Other,
                },
                _ => ExpectedValueKind::Other,
            };
            Error::new_from_kind(
                input.clone().into(),
                ErrorKind::InExpectedValue(expected_value_kind),
            )
        }
    })(input.clone())?;

    Ok((input, content))
}

/// in = value "IN" "[" value_list "]"
fn parse_in(input: Span) -> IResult<FilterCondition> {
    let (input, value) = parse_value(input)?;
    let (input, content) = parse_in_body(input)?;

    let filter = FilterCondition::In { fid: value, els: content };
    Ok((input, filter))
}

/// in = value "NOT" WS* "IN" "[" value_list "]"
fn parse_not_in(input: Span) -> IResult<FilterCondition> {
    let (input, value) = parse_value(input)?;
    let (input, _) = word_exact("NOT")(input)?;
    let (input, content) = parse_in_body(input)?;

    let filter = FilterCondition::Not(Box::new(FilterCondition::In { fid: value, els: content }));
    Ok((input, filter))
}

/// or             = and ("OR" and)
fn parse_or(input: Span, depth: usize) -> IResult<FilterCondition> {
    if depth > MAX_FILTER_DEPTH {
        return Err(nom::Err::Error(Error::new_from_kind(
            input.into(),
            ErrorKind::DepthLimitReached,
        )));
    }
    let (input, first_filter) = parse_and(input, depth + 1)?;
    // if we found a `OR` then we MUST find something next
    let (input, mut ors) =
        many0(preceded(ws(word_exact("OR")), cut(|input| parse_and(input, depth + 1))))(input)?;

    let filter = if ors.is_empty() {
        first_filter
    } else {
        ors.insert(0, first_filter);
        FilterCondition::Or(ors)
    };

    Ok((input, filter))
}

/// and            = not ("AND" not)*
fn parse_and(input: Span, depth: usize) -> IResult<FilterCondition> {
    if depth > MAX_FILTER_DEPTH {
        return Err(nom::Err::Error(Error::new_from_kind(
            input.into(),
            ErrorKind::DepthLimitReached,
        )));
    }
    let (input, first_filter) = parse_not(input, depth + 1)?;
    // if we found a `AND` then we MUST find something next
    let (input, mut ands) =
        many0(preceded(ws(word_exact("AND")), cut(|input| parse_not(input, depth + 1))))(input)?;

    let filter = if ands.is_empty() {
        first_filter
    } else {
        ands.insert(0, first_filter);
        FilterCondition::And(ands)
    };

    Ok((input, filter))
}

/// not            = ("NOT" WS+ not) | primary
/// We can have multiple consecutive not, eg: `NOT NOT channel = mv`.
/// If we parse a `NOT` we MUST parse something behind.
fn parse_not(input: Span, depth: usize) -> IResult<FilterCondition> {
    if depth > MAX_FILTER_DEPTH {
        return Err(nom::Err::Error(Error::new_from_kind(
            input.into(),
            ErrorKind::DepthLimitReached,
        )));
    }
    alt((
        map(
            preceded(ws(word_exact("NOT")), cut(|input| parse_not(input, depth + 1))),
            |e| match e {
                FilterCondition::Not(e) => *e,
                _ => FilterCondition::Not(Box::new(e)),
            },
        ),
        |input| parse_primary(input, depth + 1),
    ))(input)
}

/// foreign      = WS* "_foreign(string WS* "," WS* value WS*)
/// If we parse `_foreign` we MUST parse the rest of the expression.
fn parse_foreign(input: Span, depth: usize) -> IResult<FilterCondition> {
    let (params_span, _) = tuple((multispace0, word_exact("_foreign")))(input.clone())?;

    // if we were able to parse `_foreign` and can't parse the rest of the input we return a failure
    delimited(char('('), ws(|input| parse_foreign_operator(input, depth)), char(')'))(params_span)
        .map_cut(ErrorKind::Foreign)
}

fn parse_foreign_operator(input: Span, depth: usize) -> IResult<FilterCondition> {
    let (input, (fid, op)) =
        separated_pair(parse_value, ws(tag(",")), |input| parse_or(input, depth))(input)?;
    Ok((input, FilterCondition::Foreign { fid, op: op.into() }))
}

/// Parse the common framing of a `_geo*(..)` filter function: optional leading
/// whitespace, the literal name, then the parenthesized body parsed by `body`.
/// If the name matches but the body fails, the error is promoted to a failure
/// with the kind produced by `kind` so the caller doesn't need to repeat the
/// pattern. `kind` is a function pointer so the returned parser can be called
/// repeatedly (e.g. inside `alt`).
fn parse_geo_function<'a, F, T>(
    name: &'static str,
    kind: fn() -> ErrorKind<'static>,
    mut body: F,
) -> impl FnMut(Span<'a>) -> IResult<'a, T>
where
    F: FnMut(Span<'a>) -> IResult<'a, T>,
{
    move |input: Span<'a>| {
        // we want to allow space BEFORE the function name but not after
        let (input, _) = tuple((multispace0, word_exact(name)))(input)?;

        // if we were able to parse the name and can't parse the rest of the input we return a failure
        delimited(char('('), &mut body, char(')'))(input).map_cut(kind())
    }
}

/// geoRadius      = WS* "_geoRadius(float WS* "," WS* float WS* "," WS* float)
/// If we parse `_geoRadius` we MUST parse the rest of the expression.
fn parse_geo_radius(input: Span) -> IResult<FilterCondition> {
    let (input, args) = parse_geo_function(
        "_geoRadius",
        || ErrorKind::GeoRadius,
        separated_list1(tag(","), ws(recognize_float)),
    )(input)?;

    if !(3..=4).contains(&args.len()) {
        return Err(Error::failure_from_kind(
            input.into(),
            ErrorKind::GeoRadiusArgumentCount(args.len()),
        ));
    }

    let res = FilterCondition::GeoLowerThan {
        point: [args[0].clone().into(), args[1].clone().into()],
        radius: args[2].clone().into(),
        resolution: args.get(3).cloned().map(Token::from),
    };

    Ok((input, res))
}

/// geoBoundingBox      = WS* "_geoBoundingBox([float WS* "," WS* float WS* "], [float WS* "," WS* float WS* "]")
/// If we parse `_geoBoundingBox` we MUST parse the rest of the expression.
fn parse_geo_bounding_box(input: Span) -> IResult<FilterCondition> {
    let (input, args) = parse_geo_function(
        "_geoBoundingBox",
        || ErrorKind::GeoBoundingBox,
        separated_list1(
            tag(","),
            ws(delimited(char('['), separated_list1(tag(","), ws(recognize_float)), char(']'))),
        ),
    )(input)?;

    if args.len() != 2 {
        return Err(Error::failure_from_kind(input.into(), ErrorKind::GeoBoundingBox));
    }

    if let Some(offending) = args.iter().find(|a| a.len() != 2) {
        let context = offending.first().unwrap_or(&input);
        return Err(Error::failure_from_kind(
            context.clone().into(),
            ErrorKind::GeoCoordinatesNotPair(offending.len()),
        ));
    }

    let res = FilterCondition::GeoBoundingBox {
        top_right_point: [args[0][0].clone().into(), args[0][1].clone().into()],
        bottom_left_point: [args[1][0].clone().into(), args[1][1].clone().into()],
    };
    Ok((input, res))
}

/// geoPolygon     = "_geoPolygon([[" WS* float WS* "," WS* float WS* "],+])"
/// If we parse `_geoPolygon` we MUST parse the rest of the expression.
fn parse_geo_polygon(input: Span) -> IResult<FilterCondition> {
    let (input, args): (_, Vec<Vec<LocatedSpan<_, _>>>) = parse_geo_function(
        "_geoPolygon",
        || ErrorKind::GeoPolygon,
        terminated(
            separated_list1(
                tag(","),
                ws(delimited(char('['), separated_list1(tag(","), ws(recognize_float)), char(']'))),
            ),
            opt(ws(char(','))), // Tolerate trailing comma
        ),
    )(input)?;

    if args.len() < 3 {
        let context = args.last().and_then(|a| a.last()).unwrap_or(&input);
        return Err(Error::failure_from_kind(
            context.clone().into(),
            ErrorKind::GeoPolygonNotEnoughPoints(args.len()),
        ));
    }

    if let Some(offending) = args.iter().find(|a| a.len() != 2) {
        let context = offending.first().unwrap_or(&input);
        return Err(Error::failure_from_kind(
            context.clone().into(),
            ErrorKind::GeoCoordinatesNotPair(offending.len()),
        ));
    }

    let res = FilterCondition::GeoPolygon {
        points: args.into_iter().map(|a| [a[0].clone().into(), a[1].clone().into()]).collect(),
    };
    Ok((input, res))
}

/// geoPoint      = WS* "_geoPoint(float WS* "," WS* float WS* "," WS* float)
fn parse_geo_point(input: Span) -> IResult<FilterCondition> {
    // we want to forbid space BEFORE the _geoPoint but not after
    tuple((
        multispace0,
        tag("_geoPoint"),
        // if we were able to parse `_geoPoint` we are going to return a Failure whatever happens next.
        cut(delimited(char('('), separated_list1(tag(","), ws(recognize_float)), char(')'))),
    ))(input.clone())
    .map_err(|e| {
        e.map(|_| Error::new_from_kind(input.clone().into(), ErrorKind::ReservedGeo("_geoPoint")))
    })?;
    // if we succeeded we still return a `Failure` because geoPoints are not allowed
    Err(Error::failure_from_kind(input.into(), ErrorKind::ReservedGeo("_geoPoint")))
}

/// geoPoint      = WS* "_geoDistance(float WS* "," WS* float WS* "," WS* float)
fn parse_geo_distance(input: Span) -> IResult<FilterCondition> {
    // we want to forbid space BEFORE the _geoDistance but not after
    tuple((
        multispace0,
        tag("_geoDistance"),
        // if we were able to parse `_geoDistance` we are going to return a Failure whatever happens next.
        cut(delimited(char('('), separated_list1(tag(","), ws(recognize_float)), char(')'))),
    ))(input.clone())
    .map_err(|e| {
        e.map(|_| {
            Error::new_from_kind(input.clone().into(), ErrorKind::ReservedGeo("_geoDistance"))
        })
    })?;
    // if we succeeded we still return a `Failure` because `geoDistance` filters are not allowed
    Err(Error::failure_from_kind(input.into(), ErrorKind::ReservedGeo("_geoDistance")))
}

/// geo      = WS* "_geo(float WS* "," WS* float WS* "," WS* float)
fn parse_geo(input: Span) -> IResult<FilterCondition> {
    // we want to forbid space BEFORE the _geo but not after
    tuple((
        multispace0,
        word_exact("_geo"),
        // if we were able to parse `_geo` we are going to return a Failure whatever happens next.
        cut(delimited(char('('), separated_list1(tag(","), ws(recognize_float)), char(')'))),
    ))(input.clone())
    .map_err(|e| {
        e.map(|_| Error::new_from_kind(input.clone().into(), ErrorKind::ReservedGeo("_geo")))
    })?;
    // if we succeeded we still return a `Failure` because `_geo` filter is not allowed
    Err(Error::failure_from_kind(input.into(), ErrorKind::ReservedGeo("_geo")))
}

fn parse_error_reserved_keyword(input: Span) -> IResult<FilterCondition> {
    match parse_condition(input) {
        Ok(result) => Ok(result),
        Err(nom::Err::Error(inner) | nom::Err::Failure(inner)) => match inner.kind() {
            ErrorKind::ExpectedValue(ExpectedValueKind::ReservedKeyword) => {
                Err(nom::Err::Failure(inner))
            }
            _ => Err(nom::Err::Error(inner)),
        },
        Err(e) => Err(e),
    }
}

/// primary        = (WS* "(" WS* expression WS* ")" WS*) | geoRadius | condition | exists | not_exists | to
fn parse_primary(input: Span, depth: usize) -> IResult<FilterCondition> {
    if depth > MAX_FILTER_DEPTH {
        return Err(nom::Err::Error(Error::new_from_kind(
            input.into(),
            ErrorKind::DepthLimitReached,
        )));
    }
    alt((
        // if we find a first parenthesis, then we must parse an expression and find the closing parenthesis
        delimited(
            ws(char('(')),
            cut(|input| parse_expression(input, depth + 1)),
            cut_with_err(ws(char(')')), |c| {
                Error::new_from_kind(
                    input.clone().into(),
                    ErrorKind::MissingClosingDelimiter(c.char()),
                )
            }),
        ),
        // Made a random block of functions because we reached the maximum number of elements per alt
        alt((parse_geo_radius, parse_geo_bounding_box, parse_geo_polygon)),
        parse_in,
        parse_not_in,
        parse_condition,
        parse_is_null,
        parse_is_not_null,
        parse_is_empty,
        parse_is_not_empty,
        alt((parse_vectors_exists, parse_exists, parse_not_exists)),
        parse_to,
        parse_contains,
        parse_not_contains,
        parse_starts_with,
        parse_not_starts_with,
        |input| parse_foreign(input, depth),
        // the next lines are only for error handling and are written at the end to have the less possible performance impact
        parse_geo,
        parse_geo_distance,
        parse_geo_point,
        parse_error_reserved_keyword,
    ))(input.clone())
    // if the inner parsers did not match enough information to return an accurate error
    .map_err(|e| {
        e.map_err(|_| Error::new_from_kind(input.clone().into(), ErrorKind::InvalidPrimary))
    })
}

/// expression     = or
pub fn parse_expression(input: Span, depth: usize) -> IResult<FilterCondition> {
    parse_or(input, depth)
}

/// filter     = expression EOF
pub fn parse_filter(input: Span) -> IResult<FilterCondition> {
    terminated(|input| parse_expression(input, 0), eof)(input)
}

impl std::fmt::Display for IndexFilterCondition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IndexFilterCondition::Not(filter) => {
                write!(f, "NOT ({filter})")
            }
            IndexFilterCondition::Condition { fid, op } => {
                write!(f, "{fid} {op}")
            }
            IndexFilterCondition::In { fid, els } => {
                write!(f, "{fid} IN[")?;
                for el in els {
                    write!(f, "{el}, ")?;
                }
                write!(f, "]")
            }
            IndexFilterCondition::Or(els) => {
                write!(f, "OR[")?;
                for el in els {
                    write!(f, "{el}, ")?;
                }
                write!(f, "]")
            }
            IndexFilterCondition::And(els) => {
                write!(f, "AND[")?;
                for el in els {
                    write!(f, "{el}, ")?;
                }
                write!(f, "]")
            }
            IndexFilterCondition::VectorExists { fid: _, embedder, filter: inner } => {
                write!(f, "_vectors")?;
                if let Some(embedder) = embedder {
                    write!(f, ".{:?}", embedder.fragment())?;
                }
                match inner {
                    VectorFilter::Fragment(fragment) => {
                        write!(f, ".fragments.{:?}", fragment.fragment())?
                    }
                    VectorFilter::DocumentTemplate => write!(f, ".documentTemplate")?,
                    VectorFilter::UserProvided => write!(f, ".userProvided")?,
                    VectorFilter::Regenerate => write!(f, ".regenerate")?,
                    VectorFilter::RenderingError => write!(f, ".renderingError")?,
                    VectorFilter::EmbeddingError => write!(f, ".embeddingError")?,
                    VectorFilter::None => (),
                }
                write!(f, " EXISTS")
            }
            IndexFilterCondition::GeoLowerThan { point, radius, resolution: None } => {
                write!(f, "_geoRadius({}, {}, {})", point[0], point[1], radius)
            }
            IndexFilterCondition::GeoLowerThan { point, radius, resolution: Some(resolution) } => {
                write!(f, "_geoRadius({}, {}, {}, {})", point[0], point[1], radius, resolution)
            }
            IndexFilterCondition::GeoBoundingBox {
                top_right_point: top_left_point,
                bottom_left_point: bottom_right_point,
            } => {
                write!(
                    f,
                    "_geoBoundingBox([{}, {}], [{}, {}])",
                    top_left_point[0],
                    top_left_point[1],
                    bottom_right_point[0],
                    bottom_right_point[1]
                )
            }
            IndexFilterCondition::GeoPolygon { points } => {
                write!(f, "_geoPolygon([")?;
                for point in points {
                    write!(f, "[{}, {}], ", point[0], point[1])?;
                }
                write!(f, "])")
            }
        }
    }
}

impl std::fmt::Display for FilterCondition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FilterCondition::Not(filter) => {
                write!(f, "NOT ({filter})")
            }
            FilterCondition::Condition { fid, op } => {
                write!(f, "{fid} {op}")
            }
            FilterCondition::In { fid, els } => {
                write!(f, "{fid} IN[")?;
                for el in els {
                    write!(f, "{el}, ")?;
                }
                write!(f, "]")
            }
            FilterCondition::Or(els) => {
                write!(f, "OR[")?;
                for el in els {
                    write!(f, "{el}, ")?;
                }
                write!(f, "]")
            }
            FilterCondition::And(els) => {
                write!(f, "AND[")?;
                for el in els {
                    write!(f, "{el}, ")?;
                }
                write!(f, "]")
            }
            FilterCondition::VectorExists { fid: _, embedder, filter: inner } => {
                write!(f, "_vectors")?;
                if let Some(embedder) = embedder {
                    write!(f, ".{:?}", embedder.fragment())?;
                }
                match inner {
                    VectorFilter::Fragment(fragment) => {
                        write!(f, ".fragments.{:?}", fragment.fragment())?
                    }
                    VectorFilter::DocumentTemplate => write!(f, ".documentTemplate")?,
                    VectorFilter::UserProvided => write!(f, ".userProvided")?,
                    VectorFilter::Regenerate => write!(f, ".regenerate")?,
                    VectorFilter::RenderingError => write!(f, ".renderingError")?,
                    VectorFilter::EmbeddingError => write!(f, ".embeddingError")?,
                    VectorFilter::None => (),
                }
                write!(f, " EXISTS")
            }
            FilterCondition::GeoLowerThan { point, radius, resolution: None } => {
                write!(f, "_geoRadius({}, {}, {})", point[0], point[1], radius)
            }
            FilterCondition::GeoLowerThan { point, radius, resolution: Some(resolution) } => {
                write!(f, "_geoRadius({}, {}, {}, {})", point[0], point[1], radius, resolution)
            }
            FilterCondition::GeoBoundingBox {
                top_right_point: top_left_point,
                bottom_left_point: bottom_right_point,
            } => {
                write!(
                    f,
                    "_geoBoundingBox([{}, {}], [{}, {}])",
                    top_left_point[0],
                    top_left_point[1],
                    bottom_right_point[0],
                    bottom_right_point[1]
                )
            }
            FilterCondition::GeoPolygon { points } => {
                write!(f, "_geoPolygon([")?;
                for point in points {
                    write!(f, "[{}, {}], ", point[0], point[1])?;
                }
                write!(f, "])")
            }
            FilterCondition::Foreign { fid, op } => {
                write!(f, "_foreign({fid}, {op})")
            }
        }
    }
}

impl std::fmt::Display for Condition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Condition::GreaterThan(token) => write!(f, "> {token}"),
            Condition::GreaterThanOrEqual(token) => write!(f, ">= {token}"),
            Condition::Equal(token) => write!(f, "= {token}"),
            Condition::NotEqual(token) => write!(f, "!= {token}"),
            Condition::Null => write!(f, "IS NULL"),
            Condition::Empty => write!(f, "IS EMPTY"),
            Condition::Exists => write!(f, "EXISTS"),
            Condition::LowerThan(token) => write!(f, "< {token}"),
            Condition::LowerThanOrEqual(token) => write!(f, "<= {token}"),
            Condition::Between { from, to } => write!(f, "{from} TO {to}"),
            Condition::Contains { word, keyword: _ } => write!(f, "CONTAINS {word}"),
            Condition::StartsWith { word, keyword: _ } => write!(f, "STARTS WITH {word}"),
        }
    }
}

impl std::fmt::Display for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{{{}}}", self.fragment())
    }
}

#[cfg(test)]
pub mod tests {
    use FilterCondition as Fc;

    use super::*;

    /// Create a raw [Token]. You must specify the string that appear BEFORE your element followed by your element
    pub fn rtok<'a>(before: &'a str, value: &'a str) -> Token {
        let all = format!("{before}{value}");
        // if the string is empty we still need to return 1 for the line number
        let lines = if before.is_empty() { 1 } else { before.lines().count() };
        let offset = before.chars().count();
        // we need to set the extra field correctly because it is used while converting to a Token
        unsafe { Span::new_from_raw_offset(offset, lines as u32, value, Arc::new(all)).into() }
    }

    #[track_caller]
    fn p(s: &str) -> impl std::fmt::Display + '_ {
        Fc::parse(s).unwrap().unwrap()
    }

    #[test]
    fn parse_escaped() {
        insta::assert_snapshot!(p(r"title = 'foo\\'"), @r#"{title} = {foo\}"#);
        insta::assert_snapshot!(p(r"title = 'foo\\\\'"), @r#"{title} = {foo\\}"#);
        insta::assert_snapshot!(p(r"title = 'foo\\\\\\'"), @r#"{title} = {foo\\\}"#);
        insta::assert_snapshot!(p(r"title = 'foo\\\\\\\\'"), @r#"{title} = {foo\\\\}"#);
        // but it also works with other sequences
        insta::assert_snapshot!(p(r#"title = 'foo\x20\n\t\"\'"'"#), @"{title} = {foo \n\t\"\'\"}");

        insta::assert_snapshot!(p(r#"_vectors." valid.name  ".fragments."also.. valid! " EXISTS"#), @r#"_vectors." valid.name  ".fragments."also.. valid! " EXISTS"#);
        insta::assert_snapshot!(p("_vectors.\"\n\t\r\\\"\" EXISTS"), @r#"_vectors."\n\t\r\"" EXISTS"#);
    }

    #[test]
    fn parse() {
        // Test equal
        insta::assert_snapshot!(p("channel = Ponce"), @"{channel} = {Ponce}");
        insta::assert_snapshot!(p("subscribers = 12"), @"{subscribers} = {12}");
        insta::assert_snapshot!(p("channel = 'Mister Mv'"), @"{channel} = {Mister Mv}");
        insta::assert_snapshot!(p("channel = \"Mister Mv\""), @"{channel} = {Mister Mv}");
        insta::assert_snapshot!(p("'dog race' = Borzoi"), @"{dog race} = {Borzoi}");
        insta::assert_snapshot!(p("\"dog race\" = Chusky"), @"{dog race} = {Chusky}");
        insta::assert_snapshot!(p("\"dog race\" = \"Bernese Mountain\""), @"{dog race} = {Bernese Mountain}");
        insta::assert_snapshot!(p("'dog race' = 'Bernese Mountain'"), @"{dog race} = {Bernese Mountain}");
        insta::assert_snapshot!(p("\"dog race\" = 'Bernese Mountain'"), @"{dog race} = {Bernese Mountain}");

        // Test IN
        insta::assert_snapshot!(p("colour IN[]"), @"{colour} IN[]");
        insta::assert_snapshot!(p("colour IN[green]"), @"{colour} IN[{green}, ]");
        insta::assert_snapshot!(p("colour IN[green,]"), @"{colour} IN[{green}, ]");
        insta::assert_snapshot!(p("colour NOT IN[green,blue]"), @"NOT ({colour} IN[{green}, {blue}, ])");
        insta::assert_snapshot!(p(" colour IN [  green , blue , ]"), @"{colour} IN[{green}, {blue}, ]");

        // Test IN + OR/AND/()
        insta::assert_snapshot!(p(" colour IN [green, blue]  AND color = green "), @"AND[{colour} IN[{green}, {blue}, ], {color} = {green}, ]");
        insta::assert_snapshot!(p("NOT (colour IN [green, blue])  AND color = green "), @"AND[NOT ({colour} IN[{green}, {blue}, ]), {color} = {green}, ]");
        insta::assert_snapshot!(p("x = 1 OR NOT (colour IN [green, blue]  OR color = green) "), @"OR[{x} = {1}, NOT (OR[{colour} IN[{green}, {blue}, ], {color} = {green}, ]), ]");

        // Test whitespace start/end
        insta::assert_snapshot!(p(" colour = green "), @"{colour} = {green}");
        insta::assert_snapshot!(p(" (colour = green OR colour = red) "), @"OR[{colour} = {green}, {colour} = {red}, ]");
        insta::assert_snapshot!(p(" colour IN [green, blue]  AND color = green "), @"AND[{colour} IN[{green}, {blue}, ], {color} = {green}, ]");
        insta::assert_snapshot!(p(" colour NOT  IN [green, blue] "), @"NOT ({colour} IN[{green}, {blue}, ])");
        insta::assert_snapshot!(p(" colour IN [green, blue] "), @"{colour} IN[{green}, {blue}, ]");

        // Test conditions
        insta::assert_snapshot!(p("channel != ponce"), @"{channel} != {ponce}");
        insta::assert_snapshot!(p("NOT channel = ponce"), @"NOT ({channel} = {ponce})");
        insta::assert_snapshot!(p("subscribers < 1000"), @"{subscribers} < {1000}");
        insta::assert_snapshot!(p("subscribers > 1000"), @"{subscribers} > {1000}");
        insta::assert_snapshot!(p("subscribers <= 1000"), @"{subscribers} <= {1000}");
        insta::assert_snapshot!(p("subscribers >= 1000"), @"{subscribers} >= {1000}");
        insta::assert_snapshot!(p("subscribers <= 1000"), @"{subscribers} <= {1000}");
        insta::assert_snapshot!(p("subscribers 100 TO 1000"), @"{subscribers} {100} TO {1000}");

        // Test NOT
        insta::assert_snapshot!(p("NOT subscribers < 1000"), @"NOT ({subscribers} < {1000})");
        insta::assert_snapshot!(p("NOT subscribers 100 TO 1000"), @"NOT ({subscribers} {100} TO {1000})");

        // Test NULL + NOT NULL
        insta::assert_snapshot!(p("subscribers IS NULL"), @"{subscribers} IS NULL");
        insta::assert_snapshot!(p("NOT subscribers IS NULL"), @"NOT ({subscribers} IS NULL)");
        insta::assert_snapshot!(p("subscribers IS NOT NULL"), @"NOT ({subscribers} IS NULL)");
        insta::assert_snapshot!(p("NOT subscribers IS NOT NULL"), @"{subscribers} IS NULL");
        insta::assert_snapshot!(p("subscribers  IS   NOT   NULL"), @"NOT ({subscribers} IS NULL)");

        // Test EMPTY + NOT EMPTY
        insta::assert_snapshot!(p("subscribers IS EMPTY"), @"{subscribers} IS EMPTY");
        insta::assert_snapshot!(p("NOT subscribers IS EMPTY"), @"NOT ({subscribers} IS EMPTY)");
        insta::assert_snapshot!(p("subscribers IS NOT EMPTY"), @"NOT ({subscribers} IS EMPTY)");
        insta::assert_snapshot!(p("NOT subscribers IS NOT EMPTY"), @"{subscribers} IS EMPTY");
        insta::assert_snapshot!(p("subscribers  IS   NOT   EMPTY"), @"NOT ({subscribers} IS EMPTY)");

        // Test _vectors EXISTS + _vectors NOT EXITS
        insta::assert_snapshot!(p("_vectors EXISTS"), @"_vectors EXISTS");
        insta::assert_snapshot!(p("_vectors.embedderName EXISTS"), @r#"_vectors."embedderName" EXISTS"#);
        insta::assert_snapshot!(p("_vectors.embedderName.documentTemplate EXISTS"), @r#"_vectors."embedderName".documentTemplate EXISTS"#);
        insta::assert_snapshot!(p("_vectors.embedderName.regenerate EXISTS"), @r#"_vectors."embedderName".regenerate EXISTS"#);
        insta::assert_snapshot!(p("_vectors.embedderName.regenerate EXISTS"), @r#"_vectors."embedderName".regenerate EXISTS"#);
        insta::assert_snapshot!(p("_vectors.embedderName.fragments.fragmentName EXISTS"), @r#"_vectors."embedderName".fragments."fragmentName" EXISTS"#);
        insta::assert_snapshot!(p("  _vectors.embedderName.fragments.fragmentName   EXISTS"), @r#"_vectors."embedderName".fragments."fragmentName" EXISTS"#);
        insta::assert_snapshot!(p("NOT _vectors EXISTS"), @"NOT (_vectors EXISTS)");
        insta::assert_snapshot!(p(" NOT  _vectors   EXISTS"), @"NOT (_vectors EXISTS)");
        insta::assert_snapshot!(p("  _vectors  NOT  EXISTS"), @"NOT (_vectors EXISTS)");

        // Test EXISTS + NOT EXITS
        insta::assert_snapshot!(p("subscribers EXISTS"), @"{subscribers} EXISTS");
        insta::assert_snapshot!(p("NOT subscribers EXISTS"), @"NOT ({subscribers} EXISTS)");
        insta::assert_snapshot!(p("subscribers NOT EXISTS"), @"NOT ({subscribers} EXISTS)");
        insta::assert_snapshot!(p("NOT subscribers NOT EXISTS"), @"{subscribers} EXISTS");
        insta::assert_snapshot!(p("subscribers NOT   EXISTS"), @"NOT ({subscribers} EXISTS)");

        // Test CONTAINS + NOT CONTAINS
        insta::assert_snapshot!(p("subscribers CONTAINS 'hello'"), @"{subscribers} CONTAINS {hello}");
        insta::assert_snapshot!(p("NOT subscribers CONTAINS 'hello'"), @"NOT ({subscribers} CONTAINS {hello})");
        insta::assert_snapshot!(p("subscribers NOT CONTAINS hello"), @"NOT ({subscribers} CONTAINS {hello})");
        insta::assert_snapshot!(p("NOT subscribers NOT CONTAINS 'hello'"), @"{subscribers} CONTAINS {hello}");
        insta::assert_snapshot!(p("subscribers NOT   CONTAINS 'hello'"), @"NOT ({subscribers} CONTAINS {hello})");

        // Test STARTS WITH + NOT STARTS WITH
        insta::assert_snapshot!(p("subscribers STARTS WITH 'hel'"), @"{subscribers} STARTS WITH {hel}");
        insta::assert_snapshot!(p("NOT subscribers STARTS WITH 'hel'"), @"NOT ({subscribers} STARTS WITH {hel})");
        insta::assert_snapshot!(p("subscribers NOT STARTS WITH hel"), @"NOT ({subscribers} STARTS WITH {hel})");
        insta::assert_snapshot!(p("NOT subscribers NOT STARTS WITH 'hel'"), @"{subscribers} STARTS WITH {hel}");
        insta::assert_snapshot!(p("subscribers NOT   STARTS WITH 'hel'"), @"NOT ({subscribers} STARTS WITH {hel})");

        // Test nested NOT
        insta::assert_snapshot!(p("NOT NOT NOT NOT x = 5"), @"{x} = {5}");
        insta::assert_snapshot!(p("NOT NOT (NOT NOT x = 5)"), @"{x} = {5}");

        // Test geo radius
        insta::assert_snapshot!(p("_geoRadius(12, 13, 14)"), @"_geoRadius({12}, {13}, {14})");
        insta::assert_snapshot!(p("NOT _geoRadius(12, 13, 14)"), @"NOT (_geoRadius({12}, {13}, {14}))");
        insta::assert_snapshot!(p("_geoRadius(12,13,14)"), @"_geoRadius({12}, {13}, {14})");
        insta::assert_snapshot!(p("_geoRadius(12,13,14,1000)"), @"_geoRadius({12}, {13}, {14}, {1000})");

        // Test geo bounding box
        insta::assert_snapshot!(p("_geoBoundingBox([12, 13], [14, 15])"), @"_geoBoundingBox([{12}, {13}], [{14}, {15}])");
        insta::assert_snapshot!(p("NOT _geoBoundingBox([12, 13], [14, 15])"), @"NOT (_geoBoundingBox([{12}, {13}], [{14}, {15}]))");
        insta::assert_snapshot!(p("_geoBoundingBox([12,13],[14,15])"), @"_geoBoundingBox([{12}, {13}], [{14}, {15}])");

        // Test geo polygon
        insta::assert_snapshot!(p("_geoPolygon([12, 13], [14, 15], [16, 17])"), @"_geoPolygon([[{12}, {13}], [{14}, {15}], [{16}, {17}], ])");
        insta::assert_snapshot!(p("_geoPolygon([12, 13], [14, 15], [-1.2,2939.2], [1,1])"), @"_geoPolygon([[{12}, {13}], [{14}, {15}], [{-1.2}, {2939.2}], [{1}, {1}], ])");

        // Test OR + AND
        insta::assert_snapshot!(p("channel = ponce AND 'dog race' != 'bernese mountain'"), @"AND[{channel} = {ponce}, {dog race} != {bernese mountain}, ]");
        insta::assert_snapshot!(p("channel = ponce OR 'dog race' != 'bernese mountain'"), @"OR[{channel} = {ponce}, {dog race} != {bernese mountain}, ]");
        insta::assert_snapshot!(p("channel = ponce AND 'dog race' != 'bernese mountain' OR subscribers > 1000"), @"OR[AND[{channel} = {ponce}, {dog race} != {bernese mountain}, ], {subscribers} > {1000}, ]");
        insta::assert_snapshot!(
        p("channel = ponce AND 'dog race' != 'bernese mountain' OR subscribers > 1000 OR colour = red OR colour = blue AND size = 7"),
        @"OR[AND[{channel} = {ponce}, {dog race} != {bernese mountain}, ], {subscribers} > {1000}, {colour} = {red}, AND[{colour} = {blue}, {size} = {7}, ], ]"
        );

        // Test parentheses
        insta::assert_snapshot!(p("channel = ponce AND ( 'dog race' != 'bernese mountain' OR subscribers > 1000 )"), @"AND[{channel} = {ponce}, OR[{dog race} != {bernese mountain}, {subscribers} > {1000}, ], ]");
        insta::assert_snapshot!(p("(channel = ponce AND 'dog race' != 'bernese mountain' OR subscribers > 1000) AND _geoRadius(12, 13, 14)"), @"AND[OR[AND[{channel} = {ponce}, {dog race} != {bernese mountain}, ], {subscribers} > {1000}, ], _geoRadius({12}, {13}, {14}), ]");

        // Test recursion
        // This is the most that is allowed
        insta::assert_snapshot!(
            p("((((((((((((((((((((((((((((((((((((x = 1))))))))))))))))))))))))))))))))))))"),
            @"{x} = {1}"
        );
        insta::assert_snapshot!(
            p("NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT x = 1"),
            @"NOT ({x} = {1})"
        );

        // Confusing keywords
        insta::assert_snapshot!(p(r#"NOT "OR" EXISTS AND "EXISTS" NOT EXISTS"#), @"AND[NOT ({OR} EXISTS), NOT ({EXISTS} EXISTS), ]");

        // Test foreign
        insta::assert_snapshot!(p("_foreign(channel, subscribers = 1000)"), @"_foreign({channel}, {subscribers} = {1000})");
        insta::assert_snapshot!(p("_foreign(channel, channel = ponce AND subscribers > 1000)"), @"_foreign({channel}, AND[{channel} = {ponce}, {subscribers} > {1000}, ])");
        insta::assert_snapshot!(p("_foreign(channel, channel = ponce AND ( 'dog race' != 'bernese mountain' OR subscribers > 1000 ))"), @"_foreign({channel}, AND[{channel} = {ponce}, OR[{dog race} != {bernese mountain}, {subscribers} > {1000}, ], ])");
    }

    #[test]
    fn error() {
        use FilterCondition as Fc;

        fn p(s: &str) -> impl std::fmt::Display + '_ {
            Fc::parse(s).unwrap_err().to_string()
        }

        insta::assert_snapshot!(p("channel = Ponce = 12"), @r###"
        Found unexpected characters at the end of the filter: `= 12`. You probably forgot an `OR` or an `AND` rule.
        17-20 `channel = Ponce = 12`
        "###);

        insta::assert_snapshot!(p("channel =    "), @r###"
        Was expecting a value but instead got nothing.
        14 `channel =    `
        "###);

        insta::assert_snapshot!(p("channel = 🐻"), @r###"
        Was expecting a value but instead got `🐻`.
        11 `channel = 🐻`
        "###);

        insta::assert_snapshot!(p("channel = 🐻 AND followers < 100"), @r###"
        Was expecting a value but instead got `🐻`.
        11 `channel = 🐻 AND followers < 100`
        "###);

        insta::assert_snapshot!(p("'OR'"), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `\'OR\'`.
        1-4 `'OR'`
        "###);

        insta::assert_snapshot!(p("OR"), @r###"
        Was expecting a value but instead got `OR`, which is a reserved keyword. To use `OR` as a field name or a value, surround it by quotes.
        1-2 `OR`
        "###);

        insta::assert_snapshot!(p("channel Ponce"), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `channel Ponce`.
        1-13 `channel Ponce`
        "###);

        insta::assert_snapshot!(p("channel = Ponce OR"), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` but instead got nothing.
        19 `channel = Ponce OR`
        "###);

        insta::assert_snapshot!(p("_geoRadius"), @r###"
        The `_geoRadius` filter must be in the form: `_geoRadius(latitude, longitude, radius, optionalResolution)`.
        11 `_geoRadius`
        "###);

        insta::assert_snapshot!(p("_geoRadius = 12"), @r###"
        The `_geoRadius` filter must be in the form: `_geoRadius(latitude, longitude, radius, optionalResolution)`.
        11-15 `_geoRadius = 12`
        "###);

        insta::assert_snapshot!(p("_geoBoundingBox"), @r###"
        The `_geoBoundingBox` filter expects two pairs of arguments: `_geoBoundingBox([latitude, longitude], [latitude, longitude])`.
        16 `_geoBoundingBox`
        "###);

        insta::assert_snapshot!(p("_geoBoundingBox = 12"), @r###"
        The `_geoBoundingBox` filter expects two pairs of arguments: `_geoBoundingBox([latitude, longitude], [latitude, longitude])`.
        16-20 `_geoBoundingBox = 12`
        "###);

        insta::assert_snapshot!(p("_geoBoundingBox(1.0, 1.0)"), @r###"
        The `_geoBoundingBox` filter expects two pairs of arguments: `_geoBoundingBox([latitude, longitude], [latitude, longitude])`.
        17-25 `_geoBoundingBox(1.0, 1.0)`
        "###);

        insta::assert_snapshot!(p("_geoPolygon([1,2,3])"), @r###"
        The `_geoPolygon` filter expects at least 3 points but only 1 were specified
        18 `_geoPolygon([1,2,3])`
        "###);

        insta::assert_snapshot!(p("_geoPolygon(1,2,3)"), @r###"
        The `_geoPolygon` filter doesn't match the expected format: `_geoPolygon([latitude, longitude], [latitude, longitude])`.
        13-18 `_geoPolygon(1,2,3)`
        "###);

        insta::assert_snapshot!(p("_geoPolygon([1,2],[1,2],[1,2,3])"), @r###"
        Was expecting 2 coordinates but instead found 3.
        26 `_geoPolygon([1,2],[1,2],[1,2,3])`
        "###);

        insta::assert_snapshot!(p("_geoPolygon([1,2],[1,2,3])"), @r###"
        The `_geoPolygon` filter expects at least 3 points but only 2 were specified
        24 `_geoPolygon([1,2],[1,2,3])`
        "###);

        insta::assert_snapshot!(p("_geoPolygon(1)"), @r###"
        The `_geoPolygon` filter doesn't match the expected format: `_geoPolygon([latitude, longitude], [latitude, longitude])`.
        13-14 `_geoPolygon(1)`
        "###);

        insta::assert_snapshot!(p("_geoPolygon([1,2)"), @r###"
        The `_geoPolygon` filter doesn't match the expected format: `_geoPolygon([latitude, longitude], [latitude, longitude])`.
        17 `_geoPolygon([1,2)`
        "###);

        insta::assert_snapshot!(p("_geoPoint(12, 13, 14)"), @r###"
        `_geoPoint` is a reserved keyword and thus can't be used as a filter expression. Use the `_geoRadius(latitude, longitude, distance)` or `_geoBoundingBox([latitude, longitude], [latitude, longitude])` built-in rules to filter on `_geo` coordinates.
        1-21 `_geoPoint(12, 13, 14)`
        "###);

        insta::assert_snapshot!(p("position <= _geoPoint(12, 13, 14)"), @r###"
        `_geoPoint` is a reserved keyword and thus can't be used as a filter expression. Use the `_geoRadius(latitude, longitude, distance)` or `_geoBoundingBox([latitude, longitude], [latitude, longitude])` built-in rules to filter on `_geo` coordinates.
        13-33 `position <= _geoPoint(12, 13, 14)`
        "###);

        insta::assert_snapshot!(p("_geoDistance(12, 13, 14)"), @r###"
        `_geoDistance` is a reserved keyword and thus can't be used as a filter expression. Use the `_geoRadius(latitude, longitude, distance)` or `_geoBoundingBox([latitude, longitude], [latitude, longitude])` built-in rules to filter on `_geo` coordinates.
        1-24 `_geoDistance(12, 13, 14)`
        "###);

        insta::assert_snapshot!(p("position <= _geoDistance(12, 13, 14)"), @r###"
        `_geoDistance` is a reserved keyword and thus can't be used as a filter expression. Use the `_geoRadius(latitude, longitude, distance)` or `_geoBoundingBox([latitude, longitude], [latitude, longitude])` built-in rules to filter on `_geo` coordinates.
        13-36 `position <= _geoDistance(12, 13, 14)`
        "###);

        insta::assert_snapshot!(p("_geo(12, 13, 14)"), @r###"
        `_geo` is a reserved keyword and thus can't be used as a filter expression. Use the `_geoRadius(latitude, longitude, distance)` or `_geoBoundingBox([latitude, longitude], [latitude, longitude])` built-in rules to filter on `_geo` coordinates.
        1-16 `_geo(12, 13, 14)`
        "###);

        insta::assert_snapshot!(p("position <= _geo(12, 13, 14)"), @r###"
        `_geo` is a reserved keyword and thus can't be used as a filter expression. Use the `_geoRadius(latitude, longitude, distance)` or `_geoBoundingBox([latitude, longitude], [latitude, longitude])` built-in rules to filter on `_geo` coordinates.
        13-28 `position <= _geo(12, 13, 14)`
        "###);

        insta::assert_snapshot!(p("position <= _geoRadius(12, 13, 14)"), @r###"
        The `_geoRadius` filter is an operation and can't be used as a value.
        13-34 `position <= _geoRadius(12, 13, 14)`
        "###);

        insta::assert_snapshot!(p("channel = 'ponce"), @r###"
        Expression `\'ponce` is missing the following closing delimiter: `'`.
        11-16 `channel = 'ponce`
        "###);

        insta::assert_snapshot!(p("channel = \"ponce"), @r###"
        Expression `\"ponce` is missing the following closing delimiter: `"`.
        11-16 `channel = "ponce`
        "###);

        insta::assert_snapshot!(p("channel = mv OR (followers >= 1000"), @r###"
        Expression `(followers >= 1000` is missing the following closing delimiter: `)`.
        17-34 `channel = mv OR (followers >= 1000`
        "###);

        insta::assert_snapshot!(p("channel = mv OR followers >= 1000)"), @r###"
        Found unexpected characters at the end of the filter: `)`. You probably forgot an `OR` or an `AND` rule.
        34 `channel = mv OR followers >= 1000)`
        "###);

        insta::assert_snapshot!(p("colour NOT EXIST"), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `colour NOT EXIST`.
        1-16 `colour NOT EXIST`
        "###);

        insta::assert_snapshot!(p("subscribers 100 TO1000"), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `subscribers 100 TO1000`.
        1-22 `subscribers 100 TO1000`
        "###);

        insta::assert_snapshot!(p("channel = ponce ORdog != 'bernese mountain'"), @r###"
        Found unexpected characters at the end of the filter: `ORdog != \'bernese mountain\'`. You probably forgot an `OR` or an `AND` rule.
        17-43 `channel = ponce ORdog != 'bernese mountain'`
        "###);

        insta::assert_snapshot!(p(r###"name = "\x""###), @r###"
        The filter is incomplete and requires Unknown additional bytes to be parsed.
        1-11 `name = "\x"`
        "###);

        insta::assert_snapshot!(p("colour IN blue, green]"), @r###"
        Expected `[` after `IN` keyword.
        11-22 `colour IN blue, green]`
        "###);

        insta::assert_snapshot!(p("colour IN [blue, green, 'blue' > 2]"), @r###"
        Expected only comma-separated field names inside `IN[..]` but instead found `> 2]`.
        32-35 `colour IN [blue, green, 'blue' > 2]`
        "###);

        insta::assert_snapshot!(p("colour IN [blue, green, AND]"), @r###"
        Expected only comma-separated field names inside `IN[..]` but instead found `AND]`.
        25-28 `colour IN [blue, green, AND]`
        "###);

        insta::assert_snapshot!(p("colour IN [blue, green"), @r###"
        Expected matching `]` after the list of field names given to `IN[`
        23 `colour IN [blue, green`
        "###);

        insta::assert_snapshot!(p("colour IN ['blue, green"), @r###"
        Expression `\'blue, green` is missing the following closing delimiter: `'`.
        12-23 `colour IN ['blue, green`
        "###);

        insta::assert_snapshot!(p("x = EXISTS"), @r###"
        Was expecting a value but instead got `EXISTS`, which is a reserved keyword. To use `EXISTS` as a field name or a value, surround it by quotes.
        5-10 `x = EXISTS`
        "###);

        insta::assert_snapshot!(p("AND = 8"), @r###"
        Was expecting a value but instead got `AND`, which is a reserved keyword. To use `AND` as a field name or a value, surround it by quotes.
        1-3 `AND = 8`
        "###);

        insta::assert_snapshot!(p("((((((((((((((((((((((((((((((((((((((((((((((((((x = 1))))))))))))))))))))))))))))))))))))))))))))))))))"), @r###"
        The filter exceeded the maximum depth limit. Try rewriting the filter so that it contains fewer nested conditions.
        38-105 `((((((((((((((((((((((((((((((((((((((((((((((((((x = 1))))))))))))))))))))))))))))))))))))))))))))))))))`
        "###);

        insta::assert_snapshot!(
            p("NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT x = 1"),
            @r###"
        The filter exceeded the maximum depth limit. Try rewriting the filter so that it contains fewer nested conditions.
        597-801 `NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT x = 1`
        "###
        );

        insta::assert_snapshot!(p(r#"_vectors _vectors EXISTS"#), @r###"
        Was expecting an operation like `EXISTS` or `NOT EXISTS` after the vector filter.
        10-24 `_vectors _vectors EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors. embedderName EXISTS"#), @r###"
        Was expecting embedder name but found nothing.
        10 `_vectors. embedderName EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors .embedderName EXISTS"#), @r###"
        Was expecting an operation like `EXISTS` or `NOT EXISTS` after the vector filter.
        10-29 `_vectors .embedderName EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName. EXISTS"#), @r###"
        Was expecting one of `.fragments`, `.userProvided`, `.documentTemplate`, `.regenerate` or nothing, but instead found a point without a valid value.
        22 `_vectors.embedderName. EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors."embedderName EXISTS"#), @r###"
        The quotes in one of the values are inconsistent.
        10-29 `_vectors."embedderName EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors."embedderNam"e EXISTS"#), @r###"
        The vector filter has leftover tokens.
        23-30 `_vectors."embedderNam"e EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName.documentTemplate. EXISTS"#), @r###"
        Was expecting one of `.fragments`, `.userProvided`, `.documentTemplate`, `.regenerate` or nothing, but instead found a point without a valid value.
        39 `_vectors.embedderName.documentTemplate. EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName.fragments EXISTS"#), @r###"
        The vector filter is missing a fragment name.
        32-38 `_vectors.embedderName.fragments EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName.fragments. EXISTS"#), @r###"
        The vector filter's fragment name is invalid.
        33-39 `_vectors.embedderName.fragments. EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName.fragments.test test EXISTS"#), @r###"
        Was expecting an operation like `EXISTS` or `NOT EXISTS` after the vector filter.
        38-48 `_vectors.embedderName.fragments.test test EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName.fragments. test EXISTS"#), @r###"
        The vector filter's fragment name is invalid.
        33-44 `_vectors.embedderName.fragments. test EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName .fragments. test EXISTS"#), @r###"
        Was expecting an operation like `EXISTS` or `NOT EXISTS` after the vector filter.
        23-45 `_vectors.embedderName .fragments. test EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName .fragments.test EXISTS"#), @r###"
        Was expecting an operation like `EXISTS` or `NOT EXISTS` after the vector filter.
        23-44 `_vectors.embedderName .fragments.test EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName.fargments.test EXISTS"#), @r###"
        Was expecting one of `fragments`, `userProvided`, `documentTemplate`, `regenerate` or nothing, but instead found `fargments`. Did you mean `fragments`?
        23-31 `_vectors.embedderName.fargments.test EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName."userProvided" EXISTS"#), @r###"
        Was expecting this part to be unquoted.
        24-35 `_vectors.embedderName."userProvided" EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"_vectors.embedderName.userProvided.fragments.test EXISTS"#), @r###"
        Vector filter can only accept one of `fragments`, `userProvided`, `documentTemplate` or `regenerate`, but found both `userProvided` and `fragments`.
        36-44 `_vectors.embedderName.userProvided.fragments.test EXISTS`
        "###);

        insta::assert_snapshot!(p(r#"NOT OR EXISTS AND EXISTS NOT EXISTS"#), @r###"
        Was expecting a value but instead got `OR`, which is a reserved keyword. To use `OR` as a field name or a value, surround it by quotes.
        5-6 `NOT OR EXISTS AND EXISTS NOT EXISTS`
        "###);

        insta::assert_snapshot!(p(r#"value NULL"#), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `value NULL`.
        1-10 `value NULL`
        "###);
        insta::assert_snapshot!(p(r#"value NOT NULL"#), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `value NOT NULL`.
        1-14 `value NOT NULL`
        "###);
        insta::assert_snapshot!(p(r#"value EMPTY"#), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `value EMPTY`.
        1-11 `value EMPTY`
        "###);
        insta::assert_snapshot!(p(r#"value NOT EMPTY"#), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `value NOT EMPTY`.
        1-15 `value NOT EMPTY`
        "###);
        insta::assert_snapshot!(p(r#"value IS"#), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `value IS`.
        1-8 `value IS`
        "###);
        insta::assert_snapshot!(p(r#"value IS NOT"#), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `value IS NOT`.
        1-12 `value IS NOT`
        "###);
        insta::assert_snapshot!(p(r#"value IS EXISTS"#), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `value IS EXISTS`.
        1-15 `value IS EXISTS`
        "###);
        insta::assert_snapshot!(p(r#"value IS NOT EXISTS"#), @r###"
        Was expecting an operation `=`, `!=`, `>=`, `>`, `<=`, `<`, `IN`, `NOT IN`, `TO`, `EXISTS`, `NOT EXISTS`, `IS NULL`, `IS NOT NULL`, `IS EMPTY`, `IS NOT EMPTY`, `CONTAINS`, `NOT CONTAINS`, `STARTS WITH`, `NOT STARTS WITH`, `_geoRadius`, `_geoBoundingBox` or `_geoPolygon` at `value IS NOT EXISTS`.
        1-19 `value IS NOT EXISTS`
        "###);
    }

    #[test]
    fn depth() {
        let filter = FilterCondition::parse("account_ids=1 OR account_ids=2 OR account_ids=3 OR account_ids=4 OR account_ids=5 OR account_ids=6").unwrap().unwrap();
        assert!(filter.token_at_depth(1).is_some());
        assert!(filter.token_at_depth(2).is_none());

        let filter = FilterCondition::parse("(account_ids=1 OR (account_ids=2 AND account_ids=3) OR (account_ids=4 AND account_ids=5) OR account_ids=6)").unwrap().unwrap();
        assert!(filter.token_at_depth(2).is_some());
        assert!(filter.token_at_depth(3).is_none());

        let filter = FilterCondition::parse("account_ids=1 OR account_ids=2 AND account_ids=3 OR account_ids=4 AND account_ids=5 OR account_ids=6").unwrap().unwrap();
        assert!(filter.token_at_depth(2).is_some());
        assert!(filter.token_at_depth(3).is_none());
    }

    #[test]
    fn fids() {
        let filter = Fc::parse("field = value").unwrap().unwrap();
        let fids: Vec<_> = filter.fids(MAX_FILTER_DEPTH).collect();
        assert_eq!(fids.len(), 1);
        assert_eq!(fids[0].fragment(), "field");

        let filter = Fc::parse("field IN [1, 2, 3]").unwrap().unwrap();
        let fids: Vec<_> = filter.fids(MAX_FILTER_DEPTH).collect();
        assert_eq!(fids.len(), 1);
        assert_eq!(fids[0].fragment(), "field");

        let filter = Fc::parse("field != value").unwrap().unwrap();
        let fids: Vec<_> = filter.fids(MAX_FILTER_DEPTH).collect();
        assert_eq!(fids.len(), 1);
        assert_eq!(fids[0].fragment(), "field");

        let filter = Fc::parse("field1 = value1 AND field2 = value2").unwrap().unwrap();
        let fids: Vec<_> = filter.fids(MAX_FILTER_DEPTH).collect();
        assert_eq!(fids.len(), 2);
        assert!(fids[1].fragment() == "field1");
        assert!(fids[0].fragment() == "field2");

        let filter = Fc::parse("field1 = value1 OR field2 = value2").unwrap().unwrap();
        let fids: Vec<_> = filter.fids(MAX_FILTER_DEPTH).collect();
        assert_eq!(fids.len(), 2);
        assert!(fids[1].fragment() == "field1");
        assert!(fids[0].fragment() == "field2");

        let depth = 1;
        let filter =
            Fc::parse("field1 = value1 AND (field2 = value2 OR field3 = value3)").unwrap().unwrap();
        let fids: Vec<_> = filter.fids(depth).collect();
        assert_eq!(fids.len(), 1);
        assert_eq!(fids[0].fragment(), "field1");
    }

    #[test]
    fn token_from_str() {
        let s = "test string that should not be parsed";
        let token = Token::from_raw_text(s.into());
        assert_eq!(token.fragment(), s);
    }
}
