//! Reading an event back from JSON text as it was written.
//!
//! Two of `serde_json`'s defaults do not give that. It parses a float
//! approximately, so the last digits of one can change; this crate turns its
//! `float_roundtrip` feature on, because a changed number does not stay in the
//! reader: a transfer writes what it parsed. And it stops at a depth.
//!
//! `serde_json` refuses a text nested past a limit of its own, which is lower
//! than [`crate::event::MAX_DATA_DEPTH`]. What an append accepts every read
//! has to be able to return, so a text holding an event is read through here:
//! by a backend for the column it stored `data` in, and by
//! [`crate::ExportedEvent::from_json_line`] for a line of an exported file.

use serde_json::Value;

/// Parse `text`, which may nest up to `max_depth` levels of object and array.
///
/// `max_depth` has to be one the stack holds, because the parse is recursive
/// and an overflowed stack ends the process rather than the call. That is why
/// the depth is measured first, and a deeper text is an error that was never
/// attempted.
pub fn parse(text: &str, max_depth: usize) -> serde_json::Result<Value> {
    // The ordinary text, and the whole cost of reading one.
    let error = match serde_json::from_str(text) {
        Ok(value) => return Ok(value),
        Err(error) => error,
    };
    if nesting(text) > max_depth {
        return Err(error);
    }

    let mut unlimited = serde_json::Deserializer::from_str(text);
    unlimited.disable_recursion_limit();
    let mut values = unlimited.into_iter::<Value>();
    // One value and nothing after it. Where this parse fails too, its error is
    // the one to report: the depth was allowed, so it says what is wrong.
    match (values.next(), values.next()) {
        (Some(Ok(value)), None) => Ok(value),
        (Some(Err(fault)), _) | (_, Some(Err(fault))) => Err(fault),
        _ => Err(error),
    }
}

/// The deepest `{` or `[` in a JSON text, counted without recursion.
///
/// It reads strings as the parser does, so for a text that breaks off or is
/// malformed it is still no lower than what the parser reaches before it
/// stops.
fn nesting(text: &str) -> usize {
    let (mut depth, mut deepest) = (0usize, 0usize);
    let (mut in_string, mut escaped) = (false, false);
    for byte in text.bytes() {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::MAX_DATA_DEPTH;

    fn arrays(depth: usize) -> String {
        format!("{}{}", "[".repeat(depth), "]".repeat(depth))
    }

    #[test]
    fn nesting_counts_brackets_and_not_the_ones_in_strings() {
        assert_eq!(nesting("1"), 0);
        assert_eq!(nesting(r#"{"a":[1,{"b":2}],"c":{}}"#), 3);
        assert_eq!(nesting(r#"{"a":"[[[[","b":"\"[[","c":"\\"}"#), 1);
    }

    #[test]
    fn a_text_parses_up_to_the_depth_given_and_no_further() {
        // Either side of where `serde_json` stops by itself, and our own end.
        for depth in [1, 127, 128, MAX_DATA_DEPTH] {
            assert!(parse(&arrays(depth), MAX_DATA_DEPTH).is_ok(), "{depth}");
        }
        assert!(parse(&arrays(MAX_DATA_DEPTH + 1), MAX_DATA_DEPTH).is_err());
        // Far past what the stack holds: refused, not attempted.
        assert!(parse(&arrays(1_000_000), MAX_DATA_DEPTH).is_err());
    }

    /// Fails without `float_roundtrip`: the first value alone does, and the
    /// rest are every kind of finite `f64` there is.
    #[test]
    fn a_float_parses_to_the_bits_it_was_written_from() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let arbitrary = std::iter::repeat_with(|| {
            // xorshift64: a fixed sequence, so a failure is the same failure.
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            f64::from_bits(state)
        });
        let known = [985.6906946328695, 0.1, -0.0, f64::MIN_POSITIVE, f64::MAX];
        for written in known
            .into_iter()
            .chain(arbitrary.filter(|f| f.is_finite()).take(10_000))
        {
            let text = serde_json::to_string(&written).unwrap();
            let read = parse(&text, MAX_DATA_DEPTH).unwrap().as_f64().unwrap();
            assert_eq!(read.to_bits(), written.to_bits(), "{text}");
        }
    }

    #[test]
    fn a_malformed_text_is_still_refused() {
        for text in ["", "{", "{} {}", "[1,]", r#"{"a":"#] {
            assert!(parse(text, MAX_DATA_DEPTH).is_err(), "{text:?}");
        }
        let deep = arrays(200);
        assert!(parse(&format!("{deep} 1"), MAX_DATA_DEPTH).is_err());

        // A depth that is allowed is not what a broken text is blamed for.
        let cut = parse(&deep[..deep.len() - 1], MAX_DATA_DEPTH).unwrap_err();
        assert!(cut.is_eof(), "{cut}");
    }
}
