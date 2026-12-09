//! Spike: a Rust renderer for loglyte's JSON output.
//!
//! `render_json(items)` takes the same batch loglyte buffers -- a list of
//! `(ts, level, logger, message, extra)` tuples -- and returns the JSON-lines
//! payload, byte-compatible with `BaseSink._format_item` for the value types
//! loggers actually pass (str, int, float, bool, None, nested list/dict);
//! anything else falls back to `str(value)`, like `json.dumps(default=str)`.
//!
//! The GIL is held throughout: reading Python objects requires it. That is the
//! central constraint any Rust core for a Python logger runs into.
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

const RESERVED: [&str; 4] = ["timestamp", "level", "logger", "message"];

fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str(r#"\""#),
            '\\' => out.push_str(r"\\"),
            '\n' => out.push_str(r"\n"),
            '\r' => out.push_str(r"\r"),
            '\t' => out.push_str(r"\t"),
            '\u{08}' => out.push_str(r"\b"),
            '\u{0c}' => out.push_str(r"\f"),
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
                // Match json.dumps(ensure_ascii=True).
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.push_str(&format!(r"\u{:04x}", unit));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn push_float(out: &mut String, f: f64) {
    if f.is_nan() {
        out.push_str("NaN");
    } else if f.is_infinite() {
        out.push_str(if f > 0.0 { "Infinity" } else { "-Infinity" });
    } else {
        push_python_repr(out, f);
    }
}

/// Reproduce CPython's `repr(float)`: shortest round-trip digits (ryu gives
/// the same digits), fixed notation for decimal exponents in [-4, 16),
/// otherwise `d.ddde+XX` with at least two exponent digits.
fn push_python_repr(out: &mut String, f: f64) {
    let mut b = ryu::Buffer::new();
    let s = b.format_finite(f);
    let (neg, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s),
    };
    // Split ryu output into significant digits and a decimal exponent such
    // that value = 0.DIGITS * 10^point.
    let (mant, exp) = match s.find('e') {
        Some(i) => (&s[..i], s[i + 1..].parse::<i32>().unwrap()),
        None => (s, 0),
    };
    let (int_part, frac_part) = match mant.find('.') {
        Some(i) => (&mant[..i], &mant[i + 1..]),
        None => (mant, ""),
    };
    let mut digits: String = format!("{int_part}{frac_part}");
    let mut point = int_part.len() as i32 + exp;
    let lead = digits.len() - digits.trim_start_matches('0').len();
    if lead == digits.len() {
        out.push_str(if neg { "-0.0" } else { "0.0" });
        return;
    }
    digits.drain(..lead);
    point -= lead as i32;
    let trimmed = digits.trim_end_matches('0').len();
    digits.truncate(trimmed);

    if neg {
        out.push('-');
    }
    let sci = point - 1; // exponent in d.ddd form
    if (-4..16).contains(&sci) {
        if point <= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat('0').take((-point) as usize));
            out.push_str(&digits);
        } else if (point as usize) >= digits.len() {
            out.push_str(&digits);
            out.extend(std::iter::repeat('0').take(point as usize - digits.len()));
            out.push_str(".0");
        } else {
            out.push_str(&digits[..point as usize]);
            out.push('.');
            out.push_str(&digits[point as usize..]);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if sci < 0 { '-' } else { '+' });
        let e = sci.unsigned_abs();
        if e < 10 {
            out.push('0');
        }
        out.push_str(itoa::Buffer::new().format(e));
    }
}

fn push_value(out: &mut String, v: &Bound<'_, PyAny>) -> PyResult<()> {
    if v.is_none() {
        out.push_str("null");
    } else if let Ok(b) = v.cast::<PyBool>() {
        out.push_str(if b.is_true() { "true" } else { "false" });
    } else if let Ok(s) = v.cast::<PyString>() {
        push_json_str(out, &s.to_cow()?);
    } else if let Ok(i) = v.cast::<PyInt>() {
        match i.extract::<i64>() {
            Ok(n) => out.push_str(itoa::Buffer::new().format(n)),
            Err(_) => out.push_str(&i.str()?.to_cow()?),
        }
    } else if let Ok(f) = v.cast::<PyFloat>() {
        push_float(out, f.value());
    } else if let Ok(d) = v.cast::<PyDict>() {
        out.push('{');
        for (n, (k, val)) in d.iter().enumerate() {
            if n > 0 {
                out.push_str(", ");
            }
            push_json_str(out, &k.str()?.to_cow()?);
            out.push_str(": ");
            push_value(out, &val)?;
        }
        out.push('}');
    } else if let Ok(l) = v.cast::<PyList>() {
        out.push('[');
        for (n, item) in l.iter().enumerate() {
            if n > 0 {
                out.push_str(", ");
            }
            push_value(out, &item)?;
        }
        out.push(']');
    } else {
        push_json_str(out, &v.str()?.to_cow()?);
    }
    Ok(())
}

#[pyfunction]
fn render_json(items: &Bound<'_, PyList>) -> PyResult<String> {
    let mut out = String::with_capacity(items.len() * 160);
    for item in items.iter() {
        let t = item.cast::<PyTuple>()?;
        let ts: f64 = t.get_item(0)?.extract()?;
        out.push_str("{\"timestamp\": ");
        push_float(&mut out, ts);
        out.push_str(", \"level\": ");
        push_json_str(&mut out, &t.get_item(1)?.cast::<PyString>()?.to_cow()?);
        out.push_str(", \"logger\": ");
        push_json_str(&mut out, &t.get_item(2)?.cast::<PyString>()?.to_cow()?);
        out.push_str(", \"message\": ");
        push_json_str(&mut out, &t.get_item(3)?.str()?.to_cow()?);
        let extra = t.get_item(4)?;
        let extra = extra.cast::<PyDict>()?;
        for (k, v) in extra.iter() {
            let key = k.str()?;
            let key = key.to_cow()?;
            out.push_str(", ");
            if RESERVED.contains(&key.as_ref()) {
                push_json_str(&mut out, &format!("extra_{key}"));
            } else {
                push_json_str(&mut out, &key);
            }
            out.push_str(": ");
            push_value(&mut out, &v)?;
        }
        out.push_str("}\n");
    }
    Ok(out)
}

#[pymodule]
fn loglyte_rs(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(render_json, m)?)?;
    Ok(())
}
