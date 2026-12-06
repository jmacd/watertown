// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! The wire encoding used by logical leaf hashes. Its bytes are a storage contract.

fn encode_json_string(value: &str, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{09}' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{0c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '\u{00}'..='\u{1f}' => {
                let byte = ch as u8;
                out.push_str("\\u00");
                out.push(HEX[usize::from(byte >> 4)] as char);
                out.push(HEX[usize::from(byte & 0x0f)] as char);
            }
            _ => out.push(ch),
        }
    }
    out.push('"');
}

fn write_value(value: &serde_json::Value, out: &mut String) -> Result<(), String> {
    use serde_json::Value;
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if let Some(value) = n.as_i64() {
                out.push_str(&value.to_string());
            } else if let Some(value) = n.as_u64() {
                out.push_str(&value.to_string());
            } else {
                return Err(format!(
                    "logical attribute number {n} is not an i64 or u64 integer"
                ));
            }
        }
        Value::String(s) => encode_json_string(s, out),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(item, out)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            for (i, key) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                encode_json_string(key, out);
                out.push(':');
                write_value(&map[*key], out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

pub(super) fn object(value: &serde_json::Value) -> Result<String, String> {
    if !value.is_object() {
        return Err(format!(
            "logical attributes must be a JSON object, got {value}"
        ));
    }
    let mut out = String::new();
    write_value(value, &mut out)?;
    Ok(out)
}

pub fn encode_canonical_attributes(json: &str) -> Result<Vec<u8>, String> {
    let value =
        serde_json::from_str(json).map_err(|e| format!("invalid logical attributes JSON: {e}"))?;
    Ok(object(&value)?.into_bytes())
}
