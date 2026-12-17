//! Structured outputs: ask for JSON matching a schema, pull the JSON out of
//! the model's reply, and validate it before anyone downstream trusts it.
//!
//! A reply that does not parse, or parses but breaks the schema, counts as a
//! failed attempt for that backend. The router then falls back to the next
//! candidate, the same way it does for a transport error, and the failure
//! feeds the backend's error rate, so a model that keeps returning malformed
//! JSON loses traffic. It does *not* trip the circuit breaker: the backend is
//! reachable, its output is just wrong.

use serde_json::{Map, Value};

/// Instruction appended to the prompt when a `response_schema` is given.
pub fn instruction(schema: &Value) -> String {
    format!(
        "\n\nRespond with only a JSON value that matches this JSON Schema. \
         No prose, no markdown fences.\nSchema: {}",
        serde_json::to_string(schema).unwrap_or_default()
    )
}

/// Checks that `schema` is itself a valid JSON Schema.
pub fn check_schema(schema: &Value) -> Result<(), String> {
    jsonschema::validator_for(schema)
        .map(|_| ())
        .map_err(|e| format!("invalid response_schema: {e}"))
}

/// Extracts the first JSON value from a model reply. Handles replies wrapped
/// in ```json fences or preceded by a sentence of chatter.
pub fn extract_json(text: &str) -> Option<Value> {
    let t = text.trim();
    if let Ok(v) = serde_json::from_str::<Value>(t) {
        return Some(v);
    }
    // ```json ... ``` or ``` ... ```
    if let Some(start) = t.find("```") {
        let rest = &t[start + 3..];
        let rest = rest.strip_prefix("json").unwrap_or(rest);
        if let Some(end) = rest.find("```")
            && let Ok(v) = serde_json::from_str::<Value>(rest[..end].trim())
        {
            return Some(v);
        }
    }
    // First '{' or '[' to the matching last '}' or ']'.
    for (open, close) in [('{', '}'), ('[', ']')] {
        if let (Some(a), Some(b)) = (t.find(open), t.rfind(close))
            && a < b
            && let Ok(v) = serde_json::from_str::<Value>(&t[a..=b])
        {
            return Some(v);
        }
    }
    None
}

/// Validates `value` against `schema`. Returns up to five readable errors.
pub fn validate(schema: &Value, value: &Value) -> Result<(), Vec<String>> {
    let validator = jsonschema::validator_for(schema).map_err(|e| vec![e.to_string()])?;
    let errors: Vec<String> = validator
        .iter_errors(value)
        .take(5)
        .map(|e| {
            let path = e.instance_path().to_string();
            if path.is_empty() {
                e.to_string()
            } else {
                format!("{path}: {e}")
            }
        })
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// Parses and validates a reply in one step.
pub fn parse_reply(schema: &Value, text: &str) -> Result<Value, String> {
    check_reply(schema, text).map_err(|errs| errs.join("; "))
}

/// Like [`parse_reply`], but keeps the validator's errors separate, so a
/// repair prompt can list them.
pub fn check_reply(schema: &Value, text: &str) -> Result<Value, Vec<String>> {
    let value = extract_json(text).ok_or_else(|| vec!["reply is not JSON".to_string()])?;
    validate(schema, &value)?;
    Ok(value)
}

/// Longest invalid reply quoted back in a repair prompt.
const REPAIR_QUOTE_CHARS: usize = 4_000;

/// The prompt for a repair call: the original prompt (schema instruction
/// included), the reply that failed, and exactly what was wrong with it.
pub fn repair_prompt(prompt: &str, bad_reply: &str, errors: &[String]) -> String {
    let quoted: String = bad_reply.chars().take(REPAIR_QUOTE_CHARS).collect();
    let list = errors
        .iter()
        .map(|e| format!("- {e}"))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "{prompt}\n\nYour previous reply did not match the schema.\n\
         Previous reply:\n{quoted}\n\n\
         Validation errors:\n{list}\n\n\
         Fix only these fields and keep every other field as it was. \
         Respond with only the corrected JSON value."
    )
}

/// Every free-text string the mock backend returns for a schema.
pub const MOCK_STRING: &str = "mock";

/// Builds a minimal value that satisfies a simple schema. Used by the mock
/// backend so structured routing can be demoed without API keys. Covers
/// `type`, `properties`, `required`, `items`, `enum`, `const` and numeric
/// minimums, which is enough for extraction-style schemas.
///
/// The value is meant to look fake, not plausible: every free-text string
/// is `"mock"` (padded or cut to the schema's length limits) and numbers
/// sit at their minimum. The mock never reads the prompt, so it must not
/// produce anything that could pass for an extraction. Enums and consts
/// have to be one of their listed values to validate; they take the first.
pub fn synthesize(schema: &Value) -> Value {
    if let Some(c) = schema.get("const") {
        return c.clone();
    }
    if let Some(first) = schema
        .get("enum")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
    {
        return first.clone();
    }
    let ty = match schema.get("type") {
        Some(Value::String(s)) => s.as_str(),
        // ["string", "null"] and friends: use the first non-null type.
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(Value::as_str)
            .find(|t| *t != "null")
            .unwrap_or("null"),
        _ if schema.get("properties").is_some() => "object",
        _ => "string",
    };
    match ty {
        "object" => {
            let mut out = Map::new();
            if let Some(props) = schema.get("properties").and_then(Value::as_object) {
                for (k, sub) in props {
                    out.insert(k.clone(), synthesize(sub));
                }
            }
            Value::Object(out)
        }
        "array" => {
            let min = schema.get("minItems").and_then(Value::as_u64).unwrap_or(1);
            let item = schema.get("items").map(synthesize).unwrap_or(Value::Null);
            Value::Array((0..min.max(1)).map(|_| item.clone()).collect())
        }
        "integer" => Value::from(schema.get("minimum").and_then(Value::as_i64).unwrap_or(1)),
        "number" => Value::from(schema.get("minimum").and_then(Value::as_f64).unwrap_or(1.0)),
        "boolean" => Value::Bool(true),
        "null" => Value::Null,
        _ => {
            let min = schema.get("minLength").and_then(Value::as_u64).unwrap_or(0) as usize;
            let max = schema
                .get("maxLength")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let mut s = MOCK_STRING.to_string();
            while s.len() < min {
                s.push_str(MOCK_STRING);
            }
            s.truncate(max.unwrap_or(s.len()).max(min).min(s.len()));
            Value::String(s)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn job_schema() -> Value {
        json!({
            "type": "object",
            "required": ["title", "employment_type", "stipend_inr_month"],
            "properties": {
                "title": {"type": "string", "minLength": 2},
                "employment_type": {"enum": ["internship", "full_time"]},
                "stipend_inr_month": {"type": ["integer", "null"], "minimum": 0},
                "locations": {"type": "array", "items": {"type": "string"}}
            },
            "additionalProperties": false
        })
    }

    #[test]
    fn extracts_json_from_fences_and_chatter() {
        assert_eq!(extract_json("{\"a\":1}"), Some(json!({"a":1})));
        assert_eq!(
            extract_json("Sure!\n```json\n{\"a\": 2}\n```"),
            Some(json!({"a":2}))
        );
        assert_eq!(
            extract_json("Here you go: {\"a\": 3} hope that helps"),
            Some(json!({"a":3}))
        );
        assert_eq!(extract_json("no json here"), None);
    }

    #[test]
    fn validation_reports_the_failing_field() {
        let bad =
            json!({"title": "SWE", "employment_type": "contract", "stipend_inr_month": 75000});
        let errs = validate(&job_schema(), &bad).unwrap_err();
        assert!(
            errs.iter().any(|e| e.contains("employment_type")),
            "{errs:?}"
        );
        let ok =
            json!({"title": "SWE", "employment_type": "internship", "stipend_inr_month": 75000});
        assert!(validate(&job_schema(), &ok).is_ok());
    }

    #[test]
    fn synthesized_values_satisfy_their_schema() {
        let v = synthesize(&job_schema());
        assert!(validate(&job_schema(), &v).is_ok(), "{v}");
    }

    #[test]
    fn synthesized_strings_are_obviously_mock() {
        let v = synthesize(&crate::job_schema::job_schema());
        assert_eq!(v["title"], "mock");
        assert_eq!(v["locations"], json!(["mock"]));
        assert_eq!(v["stipend_inr_month"], 0);
        // Length limits still hold: padded with more "mock", or cut short.
        let long = synthesize(&json!({"type": "string", "minLength": 6}));
        assert_eq!(long, "mockmock");
        let short = synthesize(&json!({"type": "string", "maxLength": 2}));
        assert_eq!(short, "mo");
    }

    #[test]
    fn repair_prompt_quotes_the_reply_and_lists_each_error() {
        let bad = r#"{"title": "SWE", "stipend_inr_month": "75k"}"#;
        let errs = check_reply(&job_schema(), bad).unwrap_err();
        let p = repair_prompt("Extract the job.", bad, &errs);
        assert!(p.starts_with("Extract the job."));
        assert!(p.contains(bad));
        assert!(p.contains("/stipend_inr_month"), "{p}");
        assert!(p.contains("Fix only these fields"));
        assert_eq!(
            check_reply(&job_schema(), "nope").unwrap_err(),
            ["reply is not JSON"]
        );
    }

    #[test]
    fn rejects_an_invalid_schema() {
        assert!(check_schema(&json!({"type": 12})).is_err());
        assert!(check_schema(&job_schema()).is_ok());
    }
}
