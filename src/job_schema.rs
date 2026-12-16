//! The job-posting extraction schema used by the demo: the console's
//! request panel (`GET /api/job_schema`) and the `extract_job_fields` MCP
//! prompt both read it from here, so the two can't drift apart.
//!
//! Stipend and post-conversion pay are separate fields on purpose. A
//! posting like "₹75k/month stipend, ₹1.5L/month on conversion" has two
//! numbers, and a schema with a single `pay` field invites a model to pick
//! the bigger one.

use serde_json::{Value, json};

pub fn job_schema() -> Value {
    json!({
        "type": "object",
        "required": [
            "title",
            "employment_type",
            "stipend_inr_month",
            "post_conversion_inr_month",
            "work_mode",
            "locations"
        ],
        "properties": {
            "title": { "type": "string" },
            "employment_type": { "enum": ["internship", "full_time", "contract"] },
            "stipend_inr_month": {
                "type": ["integer", "null"],
                "minimum": 0,
                "description": "Monthly pay during an internship, in INR. null if not stated."
            },
            "post_conversion_inr_month": {
                "type": ["integer", "null"],
                "minimum": 0,
                "description": "Monthly pay after conversion to full time (PPO), in INR. Convert LPA to per month (LPA * 100000 / 12). null if not stated."
            },
            "work_mode": { "enum": ["on_site", "remote", "hybrid"] },
            "locations": { "type": "array", "items": { "type": "string" } }
        },
        "additionalProperties": false
    })
}

/// The instructions that go with the schema in the `extract_job_fields`
/// prompt.
pub fn extraction_instructions(posting_text: &str, source_url: Option<&str>) -> String {
    let source = source_url
        .map(|u| format!("Source: {u}\n\n"))
        .unwrap_or_default();
    format!(
        "Extract the fields of this job posting.\n\n\
         Rules:\n\
         - stipend_inr_month is pay during an internship; post_conversion_inr_month is pay after a PPO or conversion. Never put one in the other.\n\
         - Convert LPA (lakh per annum) to INR per month. 1 lakh = 100000.\n\
         - work_mode is hybrid only if the posting says so; a list of cities is not hybrid.\n\
         - List every city in locations.\n\
         - Use null for any pay the posting does not state. Do not guess.\n\
         - Do not infer anything about the candidate (gender, age, caste, religion) from the posting.\n\n\
         {source}Posting:\n{posting_text}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_is_valid_and_a_typical_extraction_passes() {
        let schema = job_schema();
        crate::structured::check_schema(&schema).unwrap();
        let ok = json!({
            "title": "Software Engineer Intern",
            "employment_type": "internship",
            "stipend_inr_month": 75000,
            "post_conversion_inr_month": 150000,
            "work_mode": "on_site",
            "locations": ["Gurugram"]
        });
        crate::structured::validate(&schema, &ok).unwrap();
    }

    #[test]
    fn instructions_include_the_posting_and_source() {
        let p = extraction_instructions("SWE Intern, Pune", Some("https://example.com/j/1"));
        assert!(p.contains("SWE Intern, Pune"));
        assert!(p.contains("Source: https://example.com/j/1"));
        assert!(!extraction_instructions("x", None).contains("Source:"));
    }
}
