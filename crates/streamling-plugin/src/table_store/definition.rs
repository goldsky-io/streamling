use super::*;
use serde_json::Value;

/// Longer values are cut in an error.
const SHOWN_CHARS: usize = 200;

/// Refuses to continue tables stored under the definition `saved` with the
/// definition `current`, the [`TableBackendContext::definition`] of this run.
/// The error says what changed.
///
/// [`TableBackendContext::definition`]: crate::api::table::TableBackendContext::definition
pub fn check_definition(saved: &str, current: &str) -> Result<()> {
    if saved == current {
        return Ok(());
    }
    let mut changes = Vec::new();
    match (serde_json::from_str(saved), serde_json::from_str(current)) {
        (Ok(saved), Ok(current)) => compare("", Some(&saved), Some(&current), &mut changes),
        _ => changes.push("the definition".to_owned()),
    }
    streamling_user_bail!(
        "the stored tables come from another definition of the pipeline: {}. Undo the change, or use a new application ID to replay the input",
        changes.join("; ")
    )
}

fn compare(path: &str, saved: Option<&Value>, current: Option<&Value>, changes: &mut Vec<String>) {
    match (saved, current) {
        (saved, current) if saved == current => {}
        (Some(Value::Object(saved)), Some(Value::Object(current))) => {
            let added = current.keys().filter(|name| !saved.contains_key(*name));
            for name in saved.keys().chain(added) {
                let path = if path.is_empty() {
                    name.clone()
                } else {
                    format!("{path}.{name}")
                };
                compare(&path, saved.get(name), current.get(name), changes);
            }
        }
        (Some(saved), Some(current)) => changes.push(format!(
            "{path} was {}, now {}",
            shown(saved),
            shown(current)
        )),
        (None, Some(_)) => changes.push(format!("{path} is new")),
        (_, None) => changes.push(format!("{path} is gone")),
    }
}

fn shown(value: &Value) -> String {
    let text = value.to_string();
    match text.char_indices().nth(SHOWN_CHARS) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_error_names_what_changed() {
        let saved = r#"{"version":1,"sources":{"a":{"topic":"x"},"b":{}},"transforms":{"t":{"sql":"select 1"}}}"#;
        check_definition(saved, saved).unwrap();
        let current = r#"{"version":1,"sources":{"a":{"topic":"y","filter":"n > 1"}},"transforms":{"t":{"sql":"select 1"},"u":{}}}"#;
        let err = check_definition(saved, current).unwrap_err().to_string();
        assert!(
            err.contains(
                r#": sources.a.topic was "x", now "y"; sources.a.filter is new; sources.b is gone; transforms.u is new. Undo"#
            ),
            "{err}"
        );
        let long = format!(r#"{{"version":"{}"}}"#, "é".repeat(1000));
        let err = check_definition(saved, &long).unwrap_err().to_string();
        assert!(err.len() < 1000, "{err}");
    }
}
