//! Loads every titled `routes.toml`, `pricing.toml`, `guardrails.toml`,
//! `ai_task_types.toml`, `access_policy.toml`, `extensions.toml`, `quotas.toml`,
//! and `harnesses.toml` example in the docs site through the gateway's own parsers
//! and startup validation, so a published config sample that would fail to parse
//! or validate breaks the build.
//! Unknown keys are not caught on tables without `deny_unknown_fields`
//! (`access_policy.toml`, `extensions.toml`, `quotas.toml`, and
//! `[guardrails.<name>.model_armor]` use `deny_unknown_fields`).

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use synapse::ai_task_type::AiTaskTypeTable;
use synapse::guard::{GuardEngine, GuardrailsConfig};
use synapse::pricing::PricingTable;
use synapse::routing::harness_table::HarnessRouteTable;
use synapse::routing::table::RouteTable;
use tap::Tap;

const DOCS_ROOTS: [&str; 2] = [
    "../../docs/docs",
    "../../docs/i18n/es/docusaurus-plugin-content-docs/current",
];

#[derive(Debug)]
struct Snippet {
    file: PathBuf,
    line: usize,
    title: String,
    body: String,
}

fn markdown_files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| entry.path())
                .collect::<Vec<_>>()
                .tap_mut(|paths| paths.sort())
                .into_iter()
                .flat_map(|path| {
                    if path.is_dir() {
                        markdown_files(&path)
                    } else if matches!(
                        path.extension().and_then(|e| e.to_str()),
                        Some("md" | "mdx")
                    ) {
                        vec![path]
                    } else {
                        vec![]
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

fn snippets(file: &Path) -> Vec<Snippet> {
    let text = fs::read_to_string(file).unwrap_or_else(|e| panic!("{}: {e}", file.display()));
    let lines: Vec<&str> = text.lines().collect();
    lines
        .iter()
        .enumerate()
        .filter_map(|(i, line)| {
            let meta = line.trim_start().strip_prefix("```toml")?;
            let title = meta
                .split("title=\"")
                .nth(1)?
                .split('"')
                .next()?
                .to_string();
            // Leading newlines keep TOML error line numbers equal to the markdown file's.
            let body = "\n".repeat(i + 1)
                + &lines[i + 1..]
                    .iter()
                    .take_while(|l| !l.trim_start().starts_with("```"))
                    .copied()
                    .collect::<Vec<_>>()
                    .join("\n");
            Some(Snippet {
                file: file.to_path_buf(),
                line: i + 1,
                title,
                body,
            })
        })
        .collect()
}

fn synthetic_doc_env(body: &str) -> HashMap<String, String> {
    let mut env = HashMap::new();
    let bytes = body.as_bytes();
    let mut i = 0;
    while i + 2 < bytes.len() {
        if bytes[i] == b'$' && bytes[i + 1] == b'$' && bytes[i + 2] == b'{' {
            i += 3;
            continue;
        }
        if bytes[i] == b'$' && bytes[i + 1] == b'{' {
            if let Some(rel_end) = body[i + 2..].find('}') {
                let var = &body[i + 2..i + 2 + rel_end];
                if !var.is_empty() && var.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                    env.insert(var.to_string(), "dummy-doc-token".to_string());
                }
                i += 2 + rel_end + 1;
                continue;
            }
        }
        i += 1;
    }
    env
}

fn parse(
    snippet: &Snippet,
    all: &[Snippet],
    shipped_routes: &RouteTable,
) -> Option<anyhow::Result<()>> {
    match snippet.title.rsplit('/').next()? {
        "routes.toml" => Some(RouteTable::from_toml_str(&snippet.body).map(drop)),
        "pricing.toml" => Some(PricingTable::from_toml_str(&snippet.body).map(drop)),
        "guardrails.toml" => Some(
            GuardrailsConfig::from_toml_str(&snippet.body)
                .and_then(|config| GuardEngine::from_config(&config))
                .map(drop),
        ),
        "ai_task_types.toml" => Some(AiTaskTypeTable::from_toml_str(&snippet.body).map(drop)),
        "access_policy.toml" => {
            Some(synapse::rbac::AccessPolicy::from_toml_str(&snippet.body).map(drop))
        }
        "extensions.toml" => {
            let dummy_env = synthetic_doc_env(&snippet.body);
            Some(
                synapse::extensions::ExtensionChain::from_toml_str_with_env(
                    &snippet.body,
                    &dummy_env,
                )
                .map(drop),
            )
        }
        "quotas.toml" => Some(synapse::quotas::QuotaPolicy::from_toml_str(&snippet.body).map(drop)),
        "harnesses.toml" => {
            let file_routes = all
                .iter()
                .find(|other| {
                    other.file == snippet.file
                        && other.title.rsplit('/').next() == Some("routes.toml")
                })
                .and_then(|other| RouteTable::from_toml_str(&other.body).ok());
            let routes = file_routes.as_ref().unwrap_or(shipped_routes);
            Some(HarnessRouteTable::from_toml_str(&snippet.body, routes).map(drop))
        }
        _ => None,
    }
}

#[test]
fn every_titled_config_example_in_the_docs_parses() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let shipped_routes_raw = fs::read_to_string(manifest.join("config/routes.toml"))
        .expect("shipped config/routes.toml must exist");
    let shipped_routes = RouteTable::from_toml_str(&shipped_routes_raw)
        .expect("shipped config/routes.toml must parse");
    let roots: Vec<PathBuf> = DOCS_ROOTS.iter().map(|root| manifest.join(root)).collect();
    let missing: Vec<String> = roots
        .iter()
        .filter(|dir| !dir.is_dir())
        .map(|dir| dir.display().to_string())
        .collect();
    assert!(missing.is_empty(), "docs roots not found: {missing:?}");
    let all: Vec<Snippet> = roots
        .iter()
        .flat_map(|dir| markdown_files(dir))
        .flat_map(|file| snippets(&file))
        .collect();
    let checked: Vec<(&Snippet, anyhow::Result<()>)> = all
        .iter()
        .filter_map(|s| parse(s, &all, &shipped_routes).map(|result| (s, result)))
        .collect();
    assert!(
        !checked.is_empty(),
        "no titled config examples found under docs/"
    );
    let failures: Vec<String> = checked
        .iter()
        .filter_map(|(s, result)| {
            result
                .as_ref()
                .err()
                .map(|e| format!("{}:{} ({}): {e:#}", s.file.display(), s.line, s.title))
        })
        .collect();
    assert!(
        failures.is_empty(),
        "docs config examples failed to parse:\n{}",
        failures.join("\n")
    );
}
