//! Mechanical audit of `hexane`'s Verus Trusted Computing Base (TCB).
//!
//! Together with `src/spec.rs`, this test lets a reviewer inspect the top-level
//! specification without reading all ~60,000 lines of internal proof modules:
//!
//! 1. **Zero proof holes:** No file in `src/` contains `admit(`, `assume(`,
//!    `assume_specification`, or `#[verifier::external]`.
//! 2. **Clean specification boundary:** `src/spec.rs` and `src/spec_proofs.rs`
//!    contain zero `external_body` / `external_type_specification` attributes
//!    and zero `unsafe` blocks, and `src/spec.rs` contains zero proof tactics
//!    (`assert`, `=~=`, `reveal`, `admit`, `assume`).
//! 3. **Audited `unsafe`:** Only the single UTF-8 conversion in `src/lib.rs`
//!    (`String::unpack`, backed by validate-on-load) uses `unsafe`.
//! 4. **Audited `#[verifier::external_body]` & external types:** Every
//!    `#[verifier::external_*]` attribute in `src/` must appear in the
//!    categorized allowlist below (diverging `panic!`/`unreachable!`,
//!    `PackError` formatting, `Vec`/slice primitives, or explicit generic
//!    trait-bridge axioms).
//! 5. **Audited non-`verus!` glue files:** Every non-test `.rs` file in `src/`
//!    that has no `verus!` block must appear in `UNVERIFIED_GLUE_FILES`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// Test/fuzz modules inside `src/` (compiled only under `#[cfg(test)]`).
const TEST_ONLY_MODULES: &[&str] = &["edit_fuzz.rs", "rle/tests.rs", "splice_fuzz.rs", "tests.rs"];

/// Public generic-API / trait-dispatch glue files that intentionally sit
/// outside `verus!` (GATs, `Fn` closures, `IntoIterator`, `RangeBounds`).
const UNVERIFIED_GLUE_FILES: &[&str] = &[
    "bool.rs",
    "codec.rs",
    "delta/decoder.rs",
    "delta/indexed.rs",
    "delta/mod.rs",
    "edit.rs",
    "encoder.rs",
    "encoding.rs",
    "error.rs",
    "load_opts.rs",
    "rle/decoder.rs",
    "rle/load.rs",
    "rle/splice.rs",
    "shift.rs",
];

/// Cold `panic!`, `unreachable!`, and `PackError` constructors marked
/// `#[verifier::external_body]` (Verus does not model `std::fmt` formatting,
/// and diverging cold helpers have `ensures false` or `requires false`).
const EXTERNAL_ERROR_AND_PANIC_HELPERS: &[(&str, &str)] = &[
    ("bool_enc.rs", "too_many_values"),
    ("bool_wire.rs", "bad_format"),
    ("bool_wire.rs", "zero_count"),
    ("bool_wire.rs", "trailing_zero"),
    ("bool_wire.rs", "too_long"),
    ("btree.rs", "out_of_node_ids"),
    ("column_core.rs", "budget_too_small"),
    ("column_core.rs", "poisoned"),
    ("column_core.rs", "too_many_slabs"),
    ("column_core.rs", "out_of_domain"),
    ("column_core.rs", "too_many_deltas"),
    ("column_core.rs", "too_many_items"),
    ("column_core.rs", "unreached"),
    ("cursor.rs", "too_long"),
    ("delta/dedit_core.rs", "too_many_slabs"),
    ("delta/dedit_core.rs", "too_long"),
    ("delta/dedit_core.rs", "out_of_domain"),
    ("delta/dedit_core.rs", "out_of_bounds"),
    ("delta/diter.rs", "past_window"),
    ("delta/stream.rs", "values_too_wide"),
    ("edit_core.rs", "out_of_bounds"),
    ("edit_core.rs", "out_of_domain"),
    ("edit_core.rs", "unreached"),
    ("load_core.rs", "wrong_length"),
    ("load_core.rs", "load_failed"),
    ("prefix_core.rs", "past_window"),
    ("prefix_search.rs", "past_usize"),
    ("raw.rs", "fail"),
    ("raw.rs", "fail_take"),
    ("raw.rs", "fail_seek"),
    ("raw.rs", "splice_oob"),
    ("raw.rs", "splice_too_long"),
    ("raw.rs", "splice_failed"),
    ("raw.rs", "get_oob"),
    ("raw.rs", "get_cross"),
    ("rle/cut.rs", "over_4gib"),
    ("rle/edit.rs", "slab_too_long"),
    ("rle/edit.rs", "null_in_column"),
    ("rle/enc.rs", "too_many_values"),
    ("rle/read.rs", "invalid"),
    ("rle/state.rs", "run_too_long"),
    ("rle/state.rs", "lit_too_long"),
    ("rle/writer.rs", "run_too_long"),
    ("splices.rs", "bad_splices"),
    ("splices.rs", "wrong_columns"),
    ("weights.rs", "sum_overflows"),
    ("weights.rs", "count_overflows"),
    ("weights.rs", "prefix_sum_overflows"),
    ("weights.rs", "delta_sum_overflows"),
    ("weights.rs", "delta_out_of_domain"),
    ("weights.rs", "delta_too_wide"),
    ("weights.rs", "delta_too_long"),
    ("weights.rs", "unreached"),
    ("window.rs", "ranges_out_of_order"),
    ("window.rs", "shift_backwards"),
];

/// External type specifications (`PackError`, `Run`, `Splice`).
const EXTERNAL_TYPE_SPECS: &[(&str, &str)] = &[
    ("rle/model.rs", "ExPackError"),
    ("rle/model.rs", "ExRun"),
    ("splices.rs", "ExSplice"),
];

/// Standard-library `Vec`/slice primitives and unspecified metadata/overflow
/// helpers (`#[verifier::external_body]`).
const EXTERNAL_STD_AND_RUNTIME_HELPERS: &[(&str, &str)] = &[
    ("bool_edit.rs", "take_buf"),
    ("bool_edit.rs", "carry_budget"),
    ("btree.rs", "slab_agg"),
    ("index.rs", "splice_vec"),
    ("index.rs", "ix_weight"),
    ("index.rs", "ix_total"),
    ("raw.rs", "drain_slabs"),
    ("rle/edit.rs", "carry_budget"),
    ("rle/model.rs", "ExPackError"),
    ("rle/writer.rs", "add"),
    ("rle/writer.rs", "splice_bytes"),
    ("rle/writer.rs", "recycle"),
    ("weights.rs", "check_set"),
    ("weights.rs", "check_splice"),
];

/// Explicit algebraic and ordering axioms/bridges on generic Rust types (`Ord`,
/// `PrefixValue::Prefix` `+`/`+=`/`-=`/`Default`/`<=`).
const EXTERNAL_TRAIT_AXIOMS_AND_OPS: &[(&str, &str)] = &[
    ("btree.rs", "axiom_prefix_add"),
    ("btree.rs", "merge"),
    ("btree.rs", "empty"),
    ("btree.rs", "zero_prefix"),
    ("btree.rs", "add_prefix"),
    ("btree.rs", "le_prefix"),
    ("btree.rs", "plus_prefix"),
    ("iter_core.rs", "axiom_at"),
    ("iter_core.rs", "side_of"),
    ("prefix.rs", "default_prefix"),
    ("prefix.rs", "clone_prefix"),
    ("prefix.rs", "add_prefix"),
    ("prefix.rs", "sub_prefix"),
    ("prefix_core.rs", "axiom_prefix_sub"),
];

fn collect_rs_files(dir: &Path, base: &Path, out: &mut Vec<(String, PathBuf)>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .expect("read src dir")
        .map(|e| e.expect("dir entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect_rs_files(&path, base, out);
        } else if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            let rel = path
                .strip_prefix(base)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            out.push((rel, path));
        }
    }
}

/// Strip `//` line comments and string literals on a single line well enough
/// for token/attribute scanning (attributes and keywords never span strings).
fn strip_line_comment(line: &str) -> &str {
    match line.find("//") {
        Some(idx) => &line[..idx],
        None => line,
    }
}

fn find_following_item_name(lines: &[&str], start: usize) -> String {
    for line in lines.iter().skip(start).take(10) {
        let code = strip_line_comment(line);
        for kw in ["fn ", "struct ", "enum ", "trait ", "type "] {
            if let Some(pos) = code.find(kw) {
                let rest = &code[pos + kw.len()..];
                let name: String = rest
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                if !name.is_empty() {
                    return name;
                }
            }
        }
    }
    "<unknown>".to_string()
}

fn contains_call_token(code: &str, ident: &str) -> bool {
    let bytes = code.as_bytes();
    let pat = ident.as_bytes();
    let mut i = 0;
    while i + pat.len() <= bytes.len() {
        if &bytes[i..i + pat.len()] == pat {
            let prev_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let mut after = i + pat.len();
            while after < bytes.len() && bytes[after].is_ascii_whitespace() {
                after += 1;
            }
            let next_ok = after < bytes.len() && bytes[after] == b'(';
            if prev_ok && next_ok {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn contains_word(code: &str, word: &str) -> bool {
    let bytes = code.as_bytes();
    let pat = word.as_bytes();
    let mut i = 0;
    while i + pat.len() <= bytes.len() {
        if &bytes[i..i + pat.len()] == pat {
            let prev_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let next_ok = i + pat.len() == bytes.len()
                || !(bytes[i + pat.len()].is_ascii_alphanumeric() || bytes[i + pat.len()] == b'_');
            if prev_ok && next_ok {
                return true;
            }
        }
        i += 1;
    }
    false
}

#[test]
fn verus_tcb_is_complete_and_free_of_holes() {
    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    collect_rs_files(&src_dir, &src_dir, &mut files);

    let test_only: BTreeSet<&str> = TEST_ONLY_MODULES.iter().copied().collect();
    let expected_unverified: BTreeSet<&str> = UNVERIFIED_GLUE_FILES.iter().copied().collect();

    let mut allowed_external_body = BTreeSet::new();
    for &(f, item) in EXTERNAL_ERROR_AND_PANIC_HELPERS
        .iter()
        .chain(EXTERNAL_STD_AND_RUNTIME_HELPERS.iter())
        .chain(EXTERNAL_TRAIT_AXIOMS_AND_OPS.iter())
    {
        allowed_external_body.insert((f.to_string(), item.to_string()));
    }

    let allowed_external_types: BTreeSet<(String, String)> = EXTERNAL_TYPE_SPECS
        .iter()
        .map(|&(f, item)| (f.to_string(), item.to_string()))
        .collect();

    let mut actual_unverified = BTreeSet::new();
    let mut actual_external_body = BTreeSet::new();
    let mut actual_external_types = BTreeSet::new();
    let mut unsafe_sites = Vec::new();
    let mut holes = Vec::new();

    for (rel, path) in &files {
        if test_only.contains(rel.as_str()) {
            continue;
        }
        let content = fs::read_to_string(path).expect("read source file");
        let lines: Vec<&str> = content.lines().collect();

        // Stop scanning at inline `#[cfg(test)]` module boundaries.
        let mut prod_end = lines.len();
        for (idx, line) in lines.iter().enumerate() {
            if strip_line_comment(line).trim() == "#[cfg(test)]" {
                // Only treat `#[cfg(test)] mod tests` at the bottom of a file as end-of-prod
                if lines
                    .iter()
                    .skip(idx + 1)
                    .take(3)
                    .any(|l| strip_line_comment(l).contains("mod tests {"))
                {
                    prod_end = idx;
                    break;
                }
            }
        }
        let prod_lines = &lines[..prod_end];

        let has_verus = prod_lines
            .iter()
            .any(|l| strip_line_comment(l).contains("verus!"));
        if !has_verus {
            actual_unverified.insert(rel.as_str());
        }

        for (idx, &raw_line) in prod_lines.iter().enumerate() {
            let code = strip_line_comment(raw_line);
            if code.trim().is_empty() {
                continue;
            }

            if contains_call_token(code, "admit") {
                holes.push(format!("{rel}:{}: forbidden `admit(...)`", idx + 1));
            }
            if contains_call_token(code, "assume") {
                holes.push(format!("{rel}:{}: forbidden `assume(...)`", idx + 1));
            }
            if code.contains("assume_specification") {
                holes.push(format!(
                    "{rel}:{}: forbidden `assume_specification`",
                    idx + 1
                ));
            }
            if code.contains("verifier::external")
                && !code.contains("verifier::external_body")
                && !code.contains("verifier::external_type_specification")
            {
                holes.push(format!(
                    "{rel}:{}: forbidden external verifier attribute `{}`",
                    idx + 1,
                    code.trim()
                ));
            }

            if code.contains("verifier::external_body") {
                let item = find_following_item_name(prod_lines, idx + 1);
                if rel == "spec.rs" || rel == "spec_proofs.rs" {
                    holes.push(format!(
                        "{rel}:{}: `external_body` is forbidden in spec modules (`{item}`)",
                        idx + 1
                    ));
                }
                actual_external_body.insert((rel.clone(), item));
            }

            if code.contains("verifier::external_type_specification") {
                let item = find_following_item_name(prod_lines, idx + 1);
                if rel == "spec.rs" || rel == "spec_proofs.rs" {
                    holes.push(format!(
                        "{rel}:{}: `external_type_specification` is forbidden in spec modules (`{item}`)",
                        idx + 1
                    ));
                }
                actual_external_types.insert((rel.clone(), item));
            }

            if contains_word(code, "unsafe") {
                unsafe_sites.push((rel.clone(), idx + 1, code.trim().to_string()));
            }

            // `src/spec.rs` must stay a pure specification without proof tactics.
            if rel == "spec.rs" {
                if contains_call_token(code, "assert") || contains_call_token(code, "reveal") {
                    holes.push(format!(
                        "{rel}:{}: proof tactic in `spec.rs` (move proofs to `spec_proofs.rs`): `{}`",
                        idx + 1,
                        code.trim()
                    ));
                }
                if code.contains("=~=") {
                    holes.push(format!(
                        "{rel}:{}: extensional proof operator `=~=` in `spec.rs`",
                        idx + 1
                    ));
                }
            }
        }
    }

    assert!(
        holes.is_empty(),
        "Verus TCB audit failed:\n  {}",
        holes.join("\n  ")
    );

    // Exactly one `unsafe` block in production code: `String::unpack` in `lib.rs`.
    assert_eq!(
        unsafe_sites.len(),
        1,
        "Expected exactly 1 `unsafe` site in src/ (`String::unpack` in `lib.rs`), found: {unsafe_sites:?}"
    );
    assert!(
        unsafe_sites[0].0 == "lib.rs" && unsafe_sites[0].2.contains("from_utf8_unchecked"),
        "Unexpected `unsafe` site: {:?}",
        unsafe_sites[0]
    );

    // Non-`verus!` files must match the audited glue manifest.
    let unexpected_unverified: Vec<_> =
        actual_unverified.difference(&expected_unverified).collect();
    let stale_unverified: Vec<_> = expected_unverified.difference(&actual_unverified).collect();
    assert!(
        unexpected_unverified.is_empty() && stale_unverified.is_empty(),
        "Unverified glue file manifest mismatch:\n  unexpected without `verus!`: {unexpected_unverified:?}\n  stale in manifest (now has `verus!`): {stale_unverified:?}"
    );

    // `#[verifier::external_body]` items must match the audited TCB allowlist.
    let unexpected_ext: Vec<_> = actual_external_body
        .difference(&allowed_external_body)
        .collect();
    let stale_ext: Vec<_> = allowed_external_body
        .difference(&actual_external_body)
        .collect();
    assert!(
        unexpected_ext.is_empty() && stale_ext.is_empty(),
        "`#[verifier::external_body]` TCB allowlist mismatch:\n  unaudited additions: {unexpected_ext:?}\n  stale entries: {stale_ext:?}"
    );

    // `#[verifier::external_type_specification]` items must match the allowlist.
    let unexpected_types: Vec<_> = actual_external_types
        .difference(&allowed_external_types)
        .collect();
    let stale_types: Vec<_> = allowed_external_types
        .difference(&actual_external_types)
        .collect();
    assert!(
        unexpected_types.is_empty() && stale_types.is_empty(),
        "`#[verifier::external_type_specification]` allowlist mismatch:\n  unaudited additions: {unexpected_types:?}\n  stale entries: {stale_types:?}"
    );
}
