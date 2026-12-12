//! Ported from github.com/grafana/mimir/pkg/util/usage/usage.go.
//!
//! Go's implementation reflects over the registered config structs to find each flag's
//! category/default from struct tags. The Rust port keeps the same rendering contract but
//! consumes the already-registered `mimir_common::usage::FlagEntry` metadata.

use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Category {
    Basic,
    Advanced,
    Experimental,
    Deprecated,
}

#[derive(Debug, Clone)]
pub struct FlagEntry {
    pub name: String,
    pub flag_type: String,
    pub usage: String,
    pub default_value: String,
    pub category: Category,
    pub hidden: bool,
    pub deprecated: bool,
}

#[derive(Debug, Clone, Default)]
pub struct FlagRegistry {
    entries: BTreeMap<String, FlagEntry>,
    order: Vec<String>,
}

impl FlagRegistry {
    pub fn insert(&mut self, entry: FlagEntry) {
        if !self.entries.contains_key(&entry.name) {
            self.order.push(entry.name.clone());
        }
        self.entries.insert(entry.name.clone(), entry);
    }

    pub fn iter(&self) -> impl Iterator<Item = &FlagEntry> {
        self.order.iter().filter_map(|name| self.entries.get(name))
    }
}

/// Prints command-line usage. `print_all` controls whether only basic flags or all flags are
/// included, matching Go's `Usage(printAll, configs...)`.
pub fn usage(print_all: bool, program: &str, registry: &FlagRegistry) -> String {
    let mut out = format!("Usage of {program}:\n");
    for flag in registry.iter() {
        if flag.deprecated || flag.hidden {
            continue;
        }
        if flag.category != Category::Basic && !print_all {
            continue;
        }
        out.push_str("  -");
        out.push_str(&flag.name);
        if !flag.flag_type.is_empty() {
            out.push(' ');
            out.push_str(&flag.flag_type.replace(' ', "-"));
        }
        out.push_str("\n    \t");
        match flag.category {
            Category::Experimental => out.push_str("[experimental] "),
            Category::Deprecated => out.push_str("[deprecated] "),
            _ => {}
        }
        out.push_str(&flag.usage.replace('\n', "\n    \t"));
        if !is_zero_value(&flag.default_value, &flag.flag_type) {
            if flag.flag_type == "string" {
                out.push_str(&format!(" (default {:?})", flag.default_value));
            } else {
                out.push_str(&format!(" (default {})", flag.default_value));
            }
        }
        out.push('\n');
    }
    if !print_all {
        out.push_str("\nTo see all flags, use -help-all\n");
    }
    out
}

fn is_zero_value(value: &str, flag_type: &str) -> bool {
    match flag_type {
        "bool" => value == "false",
        "int" | "uint" | "float" | "duration" => {
            value.parse::<f64>().map(|v| v == 0.0).unwrap_or(false)
                || (flag_type == "duration" && value == "0s")
        }
        "string" => value.is_empty(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(name: &str, category: Category) -> FlagEntry {
        FlagEntry {
            name: name.to_string(),
            flag_type: "string".to_string(),
            usage: "usage".to_string(),
            default_value: String::new(),
            category,
            hidden: false,
            deprecated: false,
        }
    }

    #[test]
    fn usage_filters_by_category_and_renders_defaults() {
        let mut reg = FlagRegistry::default();
        reg.insert(entry("basic.flag", Category::Basic));
        reg.insert(entry("advanced.flag", Category::Advanced));
        let mut experimental = entry("experimental.flag", Category::Experimental);
        experimental.usage = "experimental\nusage".to_string();
        experimental.default_value = "x".to_string();
        reg.insert(experimental);
        let mut hidden = entry("hidden.flag", Category::Advanced);
        hidden.hidden = true;
        reg.insert(hidden);
        let mut deprecated = entry("deprecated.flag", Category::Deprecated);
        deprecated.deprecated = true;
        reg.insert(deprecated);

        let basic = usage(false, "mimir", &reg);
        assert!(basic.starts_with("Usage of mimir:\n"));
        assert!(basic.contains("  -basic.flag string\n    \tusage\n"));
        assert!(!basic.contains("advanced.flag"));
        assert!(basic.ends_with("\nTo see all flags, use -help-all\n"));

        let all = usage(true, "mimir", &reg);
        assert!(all.contains("advanced.flag"));
        assert!(all.contains("[experimental] experimental"));
        assert!(all.contains("usage (default"));
        assert!(!all.contains("hidden.flag"));
        assert!(!all.contains("deprecated.flag"));
        assert!(!all.ends_with("To see all flags, use -help-all\n"));
    }
}
