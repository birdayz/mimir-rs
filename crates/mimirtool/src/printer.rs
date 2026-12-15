//! Ported from github.com/grafana/mimir/pkg/mimirtool/printer/printer.go.

use std::collections::BTreeMap;
use std::io::Write;

use crate::rules::compare::NamespaceChange;
use crate::rules::rwrulefmt::RuleGroup;

mod printer_color;
mod printer_compare;

pub use printer_compare::{print_comparison_result, render_comparison_result};

pub struct Printer {
    disable_color: bool,
}

impl Printer {
    pub fn new(disable_color: bool, force_color: bool, is_tty: bool) -> Self {
        Self {
            disable_color: !force_color && (disable_color || !is_tty),
        }
    }

    /// colorstring.Colorize{Colors: DefaultColors, Reset: true}.Color.
    pub fn colorize(&self, text: &str) -> String {
        const CODES: [(&str, &str); 4] = [
            ("[green]", "\x1b[32m"),
            ("[yellow]", "\x1b[33m"),
            ("[red]", "\x1b[31m"),
            ("[reset]", "\x1b[0m"),
        ];
        let mut out = text.to_string();
        for (code, escape) in CODES {
            out = out.replace(code, if self.disable_color { "" } else { escape });
        }
        if !self.disable_color {
            out.push_str("\x1b[0m");
        }
        out
    }

    /// fmt.Println(p.colorizer.Color(a)).
    pub fn println(&self, text: &str) {
        println!("{}", self.colorize(text));
    }

    /// fmt.Printf(p.colorizer.Color(format), args...): only the format is colorized; each
    /// %v is replaced by the next argument.
    pub fn printf(&self, format: &str, args: &[&str]) {
        print!("{}", self.sprintf(format, args));
    }

    pub fn sprintf(&self, format: &str, args: &[&str]) -> String {
        let format = self.colorize(format);
        let mut out = String::new();
        let mut args = args.iter();
        let mut rest = format.as_str();
        while let Some(at) = rest.find("%v") {
            out.push_str(&rest[..at]);
            out.push_str(args.next().copied().unwrap_or("%!v(MISSING)"));
            rest = &rest[at + 2..];
        }
        out.push_str(rest);
        out
    }

    pub fn print_alertmanager_config(
        &self,
        config: &str,
        templates: &BTreeMap<String, String>,
    ) -> std::io::Result<()> {
        print!("{}", self.render_alertmanager_config(config, templates));
        Ok(())
    }

    /// printer.go PrintAlertmanagerConfig. quick.Highlight output carries no trailing newline;
    /// template bodies are not highlighted (chroma's go-text-template lexer is not ported).
    pub fn render_alertmanager_config(
        &self,
        config: &str,
        templates: &BTreeMap<String, String>,
    ) -> String {
        let mut out = String::new();
        if self.disable_color {
            out.push_str(config);
            out.push('\n');
        } else {
            out.push_str(&printer_color::colorize_yaml(config));
        }
        out.push_str("\nTemplates:\n");
        for (name, template) in templates {
            out.push_str(name);
            out.push_str(":\n");
            out.push_str(template);
            if self.disable_color {
                out.push('\n');
            }
        }
        out
    }

    pub fn render_rule_groups(
        &self,
        groups: &BTreeMap<String, Vec<RuleGroup>>,
    ) -> Result<String, String> {
        let yaml = crate::rules::rwrulefmt::marshal_rule_groups_map(groups)?;
        if self.disable_color {
            Ok(format!("{yaml}\n"))
        } else {
            Ok(printer_color::colorize_yaml(&yaml))
        }
    }

    pub fn print_rule_groups(
        &self,
        groups: &BTreeMap<String, Vec<RuleGroup>>,
    ) -> Result<(), String> {
        print!("{}", self.render_rule_groups(groups)?);
        Ok(())
    }

    pub fn render_rule_group(&self, group: &RuleGroup) -> Result<String, String> {
        let yaml = crate::rules::rwrulefmt::marshal_rule_group(group)?;
        if self.disable_color {
            Ok(format!("{yaml}\n"))
        } else {
            Ok(printer_color::colorize_yaml(&yaml))
        }
    }

    pub fn print_rule_group(&self, group: &RuleGroup) -> Result<(), String> {
        print!("{}", self.render_rule_group(group)?);
        Ok(())
    }

    pub fn print_comparison_result(
        &self,
        results: &[NamespaceChange],
        verbose: bool,
    ) -> Result<(), String> {
        printer_compare::print_comparison_result(self, results, verbose)
    }

    pub fn print_rule_set(
        &self,
        rules: &BTreeMap<String, Vec<RuleGroup>>,
        format: &str,
        writer: &mut dyn Write,
    ) -> std::io::Result<()> {
        let mut items = Vec::new();
        for (namespace, groups) in rules {
            for group in groups {
                items.push((namespace.clone(), group.name.clone()));
            }
        }
        match format {
            "json" => {
                let json = go_json_items(&items);
                if self.disable_color {
                    write!(writer, "{json}")?;
                } else {
                    write!(writer, "{}", printer_color::colorize_json(&json))?;
                }
            }
            "yaml" => {
                let values = items
                    .iter()
                    .map(|(namespace, group)| {
                        let mut item = serde_yaml::Mapping::new();
                        item.insert("namespace".into(), namespace.clone().into());
                        item.insert("rulegroup".into(), group.clone().into());
                        serde_yaml::Value::Mapping(item)
                    })
                    .collect();
                let out = mimir_config::yaml_v3_emit::marshal_struct(&serde_yaml::Value::Sequence(values))
                    .map_err(std::io::Error::other)?;
                if self.disable_color {
                    write!(writer, "{out}")?;
                } else {
                    write!(writer, "{}", printer_color::colorize_yaml(&out))?;
                }
            }
            _ => {
                let ns_width = items
                    .iter()
                    .map(|item| item.0.chars().count())
                    .max()
                    .unwrap_or(0)
                    .max("Namespace".len());
                writeln!(writer, "{:<ns_width$} | Rule Group", "Namespace")?;
                for (namespace, group) in &items {
                    writeln!(writer, "{namespace:<ns_width$} | {group}")?;
                }
            }
        }
        Ok(())
    }
}

/// encoding/json.Marshal of []namespaceAndRuleGroup: a nil slice is "null" and strings are
/// HTML-escaped.
fn go_json_items(items: &[(String, String)]) -> String {
    if items.is_empty() {
        return "null".to_string();
    }
    let values: Vec<serde_json::Value> = items
        .iter()
        .map(|(namespace, group)| serde_json::json!({"namespace": namespace, "rulegroup": group}))
        .collect();
    serde_json::Value::Array(values)
        .to_string()
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule_set(entries: &[(&str, &str)]) -> BTreeMap<String, Vec<RuleGroup>> {
        let mut out: BTreeMap<String, Vec<RuleGroup>> = BTreeMap::new();
        for (namespace, group) in entries {
            out.entry(namespace.to_string()).or_default().push(RuleGroup {
                name: group.to_string(),
                ..Default::default()
            });
        }
        out
    }

    fn render(rules: &BTreeMap<String, Vec<RuleGroup>>, format: &str) -> String {
        let mut out = Vec::new();
        Printer::new(true, false, false)
            .print_rule_set(rules, format, &mut out)
            .unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn empty_rule_set_matches_go_marshal() {
        let empty = BTreeMap::new();
        assert_eq!(render(&empty, "json"), "null");
        assert_eq!(render(&empty, "yaml"), "[]\n");
        assert_eq!(render(&empty, "table"), "Namespace | Rule Group\n");
    }

    #[test]
    fn rule_set_escapes_like_go() {
        let rules = rule_set(&[("true", "a: b"), ("x<y>&", " #g ")]);
        assert_eq!(
            render(&rules, "json"),
            r#"[{"namespace":"true","rulegroup":"a: b"},{"namespace":"x\u003cy\u003e\u0026","rulegroup":" #g "}]"#
        );
        assert_eq!(
            render(&rules, "yaml"),
            "- namespace: \"true\"\n  rulegroup: 'a: b'\n- namespace: x<y>&\n  rulegroup: ' #g '\n"
        );
        assert_eq!(
            render(&rule_set(&[("é", "g")]), "table"),
            "Namespace | Rule Group\né         | g\n"
        );
    }

    #[test]
    fn alertmanager_config_is_highlighted_when_colored() {
        let templates = BTreeMap::from([("a.tmpl".to_string(), r#"{{ define "a" }}x{{ end }}"#.to_string())]);
        let plain = Printer::new(true, false, false).render_alertmanager_config("route: {}\n", &templates);
        assert_eq!(
            plain,
            "route: {}\n\n\nTemplates:\na.tmpl:\n{{ define \"a\" }}x{{ end }}\n"
        );
        let colored = Printer::new(false, true, false).render_alertmanager_config("route: {}\n", &templates);
        assert!(colored.starts_with(&printer_color::colorize_yaml("route: {}\n")));
        assert!(colored.contains(''));
    }

    #[test]
    fn colorstring_resets_after_format() {
        let colored = Printer::new(false, true, false);
        assert_eq!(
            colored.sprintf("[green]+ Namespace: %v\n", &["[red]ns"]),
            "\x1b[32m+ Namespace: \n\x1b[0m".replace("\n\x1b", "[red]ns\n\x1b")
        );
        let plain = Printer::new(true, false, false);
        assert_eq!(plain.sprintf("[green]+ Namespace: %v\n", &["[red]ns"]), "+ Namespace: [red]ns\n");
    }

    #[test]
    fn rule_groups_and_rule_group_disable_color_end_with_blank_line() {
        let plain = Printer::new(true, false, false);
        let groups = rule_set(&[("ns-alpha", "api-rules")]);
        let groups_out = plain.render_rule_groups(&groups).unwrap();
        assert!(
            groups_out.ends_with("\n\n"),
            "expected trailing blank line (Go fmt.Println on YAML): {groups_out:?}"
        );
        let group_out = plain.render_rule_group(&groups["ns-alpha"][0]).unwrap();
        assert!(
            group_out.ends_with("\n\n"),
            "expected trailing blank line (Go fmt.Println on YAML): {group_out:?}"
        );
    }
}
