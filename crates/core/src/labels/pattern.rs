//! Folder-name label patterns such as `{split}/{class}/**`.
//!
//! A pattern matches the directories of a file entry's path relative to the
//! snapshot root. The file name is never matched or captured.

use std::collections::HashSet;
use std::fmt;

use crate::error::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Component {
    /// `{name}`: captures one directory name.
    Capture(String),
    /// `*`: skips one directory.
    Skip,
    /// A literal directory name, matched byte for byte.
    Literal(Vec<u8>),
}

/// A parsed label pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelPattern {
    source: String,
    components: Vec<Component>,
    /// Whether the pattern ends in `**` (any depth below the components).
    globstar: bool,
}

/// The outcome of matching a pattern against a path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathMatch {
    NoMatch,
    /// `(scheme, value)` pairs in pattern order.
    Labels(Vec<(String, String)>),
    /// A captured directory name is not valid UTF-8.
    NotUtf8 {
        component: Vec<u8>,
    },
}

fn bad(pattern: &str, why: &str) -> Error {
    Error::Config(format!("invalid label pattern {pattern:?}: {why}"))
}

fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl LabelPattern {
    pub fn parse(s: &str) -> Result<LabelPattern> {
        if s.is_empty() {
            return Err(bad(s, "the pattern is empty"));
        }
        let parts: Vec<&str> = s.split('/').collect();
        let last = parts.len() - 1;
        let mut components = Vec::new();
        let mut globstar = false;
        let mut seen = HashSet::new();
        for (i, part) in parts.iter().enumerate() {
            if part.is_empty() {
                return Err(bad(s, "empty path component"));
            }
            if *part == "**" {
                if i != last {
                    return Err(bad(s, "`**` is allowed only as the last component"));
                }
                globstar = true;
            } else if *part == "*" {
                components.push(Component::Skip);
            } else if let Some(inner) = part.strip_prefix('{') {
                let Some(name) = inner.strip_suffix('}') else {
                    return Err(bad(s, "unbalanced `{`"));
                };
                if !valid_name(name) {
                    return Err(bad(
                        s,
                        &format!("`{name}` is not a valid name (use letters, digits, `_`)"),
                    ));
                }
                if !seen.insert(name) {
                    return Err(bad(s, &format!("name `{name}` is used twice")));
                }
                components.push(Component::Capture(name.to_string()));
            } else if part.contains(['{', '}', '*']) {
                return Err(bad(
                    s,
                    &format!("`{part}` mixes a literal with `{{`, `}}` or `*`"),
                ));
            } else {
                components.push(Component::Literal(part.as_bytes().to_vec()));
            }
        }
        if seen.is_empty() {
            return Err(bad(
                s,
                "it has no `{name}` capture, so it would label nothing",
            ));
        }
        Ok(LabelPattern {
            source: s.to_string(),
            components,
            globstar,
        })
    }

    /// Match the directories of `path` (a `/`-separated path relative to the
    /// snapshot root; the last component is the file name and is ignored).
    pub fn match_path(&self, path: &[u8]) -> PathMatch {
        let mut parts: Vec<&[u8]> = path.split(|&b| b == b'/').collect();
        parts.pop();
        let n = self.components.len();
        let depth_ok = if self.globstar {
            parts.len() >= n
        } else {
            parts.len() == n
        };
        if !depth_ok {
            return PathMatch::NoMatch;
        }
        let mut labels = Vec::new();
        let mut bad_utf8: Option<Vec<u8>> = None;
        for (comp, dir) in self.components.iter().zip(&parts) {
            match comp {
                Component::Skip => {}
                Component::Literal(lit) => {
                    if lit.as_slice() != *dir {
                        return PathMatch::NoMatch;
                    }
                }
                Component::Capture(name) => match std::str::from_utf8(dir) {
                    Ok(v) => labels.push((name.clone(), v.to_string())),
                    Err(_) => {
                        bad_utf8.get_or_insert_with(|| dir.to_vec());
                    }
                },
            }
        }
        match bad_utf8 {
            Some(component) => PathMatch::NotUtf8 { component },
            None => PathMatch::Labels(labels),
        }
    }
}

impl fmt::Display for LabelPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.source)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> PathMatch {
        PathMatch::Labels(
            pairs
                .iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect(),
        )
    }

    fn m(pattern: &str, path: &[u8]) -> PathMatch {
        LabelPattern::parse(pattern).unwrap().match_path(path)
    }

    #[test]
    fn parse_rejects() {
        for p in [
            "",
            "{}",
            "{class}/{class}",
            "**/{class}",
            "{class}/**/x",
            "{cl/ass}",
            "a{b}c",
            "**",
            "*",
            "data/**",
            "a/b",
        ] {
            assert!(
                matches!(LabelPattern::parse(p), Err(Error::Config(_))),
                "{p:?}"
            );
        }
    }

    #[test]
    fn error_quotes_pattern() {
        let Err(Error::Config(msg)) = LabelPattern::parse("a{b}c") else {
            panic!("expected error");
        };
        assert!(msg.contains("a{b}c"), "{msg}");
    }

    #[test]
    fn matches_directories_only() {
        assert_eq!(
            m("{class}/**", b"cat/0001.jpg"),
            labels(&[("class", "cat")])
        );
        assert_eq!(
            m("{class}/**", b"cat/sub/2.jpg"),
            labels(&[("class", "cat")])
        );
        assert_eq!(m("{class}/**", b"README.txt"), PathMatch::NoMatch);
    }

    #[test]
    fn exact_depth_without_globstar() {
        assert_eq!(m("{class}", b"cat/1.jpg"), labels(&[("class", "cat")]));
        assert_eq!(m("{class}", b"cat/sub/1.jpg"), PathMatch::NoMatch);
    }

    #[test]
    fn split_and_class() {
        assert_eq!(
            m("{split}/{class}/**", b"train/cat/0001.jpg"),
            labels(&[("split", "train"), ("class", "cat")])
        );
    }

    #[test]
    fn star_skips_one() {
        assert_eq!(
            m("*/{class}/**", b"a/cat/x.jpg"),
            labels(&[("class", "cat")])
        );
        assert_eq!(m("*/{class}/**", b"cat/x.jpg"), PathMatch::NoMatch);
    }

    #[test]
    fn literal_matches_exact_bytes() {
        assert_eq!(
            m("data/{class}/**", b"data/cat/x.jpg"),
            labels(&[("class", "cat")])
        );
        assert_eq!(m("data/{class}/**", b"other/cat/x.jpg"), PathMatch::NoMatch);
    }

    #[test]
    fn non_utf8_capture_in_a_non_matching_path_is_no_match() {
        assert_eq!(
            m("{class}/data/**", b"\xff/other/x.jpg"),
            PathMatch::NoMatch
        );
    }

    #[test]
    fn non_utf8_capture() {
        assert_eq!(
            m("{class}/**", b"\xff/x.jpg"),
            PathMatch::NotUtf8 {
                component: b"\xff".to_vec()
            }
        );
    }

    #[test]
    fn display_roundtrips() {
        for p in [
            "{class}/**",
            "{split}/{class}/**",
            "*/{class}",
            "data/{c}/**",
        ] {
            assert_eq!(LabelPattern::parse(p).unwrap().to_string(), p);
        }
    }
}
