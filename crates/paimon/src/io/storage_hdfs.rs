// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;
use std::path::PathBuf;

use opendal::Operator;
use opendal_service_hdfs_native::HdfsNativeConfig;
use serde::Deserialize;

use crate::error::Error;
use crate::Result;

fn invalid(message: impl Into<String>) -> Error {
    Error::ConfigInvalid {
        message: message.into(),
    }
}

#[derive(Deserialize)]
struct Configuration {
    #[serde(default, rename = "property")]
    properties: Vec<Property>,
}

#[derive(Deserialize)]
struct Property {
    name: String,
    #[serde(default)]
    value: String,
}

fn hadoop_option(key: &str) -> bool {
    key == "fs.defaultFS"
        || ["fs.viewfs.mounttable.", "dfs.", "hadoop.", "ipc.", "io."]
            .iter()
            .any(|prefix| key.starts_with(prefix))
}

// Resolve the mount table and logical nameservices before constructing the
// OpenDAL client. Explicit FileIO options take precedence over site defaults.
#[allow(deprecated)]
pub(crate) fn hdfs_config_parse(props: HashMap<String, String>) -> Result<HdfsNativeConfig> {
    let mut options = HashMap::new();
    // HadoopUtils adds resources in increasing priority.
    let mut dirs = Vec::new();
    if let Some(home) = std::env::var_os("HADOOP_HOME").filter(|p| !p.is_empty()) {
        let home = PathBuf::from(home);
        dirs.extend([home.join("conf"), home.join("etc/hadoop")]);
    }
    dirs.extend(
        std::env::var_os("HADOOP_CONF_DIR")
            .filter(|p| !p.is_empty())
            .map(PathBuf::from),
    );
    for key in ["hdfs.conf-dir", "hadoop-conf-dir"] {
        dirs.extend(props.get(key).filter(|p| !p.is_empty()).map(PathBuf::from));
    }
    for dir in dirs {
        for file in ["core-site.xml", "hdfs-site.xml"] {
            let path = dir.join(file);
            let xml = match std::fs::read_to_string(&path) {
                Ok(xml) => xml,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(invalid(format!("Cannot read {}: {e}", path.display()))),
            };
            let site: Configuration = quick_xml::de::from_str(&xml)
                .map_err(|e| invalid(format!("Invalid {}: {e}", path.display())))?;
            for property in site.properties {
                let key = property.name.trim();
                if hadoop_option(key) {
                    options.insert(key.to_owned(), property.value.trim().to_owned());
                }
            }
        }
    }
    for (key, value) in &props {
        if hadoop_option(key) {
            options.insert(key.clone(), value.clone());
        }
    }
    for prefix in ["hdfs.config.", "hadoop."] {
        for (key, value) in &props {
            if let Some(key) = key.strip_prefix(prefix) {
                options.insert(key.to_owned(), value.clone());
            }
        }
    }
    let mut cfg = HdfsNativeConfig::default();
    cfg.name_node = props.get("hdfs.name-node").cloned();
    cfg.enable_append = props
        .get("hdfs.enable-append")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    cfg.options = Some(options);
    Ok(cfg)
}

/// Return the physical HDFS root (including the mount target's directory)
/// and a borrowed suffix, so listing preserves the caller's virtual URI.
pub(crate) fn hdfs_location<'a>(
    cfg: &HdfsNativeConfig,
    path: &'a str,
) -> Result<(String, &'a str)> {
    let (scheme, rest) = path
        .split_once(":/")
        .ok_or_else(|| invalid("Invalid HDFS URI"))?;
    let (authority, relative) = match rest.strip_prefix('/') {
        Some(rest) => rest.split_once('/').unwrap_or((rest, "")),
        None => ("", rest),
    };
    let options = cfg.options.as_ref();
    let default = options
        .and_then(|o| o.get("fs.defaultFS"))
        .map(String::as_str)
        .unwrap_or_default();
    let (root, suffix) = match scheme {
        "hdfs" => {
            let root = if let Some(node) = &cfg.name_node {
                if node.contains("://") {
                    node.clone()
                } else {
                    format!("hdfs://{node}")
                }
            } else if authority.is_empty() {
                default.to_owned()
            } else {
                format!("hdfs://{authority}")
            };
            (root, relative)
        }
        "viewfs" => {
            let table = if authority.is_empty() {
                default
                    .strip_prefix("viewfs://")
                    .and_then(|s| s.split('/').next())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("default")
            } else {
                authority
            };
            let prefix = format!("fs.viewfs.mounttable.{table}.");
            let options =
                options.ok_or_else(|| invalid(format!("Missing ViewFS mount table {table}")))?;
            // Match complete path components, from the deepest mount up.
            let mut mount = relative.trim_end_matches('/');
            loop {
                if let Some(root) = options.get(&format!("{prefix}link./{mount}")) {
                    break (
                        root.clone(),
                        relative[mount.len()..].trim_start_matches('/'),
                    );
                }
                if mount.is_empty() {
                    let fallback = options
                        .get(&format!("{prefix}linkFallback"))
                        .ok_or_else(|| invalid(format!("No ViewFS mount for {path}")))?;
                    break (fallback.clone(), relative);
                }
                mount = mount.rsplit_once('/').map_or("", |(parent, _)| parent);
            }
        }
        _ => return Err(invalid(format!("Unsupported HDFS scheme: {scheme}"))),
    };
    let root = root.trim_end_matches('/');
    let name = root
        .strip_prefix("hdfs://")
        .filter(|s| !s.is_empty() && !s.starts_with('/'))
        .ok_or_else(|| invalid(format!("Expected an HDFS name node for {path}")))?;
    let (authority, directory) = name.split_at(name.find('/').unwrap_or(name.len()));
    // Include resolved RPC addresses in both operator and shared file cache keys.
    if let Some(options) = options {
        if let Some(nodes) = options.get(&format!("dfs.ha.namenodes.{authority}")) {
            let rpc = name_node(options, authority, nodes)?;
            return Ok((format!("{rpc}{directory}"), suffix));
        }
    }
    Ok((root.to_owned(), suffix))
}

fn name_node(options: &HashMap<String, String>, authority: &str, nodes: &str) -> Result<String> {
    // OpenDAL expects a comma-separated list of RPC addresses, not a
    // logical nameservice. Preserve Hadoop's configured failover order.
    let mut addresses = Vec::new();
    for node in nodes.split(',').map(str::trim) {
        let key = format!("dfs.namenode.rpc-address.{authority}.{node}");
        addresses.push(
            options
                .get(&key)
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid(format!("Missing {key}")))?,
        );
    }
    Ok(format!("hdfs://{}", addresses.join(",")))
}

pub(crate) fn hdfs_config_build(cfg: &HdfsNativeConfig, root: &str) -> Result<Operator> {
    let mut cfg = cfg.clone();
    let name = root
        .strip_prefix("hdfs://")
        .ok_or_else(|| invalid("Invalid HDFS root"))?;
    let (authority, directory) = name.split_once('/').unwrap_or((name, ""));
    let options = cfg.options.get_or_insert_default();
    cfg.name_node = Some(format!("hdfs://{authority}"));
    // The backend installs its own synthetic "nameservice" for these RPCs.
    options.retain(|k, _| {
        !k.starts_with("dfs.ha.namenodes.") && !k.starts_with("dfs.namenode.rpc-address.")
    });
    cfg.root = Some(format!("/{directory}"));
    Ok(Operator::from_config(cfg)?)
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;

    fn hdfs_relative_path(path: &str) -> Result<&str> {
        hdfs_location(&HdfsNativeConfig::default(), path).map(|(_, relative)| relative)
    }

    fn make_props(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn test_hdfs_config_parse_with_name_node() {
        let props = make_props(&[("hdfs.name-node", "hdfs://namenode:8020")]);
        let cfg = hdfs_config_parse(props).unwrap();
        assert_eq!(cfg.name_node.as_deref(), Some("hdfs://namenode:8020"));
        assert!(!cfg.enable_append);
    }

    #[test]
    fn test_hdfs_config_parse_with_enable_append() {
        let props = make_props(&[
            ("hdfs.name-node", "hdfs://namenode:8020"),
            ("hdfs.enable-append", "true"),
        ]);
        let cfg = hdfs_config_parse(props).unwrap();
        assert!(cfg.enable_append);
    }

    #[test]
    fn test_hdfs_config_parse_empty_props() {
        let cfg = hdfs_config_parse(HashMap::new()).unwrap();
        assert!(cfg.name_node.is_none());
        assert!(!cfg.enable_append);
    }

    #[test]
    fn test_hdfs_config_build_extracts_name_node_from_path() {
        let cfg = HdfsNativeConfig::default();
        let op = hdfs_config_build(
            &cfg,
            &hdfs_location(&cfg, "hdfs://namenode:8020/warehouse/db")
                .unwrap()
                .0,
        )
        .unwrap();
        assert_eq!(op.info().scheme().to_string(), "hdfs-native");
    }

    #[test]
    fn test_hdfs_config_build_uses_config_name_node() {
        let mut cfg = HdfsNativeConfig::default();
        cfg.name_node = Some("hdfs://my-cluster:9000".to_string());
        let op =
            hdfs_config_build(&cfg, &hdfs_location(&cfg, "hdfs:///warehouse").unwrap().0).unwrap();
        assert_eq!(op.info().scheme().to_string(), "hdfs-native");
    }

    #[test]
    fn test_hdfs_effective_name_node() {
        let mut cfg = HdfsNativeConfig::default();
        assert_eq!(
            hdfs_location(&cfg, "hdfs://cluster-a:8020/table/data.blob")
                .unwrap()
                .0,
            "hdfs://cluster-a:8020"
        );
        cfg.name_node = Some("hdfs://nameservice-b".to_string());
        assert_eq!(
            hdfs_location(&cfg, "hdfs://logical-name/table/data.blob")
                .unwrap()
                .0,
            "hdfs://nameservice-b"
        );
    }

    #[test]
    fn test_hdfs_config_build_invalid_url() {
        let cfg = HdfsNativeConfig::default();
        let result = hdfs_location(&cfg, "not-a-valid-url");
        assert!(result.is_err());
    }

    #[test]
    fn test_hdfs_config_build_missing_host() {
        let cfg = HdfsNativeConfig::default();
        let result = hdfs_location(&cfg, "hdfs:///path/without/host");
        assert!(result.is_err());
    }

    #[test]
    fn test_hdfs_config_parse_enable_append_false() {
        let props = make_props(&[
            ("hdfs.name-node", "hdfs://namenode:8020"),
            ("hdfs.enable-append", "false"),
        ]);
        let cfg = hdfs_config_parse(props).unwrap();
        assert!(!cfg.enable_append);
    }

    #[test]
    fn test_hdfs_config_parse_unrelated_keys_ignored() {
        let props = make_props(&[
            ("s3.endpoint", "https://s3.amazonaws.com"),
            ("fs.oss.endpoint", "https://oss.aliyuncs.com"),
            ("hdfs.name-node", "hdfs://namenode:8020"),
        ]);
        let cfg = hdfs_config_parse(props).unwrap();
        assert_eq!(cfg.name_node.as_deref(), Some("hdfs://namenode:8020"));
    }

    #[test]
    fn site_config_and_explicit_overrides_resolve_ha() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("core-site.xml"),
            r#"<configuration>
          <property><name>fs.defaultFS</name><value>hdfs://prod</value></property>
          <property><name>dfs.client.use.datanode.hostname</name><value>false</value></property>
        </configuration>"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("hdfs-site.xml"),
            r#"<configuration>
          <property><name>dfs.ha.namenodes.prod</name><value>nn1, nn2</value></property>
          <property><name>dfs.namenode.rpc-address.prod.nn1</name><value>a:8020</value></property>
          <property><name>dfs.namenode.rpc-address.prod.nn2</name><value>b:8020</value></property>
        </configuration>"#,
        )
        .unwrap();
        let cfg = hdfs_config_parse(make_props(&[
            ("hadoop-conf-dir", dir.path().to_str().unwrap()),
            (
                "hdfs.config.dfs.namenode.rpc-address.prod.nn2",
                "override:9000",
            ),
            ("hadoop.dfs.client.use.datanode.hostname", "true"),
            ("s3.access-key", "unrelated"),
        ]))
        .unwrap();
        let options = cfg.options.as_ref().unwrap();
        assert_eq!(options["dfs.client.use.datanode.hostname"], "true");
        assert!(!options.contains_key("s3.access-key"));
        let (root, path) = hdfs_location(&cfg, "hdfs:///tmp/file").unwrap();
        assert_eq!(root, "hdfs://a:8020,override:9000");
        assert_eq!(path, "tmp/file");
        assert_eq!(hdfs_location(&cfg, "hdfs:/tmp/file").unwrap().0, root);
        let other = hdfs_config_parse(make_props(&[
            ("dfs.ha.namenodes.prod", "nn1"),
            ("dfs.namenode.rpc-address.prod.nn1", "other:8020"),
        ]))
        .unwrap();
        assert_ne!(
            hdfs_location(&other, "hdfs://prod/tmp/file").unwrap().0,
            root
        );
        assert_eq!(
            hdfs_location(&cfg, "hdfs://other/tmp").unwrap().0,
            "hdfs://other"
        );
    }

    #[test]
    fn viewfs_resolves_components_and_preserves_raw_suffix() {
        let cfg = hdfs_config_parse(make_props(&[
            ("fs.defaultFS", "viewfs://cluster/"),
            ("fs.viewfs.mounttable.cluster.link./team", "hdfs://a/root/"),
            (
                "fs.viewfs.mounttable.cluster.link./team/deep",
                "hdfs://b/archive",
            ),
            ("fs.viewfs.mounttable.cluster.linkFallback", "hdfs://c/"),
            ("fs.viewfs.mounttable.other.link./team", "s3://bucket/team"),
        ]))
        .unwrap();
        for (uri, root, path) in [
            ("viewfs://cluster/team", "hdfs://a/root", ""),
            ("viewfs:/team/part", "hdfs://a/root", "part"),
            ("viewfs://cluster", "hdfs://c", ""),
            (
                "viewfs:///team/deep/file %2F",
                "hdfs://b/archive",
                "file %2F",
            ),
            ("viewfs://cluster/teams/file", "hdfs://c", "teams/file"),
            (
                "viewfs://cluster/team/other/file",
                "hdfs://a/root",
                "other/file",
            ),
        ] {
            assert_eq!(hdfs_location(&cfg, uri).unwrap(), (root.to_owned(), path));
        }
        assert!(hdfs_location(&cfg, "viewfs://other/team/file").is_err());
        assert!(hdfs_location(&cfg, "viewfs://missing/file").is_err());
    }

    #[test]
    fn test_hdfs_relative_path_normal() {
        let result = hdfs_relative_path("hdfs://namenode:8020/warehouse/db/table");
        assert_eq!(result.unwrap(), "warehouse/db/table");
    }

    #[test]
    fn test_hdfs_relative_path_root_slash() {
        let result = hdfs_relative_path("hdfs://namenode:8020/");
        assert_eq!(result.unwrap(), "");
    }

    #[test]
    fn test_hdfs_relative_path_no_port() {
        let result = hdfs_relative_path("hdfs://nameservice1/warehouse/data");
        assert_eq!(result.unwrap(), "warehouse/data");
    }

    #[test]
    fn test_hdfs_authority_is_a_root() {
        assert_eq!(hdfs_relative_path("hdfs://namenode:8020").unwrap(), "");
    }

    #[test]
    fn test_hdfs_relative_path_wrong_scheme() {
        let result = hdfs_relative_path("s3://bucket/key");
        assert!(result.is_err());
    }
}
