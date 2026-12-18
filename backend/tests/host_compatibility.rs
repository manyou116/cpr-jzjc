use gateway_plugin_sdk::{Manifest, PROTOCOL_VERSION};
use semver::{Version, VersionReq};

#[test]
fn stable_hosts_have_a_floor_but_no_ceiling() {
    let manifest = Manifest::from_author_slice(include_bytes!("../../plugin.json")).unwrap();
    assert_eq!(PROTOCOL_VERSION, 7);
    assert_eq!(manifest.manifest_version, 2);
    // CPR stores the requirement as text and parses it again in the admin API.
    let requirement = VersionReq::parse(&manifest.engines.codex_proxy_rs.to_string()).unwrap();
    assert_eq!(requirement.to_string(), ">=3.54.0");
    for supported in [
        "3.54.0",
        "3.60.0",
        "3.65.0",
        "3.66.0",
        "3.66.0+build.1",
        "3.66.1",
        "3.67.0",
        "3.99.4",
        "4.0.0",
    ] {
        assert!(
            requirement.matches(&Version::parse(supported).unwrap()),
            "{supported}"
        );
    }
    for unsupported in ["3.53.99", "3.54.0-rc.1", "3.66.1-rc.1"] {
        assert!(
            !requirement.matches(&Version::parse(unsupported).unwrap()),
            "{unsupported}"
        );
    }
}

#[test]
fn prerelease_packages_match_their_cpr_line_and_later_stable_hosts() {
    for line in ["3.66.0", "3.66.1", "3.67.0"] {
        let mut cfg: serde_json::Value =
            serde_json::from_slice(include_bytes!("../../plugin.json")).unwrap();
        cfg["engines"]["codex-proxy-rs"] = serde_json::json!(format!(">={line}-0"));
        let manifest = Manifest::from_author_slice(&serde_json::to_vec(&cfg).unwrap()).unwrap();
        let req = VersionReq::parse(&manifest.engines.codex_proxy_rs.to_string()).unwrap();
        for suffix in [
            "-alpha.1",
            "-alpha.2+local.1",
            "-dev",
            "-dev.1",
            "-beta.1",
            "-rc.1",
            "-rc.10000",
            "",
        ] {
            let host = format!("{line}{suffix}");
            assert!(req.matches(&Version::parse(&host).unwrap()), "{host}");
        }
        assert!(req.matches(&Version::new(3, 68, 0)));
        assert!(!req.matches(&Version::parse("3.68.0-rc.1").unwrap()));
    }
}
