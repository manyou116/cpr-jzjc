use gateway_plugin_sdk::{Manifest, PROTOCOL_VERSION};
use semver::{Version, VersionReq};

#[test]
fn host_manifest_accepts_cpr_366_and_367_alpha_1() {
    let manifest = Manifest::from_author_slice(include_bytes!("../../plugin.json")).unwrap();
    assert_eq!(PROTOCOL_VERSION, 7);
    assert_eq!(manifest.manifest_version, 2);
    // CPR stores the requirement as text and parses it again in the admin API.
    let requirement = VersionReq::parse(&manifest.engines.codex_proxy_rs.to_string()).unwrap();
    for supported in [
        "3.66.0-dev",
        "3.66.0-dev+local.1",
        "3.66.0-dev.1",
        "3.66.0-rc.0",
        "3.66.0-rc.1",
        "3.66.0-rc.2",
        "3.66.0-rc.10000",
        "3.66.0",
        "3.66.0+build.1",
        "3.66.1",
        "3.67.0-alpha.1",
        "3.67.0-alpha.1+local.1",
    ] {
        assert!(
            requirement.matches(&Version::parse(supported).unwrap()),
            "{supported}"
        );
    }
    for unsupported in [
        "3.64.1-rc.3",
        "3.65.0",
        "3.66.0-beta.1",
        "3.66.1-rc.1",
        "3.67.0-alpha.2",
        "3.67.0",
    ] {
        assert!(
            !requirement.matches(&Version::parse(unsupported).unwrap()),
            "{unsupported}"
        );
    }
}
