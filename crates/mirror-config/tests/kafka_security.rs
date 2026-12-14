//! `security` on Kafka sources and destinations, and `client-rack` on
//! sources: what a config maps to in librdkafka properties.
//!
//! The shape under test is the one a client Secret with the keys
//! `bootstrap`, `securityProtocol`, `username`, `password` and an
//! optional `ca.crt` maps onto through env: one config for a cluster
//! with TLS and one without.

use std::collections::HashMap;

use mirror_config::envsubst::Env;
use mirror_config::{
    load_from_str, load_from_str_with_env, Destination, KafkaSasl, KafkaSecurity, LoadError,
    SaslMechanism, SecurityProtocol,
};

struct MockEnv(HashMap<&'static str, &'static str>);
impl Env for MockEnv {
    fn lookup(&self, name: &str) -> Option<String> {
        self.0.get(name).map(|s| s.to_string())
    }
}
fn env(pairs: &[(&'static str, &'static str)]) -> MockEnv {
    MockEnv(pairs.iter().copied().collect())
}

const FROM_SECRET: &str = r#"
mirrors:
  - name: ops
    source:
      bootstrap-servers: ${KAFKA_BOOTSTRAP}
      group-id: ns.mirror-ops
      client-rack: ${POD_ZONE:-}
      security:
        protocol: ${KAFKA_SECURITY_PROTOCOL}
        sasl:
          username-env: KAFKA_USERNAME
          password-env: KAFKA_PASSWORD
        ca-pem-env: KAFKA_CA_PEM
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: ${KAFKA_BOOTSTRAP}
        topic: ops-copy
        security:
          protocol: ${KAFKA_SECURITY_PROTOCOL}
          sasl:
            mechanism: SCRAM-SHA-512
            username-env: KAFKA_USERNAME
            password-env: KAFKA_PASSWORD
          ca-pem-env: KAFKA_CA_PEM
"#;

const CA: &str = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n";

fn props(list: Vec<(String, String)>) -> HashMap<String, String> {
    list.into_iter().collect()
}

#[test]
fn a_sasl_ssl_secret_maps_to_scram_tls_and_the_ca() {
    let e = env(&[
        ("KAFKA_BOOTSTRAP", "bootstrap.kafka:9095"),
        ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        ("KAFKA_USERNAME", "ns.access"),
        ("KAFKA_PASSWORD", "p: #'\"x"),
        ("KAFKA_CA_PEM", CA),
        ("POD_ZONE", "zone-a"),
    ]);
    let cfg = load_from_str_with_env(FROM_SECRET, &e).expect("parses");
    let m = &cfg.mirrors[0];
    assert_eq!(m.source.bootstrap_servers, "bootstrap.kafka:9095");
    assert_eq!(
        m.source.security,
        Some(KafkaSecurity {
            protocol: SecurityProtocol::SaslSsl,
            sasl: Some(KafkaSasl {
                mechanism: SaslMechanism::ScramSha512,
                username_env: "KAFKA_USERNAME".into(),
                password_env: "KAFKA_PASSWORD".into(),
            }),
            ca_pem_env: Some("KAFKA_CA_PEM".into()),
        })
    );
    let source = props(m.source.client_properties(&e).expect("env complete"));
    let expected: HashMap<String, String> = [
        ("security.protocol", "SASL_SSL"),
        ("sasl.mechanism", "SCRAM-SHA-512"),
        ("sasl.username", "ns.access"),
        ("sasl.password", "p: #'\"x"),
        ("ssl.ca.pem", CA),
        ("client.rack", "zone-a"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    assert_eq!(source, expected);

    let Destination::Kafka(dest) = &m.destinations[0] else {
        panic!("kafka destination")
    };
    let dest = props(dest.client_properties(&e).expect("env complete"));
    let mut expected_dest = expected.clone();
    expected_dest.remove("client.rack");
    assert_eq!(dest, expected_dest, "no client.rack on a producer");
}

#[test]
fn the_same_config_without_tls_and_zone_sends_neither_ca_nor_rack() {
    // An optional secretKeyRef for ca.crt leaves the variable unset; a
    // pod without the zone label gets an empty POD_ZONE.
    let e = env(&[
        ("KAFKA_BOOTSTRAP", "bootstrap.kafka:9095"),
        ("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        ("KAFKA_USERNAME", "ns.access"),
        ("KAFKA_PASSWORD", "secret"),
        ("POD_ZONE", ""),
    ]);
    let cfg = load_from_str_with_env(FROM_SECRET, &e).expect("parses");
    let source = props(cfg.mirrors[0].source.client_properties(&e).unwrap());
    assert_eq!(source["security.protocol"], "SASL_PLAINTEXT");
    assert_eq!(source["sasl.username"], "ns.access");
    assert!(!source.contains_key("ssl.ca.pem"), "{source:?}");
    assert!(!source.contains_key("client.rack"), "{source:?}");

    // A CA in the environment of a cluster without TLS is not used.
    let with_ca = env(&[
        ("KAFKA_BOOTSTRAP", "bootstrap.kafka:9095"),
        ("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        ("KAFKA_USERNAME", "ns.access"),
        ("KAFKA_PASSWORD", "secret"),
        ("KAFKA_CA_PEM", CA),
    ]);
    let cfg = load_from_str_with_env(FROM_SECRET, &with_ca).expect("parses");
    let source = props(cfg.mirrors[0].source.client_properties(&with_ca).unwrap());
    assert!(!source.contains_key("ssl.ca.pem"), "{source:?}");
}

#[test]
fn sasl_ssl_without_a_ca_uses_the_system_cas() {
    let e = env(&[
        ("KAFKA_BOOTSTRAP", "b:9095"),
        ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        ("KAFKA_USERNAME", "u"),
        ("KAFKA_PASSWORD", "p"),
    ]);
    let cfg = load_from_str_with_env(FROM_SECRET, &e).expect("parses");
    let source = props(cfg.mirrors[0].source.client_properties(&e).unwrap());
    assert_eq!(source["security.protocol"], "SASL_SSL");
    assert!(!source.contains_key("ssl.ca.pem"), "{source:?}");
}

#[test]
fn without_security_a_client_is_plaintext_as_before() {
    let cfg = load_from_str(
        r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
"#,
    )
    .expect("parses");
    let e = env(&[]);
    let m = &cfg.mirrors[0];
    assert_eq!(m.source.security, None);
    assert_eq!(m.source.client_rack, None);
    assert!(m.source.client_properties(&e).unwrap().is_empty());
    let Destination::Kafka(dest) = &m.destinations[0] else {
        panic!("kafka destination")
    };
    assert!(dest.client_properties(&e).unwrap().is_empty());
}

#[test]
fn a_missing_credential_names_the_variable_not_a_value() {
    let e = env(&[
        ("KAFKA_BOOTSTRAP", "b:9095"),
        ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        ("KAFKA_USERNAME", "u"),
        ("KAFKA_PASSWORD", ""),
    ]);
    let cfg = load_from_str_with_env(FROM_SECRET, &e).expect("parses");
    let err = cfg.mirrors[0]
        .source
        .client_properties(&e)
        .expect_err("empty password");
    assert_eq!(err.name, "KAFKA_PASSWORD");
    assert_eq!(
        err.to_string(),
        "environment variable KAFKA_PASSWORD (sasl.password-env) is not set or empty"
    );
}

fn with_security(security: &str) -> String {
    format!(
        r#"
mirrors:
  - name: ops
    source:
      bootstrap-servers: kafka:9092
      security: {security}
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
"#
    )
}

#[test]
fn sasl_protocols_need_credentials_and_the_others_refuse_them() {
    let err = load_from_str(&with_security("{ protocol: SASL_SSL }")).expect_err("no sasl");
    assert!(
        matches!(&err, LoadError::Validation(m) if m.contains("needs `security.sasl`")),
        "{err}"
    );
    let err = load_from_str(&with_security(
        "{ protocol: SSL, sasl: { username-env: U, password-env: P } }",
    ))
    .expect_err("sasl without a SASL protocol");
    assert!(
        matches!(&err, LoadError::Validation(m) if m.contains("does not authenticate with SASL")),
        "{err}"
    );
    load_from_str(&with_security("{ protocol: SSL, ca-pem-env: CA }")).expect("TLS only");
    load_from_str(&with_security("{ protocol: PLAINTEXT }")).expect("explicit plaintext");
}

#[test]
fn destination_security_is_validated_too() {
    let err = load_from_str(
        r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
        security: { protocol: SASL_PLAINTEXT }
"#,
    )
    .expect_err("no sasl");
    assert!(err.to_string().contains("destination \"ops\""), "{err}");
}

#[test]
fn unknown_protocols_and_mechanisms_are_parse_errors() {
    for security in [
        "{ protocol: sasl_ssl, sasl: { username-env: U, password-env: P } }",
        "{ protocol: SASL_SSL, sasl: { mechanism: GSSAPI, username-env: U, password-env: P } }",
        "{ protocol: SASL_SSL, sasl: { username: u, password-env: P } }",
    ] {
        let err = load_from_str(&with_security(security)).expect_err(security);
        assert!(matches!(err, LoadError::Parse(_)), "{security}: {err}");
    }
}

#[test]
fn an_authenticated_source_needs_an_explicit_group() {
    let without_group = |protocol: &str| {
        format!(
            r#"
mirrors:
  - name: ops
    source:
      bootstrap-servers: kafka:9092
      security:
        protocol: {protocol}
        sasl: {{ username-env: U, password-env: P }}
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
"#
        )
    };
    for protocol in ["SASL_SSL", "SASL_PLAINTEXT"] {
        let err = load_from_str(&without_group(protocol)).expect_err(protocol);
        assert!(
            matches!(&err, LoadError::Validation(m)
                if m.contains("set `source.group-id`") && m.contains("\"mirror-v3-ops\"")),
            "{protocol}: {err}"
        );
    }
    // An empty group is the default, and the message names that default.
    let err = load_from_str(
        &without_group("SASL_SSL")
            .replace("      security:", "      group-id: \"\"\n      security:"),
    )
    .expect_err("an empty group");
    assert!(
        matches!(&err, LoadError::Validation(m)
            if m.contains("set `source.group-id`") && m.contains("\"mirror-v3-ops\"")),
        "{err}"
    );
    // With a group, and without SASL (no principal to grant groups to),
    // the default stays.
    load_from_str(&without_group("SASL_SSL").replace(
        "      security:",
        "      group-id: ns.mirror-ops\n      security:",
    ))
    .expect("an explicit group");
    load_from_str(&with_security("{ protocol: SSL, ca-pem-env: CA }")).expect("TLS only");
}

#[test]
fn protocols_and_mechanisms_parse_from_their_config_names() {
    for p in ["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] {
        assert_eq!(p.parse::<SecurityProtocol>().unwrap().as_str(), p);
    }
    for m in ["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"] {
        assert_eq!(m.parse::<SaslMechanism>().unwrap().as_str(), m);
    }
    assert!("sasl_ssl".parse::<SecurityProtocol>().is_err());
    assert!("GSSAPI".parse::<SaslMechanism>().is_err());
}
