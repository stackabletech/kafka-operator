pub mod affinity;
pub mod authentication;
pub mod authorization;
pub mod listener;
pub mod role;
pub mod tls;

use std::str::FromStr;

use authentication::KafkaAuthentication;
use const_format::concatcp;
use serde::{Deserialize, Serialize};
use snafu::Snafu;
use stackable_operator::{
    commons::{
        cluster_operation::ClusterOperation, networking::DomainName,
        product_image_selection::ProductImage,
    },
    config::merge::Merge,
    constant,
    crd::management_access::v1alpha1::{Anonymous, TlsClientCredential},
    deep_merger::ObjectOverrides,
    kube::{CustomResource, runtime::reflector::ObjectRef},
    role_utils::GenericRoleConfig,
    schemars::{self, JsonSchema},
    status::condition::{ClusterCondition, HasStatusCondition},
    v2::{
        builder::pod::container::EnvVarName,
        config_overrides::KeyValueConfigOverrides,
        role_utils::{JavaCommonConfig, Role},
        types::{
            common::Port,
            kubernetes::{
                ConfigMapName, NamespaceName, PersistentVolumeClaimName, ServiceName,
                StatefulSetName, VolumeName,
            },
        },
    },
    versioned::versioned,
};
use strum::{Display, EnumIter, EnumString};

use crate::crd::{
    authorization::KafkaAuthorization,
    role::{KafkaRole, broker::BrokerConfigFragment, controller::ControllerConfigFragment},
    tls::KafkaTls,
};

pub const CONTAINER_IMAGE_BASE_NAME: &str = "kafka";
pub const APP_NAME: &str = "kafka";
pub const KAFKA_OPERATOR_NAME: &str = "kafka.stackable.tech";
pub const FIELD_MANAGER: &str = "kafka-operator";
// metrics
pub const METRICS_PORT_NAME: &str = "metrics";
pub const METRICS_PORT: Port = Port(9606);
// env vars
constant!(pub KAFKA_HEAP_OPTS: EnvVarName = "KAFKA_HEAP_OPTS");
// server_properties
// The log-dirs PVC (a volumeClaimTemplate) and the volume mount referencing it share this name.
constant!(pub LOG_DIRS_VOLUME_NAME: PersistentVolumeClaimName = "log-dirs");
// directories
constant!(pub LISTENER_BROKER_VOLUME_NAME: VolumeName = "listener-broker");
// The bootstrap listener PVC (a volumeClaimTemplate) and the volume mount referencing it share
// this name.
constant!(pub LISTENER_BOOTSTRAP_VOLUME_NAME: PersistentVolumeClaimName = "listener-bootstrap");
pub const STACKABLE_LISTENER_BROKER_DIR: &str = "/stackable/listener-broker";
pub const STACKABLE_LISTENER_BOOTSTRAP_DIR: &str = "/stackable/listener-bootstrap";
pub const STACKABLE_DATA_DIR: &str = "/stackable/data";
pub const STACKABLE_CONFIG_DIR: &str = "/stackable/config";
constant!(pub STACKABLE_CONFIG_DIR_NAME: VolumeName = "config");
// kerberos
pub const STACKABLE_KERBEROS_DIR: &str = "/stackable/kerberos";
pub const STACKABLE_KERBEROS_KRB5_PATH: &str = concatcp!(STACKABLE_KERBEROS_DIR, "/krb5.conf");
pub const STACKABLE_KERBEROS_KEYTAB_PATH: &str = concatcp!(STACKABLE_KERBEROS_DIR, "/keytab");
// logging
pub const STACKABLE_LOG_CONFIG_DIR: &str = "/stackable/log_config";
constant!(pub STACKABLE_LOG_CONFIG_DIR_NAME: VolumeName = "log-config");
constant!(pub STACKABLE_LOG_DIR_NAME: VolumeName = "log");
pub const BROKER_ID_POD_MAP_DIR: &str = "/stackable/broker-id-pod-map";
constant!(pub BROKER_ID_POD_MAP_DIR_NAME: VolumeName = "broker-id-pod-map-dir");

/// A KRaft controller pod's own fully-qualified domain name, as `config-utils` placeholders
/// resolved at container start.
///
/// Used for:
/// - the address where the CONTROLLER listener is *bound*.
/// - the endpoint registered with the quorum's voter.
pub const CONTROLLER_POD_FQDN_TEMPLATE: &str = "${env:POD_NAME}.${env:ROLEGROUP_HEADLESS_SERVICE_NAME}.${env:NAMESPACE}.svc.${env:CLUSTER_DOMAIN}";

#[derive(Snafu, Debug)]
pub enum Error {
    #[snafu(display(
        "The ZooKeeper metadata manager is not supported for Kafka version 4 and higher"
    ))]
    Kafka4RequiresKraftMetadataManager,
}

pub type BrokerRole = Role<
    BrokerConfigFragment,
    v1alpha1::KafkaBrokerConfigOverrides,
    GenericRoleConfig,
    JavaCommonConfig,
>;

pub type ControllerRole = Role<
    ControllerConfigFragment,
    v1alpha1::KafkaControllerConfigOverrides,
    GenericRoleConfig,
    JavaCommonConfig,
>;

#[versioned(
    version(name = "v1alpha1"),
    crates(
        kube_core = "stackable_operator::kube::core",
        kube_client = "stackable_operator::kube::client",
        k8s_openapi = "stackable_operator::k8s_openapi",
        schemars = "stackable_operator::schemars",
        versioned = "stackable_operator::versioned"
    )
)]
pub mod versioned {
    /// A Kafka cluster stacklet. This resource is managed by the Stackable operator for Apache Kafka.
    /// Find more information on how to use it and the resources that the operator generates in the
    /// [operator documentation](DOCS_BASE_URL_PLACEHOLDER/kafka/).
    #[versioned(crd(
        doc = "A Kafka cluster stacklet. This resource is managed by the Stackable operator for Apache Kafka.",
        group = "kafka.stackable.tech",
        plural = "kafkaclusters",
        status = "KafkaClusterStatus",
        shortname = "kafka",
        namespaced
    ))]
    #[derive(Clone, CustomResource, Debug, Deserialize, JsonSchema, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct KafkaClusterSpec {
        // no doc - docs in ProductImage struct.
        pub image: ProductImage,

        // no doc - docs in Role struct.
        pub brokers: BrokerRole,

        // no doc - docs in Role struct.
        pub controllers: Option<ControllerRole>,

        /// Kafka settings that affect all roles and role groups.
        ///
        /// The settings in the `clusterConfig` are cluster wide settings that do not need to be configurable at role or role group level.
        #[serde(default)]
        pub cluster_config: v1alpha1::KafkaClusterConfig,

        // no doc - docs in ClusterOperation struct.
        #[serde(default)]
        pub cluster_operation: ClusterOperation,

        // no doc - docs in ObjectOverrides struct.
        #[serde(default)]
        pub object_overrides: ObjectOverrides,
    }

    #[derive(Clone, Deserialize, Debug, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct KafkaClusterConfig {
        /// Authentication class settings for Kafka like mTLS authentication.
        #[serde(default)]
        pub authentication: Vec<KafkaAuthentication>,

        /// Authorization settings for Kafka like OPA.
        #[serde(default)]
        pub authorization: KafkaAuthorization,

        /// TLS encryption settings for Kafka (server, internal).
        #[serde(
            default = "tls::default_kafka_tls",
            skip_serializing_if = "Option::is_none"
        )]
        pub tls: Option<KafkaTls>,

        /// Name of the Vector aggregator [discovery ConfigMap](DOCS_BASE_URL_PLACEHOLDER/concepts/service_discovery).
        /// It must contain the key `ADDRESS` with the address of the Vector aggregator.
        /// Follow the [logging tutorial](DOCS_BASE_URL_PLACEHOLDER/tutorials/logging-vector-aggregator)
        /// to learn how to configure log aggregation with Vector.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub vector_aggregator_config_map_name: Option<ConfigMapName>,

        /// Provide the name of the ZooKeeper [discovery ConfigMap](DOCS_BASE_URL_PLACEHOLDER/concepts/service_discovery)
        /// here. When using the [Stackable operator for Apache ZooKeeper](DOCS_BASE_URL_PLACEHOLDER/zookeeper/)
        /// to deploy a ZooKeeper cluster, this will simply be the name of your ZookeeperCluster resource.
        /// This can only be used up to Kafka version 3.9.x. Since Kafka 4.0.0, ZooKeeper support was dropped.
        /// Please use the 'controller' role instead.
        pub zookeeper_config_map_name: Option<ConfigMapName>,

        /// Metadata manager to use for the Kafka cluster.
        ///
        /// IMPORTANT: This property will be removed as soon as Kafka 3.x support is dropped.
        ///
        /// Possible values are `ZooKeeper` and `KRaft`. The lowercase values `zookeeper` and `kraft`
        /// are deprecated, but still accepted.
        ///
        /// If not set, defaults to:
        ///
        /// - `ZooKeeper` for Kafka versions below `4.0.0`.
        /// - `KRaft` for Kafka versions `4.0.0` and higher.
        ///
        /// Using `ZooKeeper` for Kafka versions `4.0.0` and higher is not supported.
        ///
        /// When set to `KRaft`, the operator will perform the following actions:
        ///
        /// * Generate the Kafka cluster id.
        /// * Assign broker roles and configure controller quorum voters in the `broker.properties` files.
        /// * Format storage before (re)starting Kafka brokers.
        /// * Remove ZooKeeper related configuration options from the `broker.properties` files.
        ///
        /// Some of them cannot be performed with the ZooKeeper mode.
        ///
        /// This property is also useful when migrating from ZooKeeper to Kraft mode because it permits the operator
        /// to reconcile controllers while still using ZooKeeper for brokers.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub metadata_manager: Option<MetadataManager>,

        /// Enable users to manually assign Kafka broker ids.
        ///
        /// Name of a ConfigMap containing a mapping of broker IDs to pod names.
        /// The ConfigMap must contain a key for every broker pod in the cluster with the following format:
        /// `<pod-name>: <broker-id>`
        ///
        /// Example:
        /// ```
        /// ---
        /// apiVersion: v1
        /// kind: ConfigMap
        /// metadata:
        ///   name: brokeridmapping
        /// data:
        ///   simple-kafka-broker-default-0: "2000"
        ///   simple-kafka-broker-default-1: "2001"
        ///   simple-kafka-broker-default-2: "2002"
        /// ```
        /// This is necessary when migrating from ZooKeeper to Kraft mode to retain existing broker IDs
        /// because previously broker ids were generated by Kafka and not the operator.
        ///
        #[serde(skip_serializing_if = "Option::is_none")]
        pub broker_id_pod_config_map_name: Option<ConfigMapName>,

        // no doc - docs in KafkaManagementAccess struct.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub management_access: Option<v1alpha1::KafkaManagementAccess>,
    }

    /// Management access of the Stackable Data Platform to this Kafka cluster, used to manage
    /// resources like `KafkaTopic`s. The credential must be authorized in Kafka by the user.
    #[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct KafkaManagementAccess {
        /// Whether management access is enabled.
        pub enabled: bool,

        /// How the Stackable Data Platform authenticates to Kafka.
        pub authentication: v1alpha1::KafkaManagementAccessAuthentication,
    }

    #[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct KafkaManagementAccessAuthentication {
        // no doc - docs in UserProvidedAuthentication enum.
        pub user_provided: v1alpha1::UserProvidedAuthentication,
    }

    /// A credential provided by the user.
    #[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub enum UserProvidedAuthentication {
        Anonymous(Anonymous),
        Tls(TlsClientCredential),
    }

    #[derive(Clone, Debug, Default, Deserialize, JsonSchema, Merge, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct KafkaBrokerConfigOverrides {
        #[serde(default, rename = "broker.properties")]
        pub broker_properties: KeyValueConfigOverrides,

        #[serde(default, rename = "security.properties")]
        pub security_properties: KeyValueConfigOverrides,
    }

    #[derive(Clone, Debug, Default, Deserialize, JsonSchema, Merge, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct KafkaControllerConfigOverrides {
        #[serde(default, rename = "controller.properties")]
        pub controller_properties: KeyValueConfigOverrides,

        #[serde(default, rename = "security.properties")]
        pub security_properties: KeyValueConfigOverrides,
    }
}

impl Default for v1alpha1::KafkaClusterConfig {
    fn default() -> Self {
        Self {
            authentication: vec![],
            authorization: KafkaAuthorization::default(),
            tls: tls::default_kafka_tls(),
            vector_aggregator_config_map_name: None,
            zookeeper_config_map_name: None,
            metadata_manager: None,
            broker_id_pod_config_map_name: None,
            management_access: None,
        }
    }
}

impl HasStatusCondition for v1alpha1::KafkaCluster {
    fn conditions(&self) -> Vec<ClusterCondition> {
        match &self.status {
            Some(status) => status.conditions.clone(),
            None => vec![],
        }
    }
}

impl v1alpha1::KafkaCluster {
    pub fn effective_metadata_manager(&self) -> Result<MetadataManager, Error> {
        match &self.spec.cluster_config.metadata_manager {
            Some(manager) => match manager {
                MetadataManager::ZooKeeper => {
                    if !self.spec.image.product_version().starts_with("3.") {
                        Err(Error::Kafka4RequiresKraftMetadataManager)
                    } else {
                        Ok(MetadataManager::ZooKeeper)
                    }
                }
                _ => Ok(MetadataManager::KRaft),
            },
            None => {
                if self.spec.image.product_version().starts_with("3.") {
                    Ok(MetadataManager::ZooKeeper)
                } else {
                    Ok(MetadataManager::KRaft)
                }
            }
        }
    }

    /// The Kafka cluster id when running in Kraft mode.
    ///
    /// In ZooKeeper mode the cluster id is a UUID generated by Kafka its self and users typically
    /// do not need to deal with it.
    ///
    /// When in Kraft mode, the cluster id is passed on an as the environment variable `KAFKA_CLUSTER_ID`.
    ///
    /// When migrating to Kraft mode, users *must* set this variable via `envOverrides` to the value
    /// found in the `cluster/id` ZooKeeper node or in the `meta.properties` file.
    ///
    /// For freshly installed clusters, users do not need to deal with the cluster id.
    pub fn cluster_id(&self) -> Option<&str> {
        self.effective_metadata_manager()
            .ok()
            .and_then(|manager| match manager {
                MetadataManager::KRaft => self.metadata.name.as_deref(),
                _ => None,
            })
    }
}

/// Reference to a single `Pod` that is a component of a [`KafkaCluster`]
///
/// Used for service discovery.
#[derive(Debug, PartialEq, Eq)]
pub struct KafkaPodDescriptor {
    pub(crate) namespace: NamespaceName,
    pub(crate) role_group_statefulset_name: StatefulSetName,
    pub(crate) role_group_service_name: ServiceName,
    pub(crate) replica: u16,
    pub(crate) cluster_domain: DomainName,
    pub(crate) node_id: u32,
    pub role: KafkaRole,
    pub client_port: Port,
}

impl KafkaPodDescriptor {
    /// The FQDN of the role group's headless `Service`:
    /// `<service>.<namespace>.svc.<cluster domain>`.
    pub(crate) fn service_fqdn(&self) -> String {
        format!(
            "{service}.{namespace}.svc.{cluster_domain}",
            service = self.role_group_service_name,
            namespace = self.namespace,
            cluster_domain = self.cluster_domain,
        )
    }

    /// The FQDN of the `Pod`: `<statefulset>-<replica>.<service FQDN>`.
    ///
    /// The statefulset, service and namespace names are DNS labels and contain no dots, so
    /// splitting the result on `.` yields the individual labels.
    pub(crate) fn pod_fqdn(&self) -> String {
        format!(
            "{sts}-{replica}.{service_fqdn}",
            sts = self.role_group_statefulset_name,
            replica = self.replica,
            service_fqdn = self.service_fqdn(),
        )
    }
}

#[derive(Clone, Default, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KafkaClusterStatus {
    #[serde(default)]
    pub conditions: Vec<ClusterCondition>,

    /// The `metadata.generation` which was last reconciled successfully. If it is lower than
    /// the current one, then the current spec is not applied, either because the operator has
    /// not processed it yet or because the reconciliation failed. Errors are published as
    /// Events.
    ///
    /// A paused reconciliation also updates it, without applying the spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,

    /// The version of the operator which last reconciled the cluster successfully. After an
    /// operator upgrade, it is the previous version until the new operator has reconciled the
    /// cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_by_operator_version: Option<String>,

    /// KRaft only: the `node.id` of the controller that bootstrapped the metadata quorum.
    /// Chosen once, as the lowest controller `node.id` at the first reconcile, and never
    /// changed afterwards, so that controller role groups added later never bootstrap a
    /// second quorum, even if their `node.id`s are lower.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kraft_bootstrap_controller_node_id: Option<u32>,
}

#[derive(
    Clone,
    Debug,
    Deserialize,
    Display,
    EnumIter,
    Eq,
    Hash,
    JsonSchema,
    PartialEq,
    Serialize,
    EnumString,
)]
#[serde(rename_all = "PascalCase")]
// schemars ignores `#[serde(alias)]` (https://github.com/GREsau/schemars/issues/338), so we need to
// list the aliases in the schema manually. Otherwise the API server rejects them.
#[schemars(extend("enum" = ["ZooKeeper", "KRaft", "zookeeper", "kraft"]))]
pub enum MetadataManager {
    // The lowercase aliases are deprecated and only kept for backwards compatibility.
    #[serde(alias = "zookeeper")]
    ZooKeeper,
    #[serde(alias = "kraft")]
    KRaft,
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use stackable_operator::{
        utils::yaml_from_str_singleton_map, v2::types::kubernetes::SecretClassName,
        versioned::test_utils::RoundtripTestData,
    };

    use super::*;

    #[test]
    fn test_constants() {
        // Test that dereferencing the constants does not panic.
        let _ = *KAFKA_HEAP_OPTS;
        let _ = *LOG_DIRS_VOLUME_NAME;
        let _ = *LISTENER_BROKER_VOLUME_NAME;
        let _ = *LISTENER_BOOTSTRAP_VOLUME_NAME;
        let _ = *STACKABLE_CONFIG_DIR_NAME;
        let _ = *STACKABLE_LOG_CONFIG_DIR_NAME;
        let _ = *STACKABLE_LOG_DIR_NAME;
        let _ = *BROKER_ID_POD_MAP_DIR_NAME;
    }

    fn get_server_secret_class(kafka: &v1alpha1::KafkaCluster) -> Option<SecretClassName> {
        kafka
            .spec
            .cluster_config
            .tls
            .as_ref()
            .and_then(|tls| tls.server_secret_class.clone())
    }

    fn get_internal_secret_class(kafka: &v1alpha1::KafkaCluster) -> SecretClassName {
        kafka
            .spec
            .cluster_config
            .tls
            .as_ref()
            .unwrap()
            .internal_secret_class
            .clone()
    }

    #[test]
    fn test_client_tls() {
        let input = r#"
        apiVersion: kafka.stackable.tech/v1alpha1
        kind: KafkaCluster
        metadata:
          name: simple-kafka
        spec:
          image:
            productVersion: 3.9.2
          brokers:
            roleGroups:
              default:
                replicas: 1
          clusterConfig:
            zookeeperConfigMapName: xyz
        "#;
        let kafka: v1alpha1::KafkaCluster =
            yaml_from_str_singleton_map(input).expect("illegal test input");
        assert_eq!(get_server_secret_class(&kafka), tls::server_tls_default());
        assert_eq!(
            get_internal_secret_class(&kafka),
            tls::internal_tls_default()
        );

        let input = r#"
        apiVersion: kafka.stackable.tech/v1alpha1
        kind: KafkaCluster
        metadata:
          name: simple-kafka
        spec:
          image:
            productVersion: 3.9.2
          brokers:
            roleGroups:
              default:
                replicas: 1
          clusterConfig:
            tls:
              serverSecretClass: simple-kafka-server-tls
            zookeeperConfigMapName: xyz

        "#;
        let kafka: v1alpha1::KafkaCluster =
            yaml_from_str_singleton_map(input).expect("illegal test input");
        assert_eq!(
            get_server_secret_class(&kafka).unwrap().to_string(),
            "simple-kafka-server-tls"
        );
        assert_eq!(
            get_internal_secret_class(&kafka),
            tls::internal_tls_default()
        );

        let input = r#"
        apiVersion: kafka.stackable.tech/v1alpha1
        kind: KafkaCluster
        metadata:
          name: simple-kafka
        spec:
          image:
            productVersion: 3.9.2
          brokers:
            roleGroups:
              default:
                replicas: 1
          clusterConfig:
            tls:
              serverSecretClass: null
            zookeeperConfigMapName: xyz
        "#;
        let kafka: v1alpha1::KafkaCluster =
            yaml_from_str_singleton_map(input).expect("illegal test input");
        assert_eq!(get_server_secret_class(&kafka), None);
        assert_eq!(
            get_internal_secret_class(&kafka),
            tls::internal_tls_default()
        );

        let input = r#"
        apiVersion: kafka.stackable.tech/v1alpha1
        kind: KafkaCluster
        metadata:
          name: simple-kafka
        spec:
          image:
            productVersion: 3.9.2
          brokers:
            roleGroups:
              default:
                replicas: 1
          clusterConfig:
            tls:
              internalSecretClass: simple-kafka-internal-tls
            zookeeperConfigMapName: xyz
        "#;
        let kafka: v1alpha1::KafkaCluster =
            yaml_from_str_singleton_map(input).expect("illegal test input");
        assert_eq!(get_server_secret_class(&kafka), tls::server_tls_default());
        assert_eq!(
            get_internal_secret_class(&kafka).to_string(),
            "simple-kafka-internal-tls".to_string()
        );
    }

    #[test]
    fn test_internal_tls() {
        let input = r#"
        apiVersion: kafka.stackable.tech/v1alpha1
        kind: KafkaCluster
        metadata:
          name: simple-kafka
        spec:
          image:
            productVersion: 3.9.2
          brokers:
            roleGroups:
              default:
                replicas: 1
          clusterConfig:
            zookeeperConfigMapName: xyz
        "#;
        let kafka: v1alpha1::KafkaCluster =
            yaml_from_str_singleton_map(input).expect("illegal test input");
        assert_eq!(get_server_secret_class(&kafka), tls::server_tls_default());
        assert_eq!(
            get_internal_secret_class(&kafka),
            tls::internal_tls_default()
        );

        let input = r#"
        apiVersion: kafka.stackable.tech/v1alpha1
        kind: KafkaCluster
        metadata:
          name: simple-kafka
        spec:
          image:
            productVersion: 3.9.2
          brokers:
            roleGroups:
              default:
                replicas: 1
          clusterConfig:
            tls:
              internalSecretClass: simple-kafka-internal-tls
            zookeeperConfigMapName: xyz
        "#;
        let kafka: v1alpha1::KafkaCluster =
            yaml_from_str_singleton_map(input).expect("illegal test input");
        assert_eq!(get_server_secret_class(&kafka), tls::server_tls_default());
        assert_eq!(
            get_internal_secret_class(&kafka).to_string(),
            "simple-kafka-internal-tls".to_string()
        );

        let input = r#"
        apiVersion: kafka.stackable.tech/v1alpha1
        kind: KafkaCluster
        metadata:
          name: simple-kafka
        spec:
          image:
            productVersion: 3.9.2
          brokers:
            roleGroups:
              default:
                replicas: 1
          clusterConfig:
            tls:
              serverSecretClass: simple-kafka-server-tls
            zookeeperConfigMapName: xyz
        "#;
        let kafka: v1alpha1::KafkaCluster =
            yaml_from_str_singleton_map(input).expect("illegal test input");
        assert_eq!(
            get_server_secret_class(&kafka).map(|s| s.to_string()),
            Some("simple-kafka-server-tls".to_string())
        );
        assert_eq!(
            get_internal_secret_class(&kafka),
            tls::internal_tls_default()
        );
    }

    #[rstest]
    #[case("3.9.2", None, Ok(MetadataManager::ZooKeeper))]
    #[case(
        "3.9.2",
        Some(MetadataManager::ZooKeeper),
        Ok(MetadataManager::ZooKeeper)
    )]
    #[case("3.9.2", Some(MetadataManager::KRaft), Ok(MetadataManager::KRaft))]
    #[case("4.3.1", None, Ok(MetadataManager::KRaft))]
    #[case(
        "4.3.1",
        Some(MetadataManager::ZooKeeper),
        Err(Error::Kafka4RequiresKraftMetadataManager)
    )]
    #[case("4.3.1", Some(MetadataManager::KRaft), Ok(MetadataManager::KRaft))]
    fn test_effective_metadata_manager(
        #[case] product_version: &str,
        #[case] metadata_manager: Option<MetadataManager>,
        #[case] expected: Result<MetadataManager, Error>,
    ) {
        let input = format!(
            r#"
        apiVersion: kafka.stackable.tech/v1alpha1
        kind: KafkaCluster
        metadata:
            name: kafka
        spec:
            image:
                productVersion: {product_version}
            controllers:
                roleGroups:
                default:
                    replicas: 1
            brokers:
                roleGroups:
                default:
                    replicas: 1
        "#
        );
        let mut kafka: v1alpha1::KafkaCluster =
            yaml_from_str_singleton_map(&input).expect("illegal test input");

        if metadata_manager.is_some() {
            kafka.spec.cluster_config.metadata_manager = metadata_manager;
        }

        match kafka.effective_metadata_manager() {
            Ok(manager) => match expected {
                Ok(expected_manager) => assert_eq!(manager, expected_manager),
                Err(_) => {
                    panic!("expected error but got metadata manager : {}", manager)
                }
            },
            Err(err) => match expected {
                Ok(_) => panic!("expected Ok but got error: {}", err),
                Err(expected_err) => {
                    assert_eq!(format!("{}", err), format!("{}", expected_err))
                }
            },
        };
    }

    impl RoundtripTestData for v1alpha1::KafkaClusterSpec {
        fn roundtrip_test_data() -> Vec<Self> {
            yaml_from_str_singleton_map(indoc::indoc! {r#"
              - image:
                  productVersion: 1.2.3
                  pullPolicy: IfNotPresent
                clusterOperation:
                  reconciliationPaused: false
                  stopped: true
                clusterConfig:
                  metadataManager: KRaft
                  authentication:
                    - authenticationClass: my-kerberos
                  authorization:
                    opa:
                      configMapName: opa
                      package: kafka
                  tls:
                    internalSecretClass: null
                    serverSecretClass: tls
                  vectorAggregatorConfigMapName: vector-aggregator-discovery
                controllers:
                  envOverrides:
                    COMMON_VAR: role-value
                    ROLE_VAR: role-value
                  config:
                    logging:
                      enableVectorAgent: true
                    requestedSecretLifetime: 7d
                    gracefulShutdownTimeout: 30s
                  configOverrides:
                    controller.properties:
                      log.cleaner.threads: "5"
                  podOverrides:
                    spec:
                      containers:
                        - name: vector
                          volumeMounts:
                            - name: prepared-logs
                              mountPath: /stackable/log/prepared-logs
                      volumes:
                        - name: prepared-logs
                          configMap:
                            name: prepared-logs
                  roleGroups:
                    default:
                      replicas: 1
                      configOverrides:
                        controller.properties:
                          log.cleaner.threads: "10"
                      envOverrides:
                        COMMON_VAR: group-value
                        GROUP_VAR: group-value
                brokers:
                  configOverrides:
                    broker.properties:
                      compression.type: uncompressed
                  envOverrides:
                    COMMON_VAR: role-value
                    ROLE_VAR: role-value
                  config:
                    logging:
                      enableVectorAgent: true
                    requestedSecretLifetime: 7d
                    gracefulShutdownTimeout: 30s
                    bootstrapListenerClass: cluster-internal
                    brokerListenerClass: cluster-internal
                  roleGroups:
                    default:
                      replicas: 1
                      configOverrides:
                        broker.properties:
                          compression.type: snappy
                      envOverrides:
                        COMMON_VAR: group-value
                        GROUP_VAR: group-value
        "#})
            .expect("Failed to parse KafkaClusterSpec YAML")
        }
    }
}
