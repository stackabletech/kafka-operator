//! The update_status step in the KafkaCluster controller.

use snafu::{ResultExt, Snafu};
use stackable_operator::{
    client::Client,
    k8s_openapi::api::apps::v1::StatefulSet,
    kube::core::DeserializeGuard,
    status::condition::{
        ClusterCondition, compute_conditions, operations::ClusterOperationsConditionBuilder,
        statefulset::StatefulSetConditionBuilder,
    },
    v2::cluster_status,
};
use strum::{EnumDiscriminants, IntoStaticStr};

use crate::{
    built_info,
    controller::{
        Applied, CONTROLLER_NAME, KraftBootstrapController, KubernetesResources, OPERATOR_NAME,
        PRODUCT_NAME,
    },
    crd::{KAFKA_OPERATOR_NAME, KafkaClusterStatus, v1alpha1},
};

#[derive(Snafu, Debug, EnumDiscriminants)]
#[strum_discriminants(derive(IntoStaticStr))]
pub enum Error {
    #[snafu(display("failed to update status"))]
    ApplyStatus {
        source: stackable_operator::client::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// Patches the conditions in the status of the [`v1alpha1::KafkaCluster`] after a reconciliation
/// failed.
///
/// All other status fields are not part of the patch and keep their values. There are no applied
/// resources, so the deployed StatefulSets are listed instead.
///
/// Keeping the other status fields matters for the persisted KRaft bootstrap controller: after a
/// failed reconciliation, its current value is not known for sure. The reconciled object comes
/// from a cache which may be stale, and the value may have been persisted in this very
/// reconciliation before a later step failed.
///
/// `observedGeneration` is not changed, so that a value lower than `metadata.generation` shows
/// that the current spec is not applied.
///
/// The error is not part of the status. The controller publishes it as a Kubernetes Event.
///
/// `kafka` may be invalid, i.e. it could not be deserialized. The status is updated in this case
/// as well.
pub async fn update_status_after_error(
    client: &Client,
    kafka: &DeserializeGuard<v1alpha1::KafkaCluster>,
) {
    let stateful_sets = cluster_status::list_deployed_workloads::<StatefulSet>(
        client,
        &PRODUCT_NAME,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
        kafka,
    )
    .await;
    let ss_cond_builder = StatefulSetConditionBuilder::from_stateful_sets(stateful_sets);

    cluster_status::update_status_after_error(
        client,
        &kafka.0,
        |kafka| &kafka.spec.cluster_operation,
        &[&ss_cond_builder],
    )
    .await;
}

/// Computes the cluster status from the applied resources and patches it onto the
/// [`v1alpha1::KafkaCluster`]. Takes [`KubernetesResources<Applied>`] so the type system
/// proves the status derives from applied resources, not merely built ones.
///
/// The status always includes the persisted KRaft bootstrap controller of the applied resources:
/// the status is written with server-side apply, which removes fields this field manager wrote
/// before but omits now.
///
/// The status is only patched if it changed, so that the operator does not trigger its own watch.
pub async fn update_status(
    client: &Client,
    kafka: &v1alpha1::KafkaCluster,
    applied: KubernetesResources<Applied>,
) -> Result<()> {
    let status = build_status(
        kafka,
        applied.stateful_sets,
        applied.kraft_bootstrap_controller,
    );

    if kafka.status.as_ref() != Some(&status) {
        client
            .apply_patch_status(KAFKA_OPERATOR_NAME, kafka, &status)
            .await
            .context(ApplyStatusSnafu)?;
    }

    Ok(())
}

fn build_status(
    kafka: &v1alpha1::KafkaCluster,
    stateful_sets: Vec<StatefulSet>,
    kraft_bootstrap_controller: Option<KraftBootstrapController>,
) -> KafkaClusterStatus {
    // A paused reconciliation succeeds without applying the spec, so the operator version which
    // applied it keeps its value.
    let reconciled_by_operator_version = if kafka.spec.cluster_operation.reconciliation_paused {
        kafka
            .status
            .as_ref()
            .and_then(|status| status.reconciled_by_operator_version.clone())
    } else {
        Some(built_info::PKG_VERSION.to_owned())
    };

    KafkaClusterStatus {
        conditions: build_cluster_conditions(kafka, Some(stateful_sets)),
        observed_generation: kafka.metadata.generation,
        reconciled_by_operator_version,
        kraft_bootstrap_controller_node_id: kraft_bootstrap_controller
            .map(KraftBootstrapController::node_id),
    }
}

fn build_cluster_conditions(
    kafka: &v1alpha1::KafkaCluster,
    stateful_sets: Option<Vec<StatefulSet>>,
) -> Vec<ClusterCondition> {
    // The brokers and controllers run in StatefulSets.
    let ss_cond_builder = StatefulSetConditionBuilder::from_stateful_sets(stateful_sets);

    let cluster_operation_cond_builder =
        ClusterOperationsConditionBuilder::new(&kafka.spec.cluster_operation);

    compute_conditions(kafka, &[&ss_cond_builder, &cluster_operation_cond_builder])
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use stackable_operator::{
        k8s_openapi::api::apps::v1::{StatefulSetSpec, StatefulSetStatus},
        status::condition::{ClusterConditionStatus, ClusterConditionType},
    };

    use super::*;
    use crate::controller::test_support::minimal_kafka;

    /// A cluster at the given generation, as it is before its first reconciliation.
    fn kafka(generation: i64) -> v1alpha1::KafkaCluster {
        let mut kafka = minimal_kafka(
            r#"
            apiVersion: kafka.stackable.tech/v1alpha1
            kind: KafkaCluster
            metadata:
              name: simple-kafka
              namespace: default
              uid: 12345678-1234-1234-1234-123456789012
            spec:
              image:
                productVersion: 3.9.2
              clusterConfig:
                metadataManager: KRaft
              controllers:
                roleGroups:
                  default:
                    replicas: 3
              brokers:
                roleGroups:
                  default:
                    replicas: 3
            "#,
        );
        kafka.metadata.generation = Some(generation);
        kafka
    }

    fn stateful_set(replicas: i32, available_replicas: i32) -> StatefulSet {
        StatefulSet {
            spec: Some(StatefulSetSpec {
                replicas: Some(replicas),
                ..StatefulSetSpec::default()
            }),
            status: Some(StatefulSetStatus {
                available_replicas: Some(available_replicas),
                ..StatefulSetStatus::default()
            }),
            ..StatefulSet::default()
        }
    }

    fn condition(
        conditions: &[ClusterCondition],
        type_: ClusterConditionType,
    ) -> &ClusterCondition {
        conditions
            .iter()
            .find(|condition| condition.type_ == type_)
            .expect("the condition should be set")
    }

    #[test]
    fn successful_reconciliation_sets_the_observed_generation() {
        let status = build_status(&kafka(2), vec![stateful_set(3, 3)], None);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            ClusterConditionStatus::True,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }

    #[test]
    fn successful_reconciliation_sets_the_operator_version() {
        let status = build_status(&kafka(2), vec![stateful_set(3, 3)], None);

        assert_eq!(
            Some(built_info::PKG_VERSION),
            status.reconciled_by_operator_version.as_deref()
        );
    }

    #[rstest]
    #[case::persisted(Some(KraftBootstrapController::Persisted(42)), Some(42))]
    #[case::none(None, None)]
    fn successful_reconciliation_keeps_the_kraft_bootstrap_controller(
        #[case] kraft_bootstrap_controller: Option<KraftBootstrapController>,
        #[case] expected_node_id: Option<u32>,
    ) {
        let status = build_status(
            &kafka(1),
            vec![stateful_set(3, 3)],
            kraft_bootstrap_controller,
        );

        assert_eq!(expected_node_id, status.kraft_bootstrap_controller_node_id);
    }

    #[test]
    fn paused_reconciliation_keeps_the_operator_version() {
        let mut kafka = kafka(1);
        kafka.status = Some(build_status(&kafka, vec![stateful_set(3, 3)], None));
        if let Some(status) = &mut kafka.status {
            status.reconciled_by_operator_version = Some("previous-version".to_owned());
        }
        kafka.metadata.generation = Some(2);
        kafka.spec.cluster_operation.reconciliation_paused = true;

        let status = build_status(&kafka, vec![stateful_set(3, 3)], None);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some("previous-version"),
            status.reconciled_by_operator_version.as_deref()
        );
    }

    /// Nothing was applied yet.
    #[test]
    fn paused_first_reconciliation_sets_no_operator_version() {
        let mut kafka = kafka(1);
        kafka.spec.cluster_operation.reconciliation_paused = true;

        let status = build_status(&kafka, vec![stateful_set(3, 3)], None);

        assert_eq!(Some(1), status.observed_generation);
        assert_eq!(None, status.reconciled_by_operator_version);
    }

    #[test]
    fn status_is_unchanged_if_nothing_changed() {
        let mut kafka = kafka(1);
        kafka.status = Some(build_status(
            &kafka,
            vec![stateful_set(3, 3)],
            Some(KraftBootstrapController::Persisted(42)),
        ));

        let status = build_status(
            &kafka,
            vec![stateful_set(3, 3)],
            Some(KraftBootstrapController::Persisted(42)),
        );

        assert_eq!(kafka.status, Some(status));
    }

    #[rstest]
    #[case::available(Some(vec![stateful_set(3, 3)]), ClusterConditionStatus::True)]
    #[case::replicas_missing(Some(vec![stateful_set(3, 2)]), ClusterConditionStatus::False)]
    #[case::no_stateful_sets(Some(vec![]), ClusterConditionStatus::False)]
    #[case::unknown(None, ClusterConditionStatus::Unknown)]
    fn availability_is_derived_from_the_stateful_sets(
        #[case] stateful_sets: Option<Vec<StatefulSet>>,
        #[case] expected_status: ClusterConditionStatus,
    ) {
        let conditions = build_cluster_conditions(&kafka(1), stateful_sets);

        assert_eq!(
            expected_status,
            condition(&conditions, ClusterConditionType::Available).status
        );
    }

    #[test]
    fn paused_reconciliation_is_shown_in_the_conditions() {
        let mut kafka = kafka(1);
        kafka.spec.cluster_operation.reconciliation_paused = true;

        let conditions = build_cluster_conditions(&kafka, Some(vec![stateful_set(3, 3)]));

        assert_eq!(
            ClusterConditionStatus::True,
            condition(&conditions, ClusterConditionType::ReconciliationPaused).status
        );
    }
}
