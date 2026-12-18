# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added

- Add the `config.containerdebug` field to roles and role groups ([#1081]).
- Add `status.observedGeneration` to the status of the KafkaCluster. It is the
  `metadata.generation` which was last reconciled successfully. If it is lower than the current
  one, then the current spec is not applied ([#1091]).
- Add `status.reconciledByOperatorVersion` to the status of the KafkaCluster. It is the version of
  the operator which last reconciled the cluster successfully, so it shows whether the cluster
  was reconciled after an operator upgrade ([#1091]).

### Changed

- Getting started guide uses a KRaft cluster instead of ZooKeeper and declares its topic with a
  KafkaTopic managed by the agent ([#1079]).
- Bump `stackable-operator` to 0.124.0 ([#1085]).
- All containers the operator creates now set `allowPrivilegeEscalation: false` and drop all
  capabilities, so product Pods meet the `restricted` Pod Security Standard ([#1085]).

### Fixed

- Fresh clusters created with `clusterOperation.reconciliationPaused` set to `true` no longer put
  the operator into an endless reconciliation loop ([#1085]).
- The Kafka broker and controller containers now report the exit status of the Kafka process.
  Previously the status was discarded and the containers always exited `0`, so a crashed Kafka was
  reported to Kubernetes as a clean exit. A container terminated by `SIGTERM` on Pod deletion now
  reports `143`, which `kubectl` shows as `Reason: Error` ([#1085]).
- A `KafkaCluster` with a non-ASCII `spec.image.productVersion` or custom image tag no longer
  crashes the operator. Resolving the product image panicked when it truncated the version label
  at a byte inside a multi-byte character, which put the operator into `CrashLoopBackOff` and
  stopped the reconciliation of every Kafka cluster until the object was deleted. The object
  is now rejected with a reconciliation error ([#1085]).
- Update the conditions of the KafkaCluster if the reconciliation failed. Before, they kept
  showing the state of the last successful reconciliation, e.g. `Available=True` or
  `ReconciliationPaused=True`. The error itself is not part of the status, it is only published
  as an Event ([#1091]).

[#1079]: https://github.com/stackabletech/kafka-operator/pull/1079
[#1081]: https://github.com/stackabletech/kafka-operator/pull/1081
[#1085]: https://github.com/stackabletech/kafka-operator/pull/1085
[#1091]: https://github.com/stackabletech/kafka-operator/pull/1091

## [26.7.1] - 2026-12-16

This release only contains dependency updates.

## [26.11.0] - 2026-11-20

### Fixed

- Compute the controller bootstrap id even when ZooKeeper is the metadata manager, to support
  KRaft migrations ([#1073]).
- docs: The ZooKeeper to KRaft migration guide was validated against the current operator and
  corrected ([#1073]).

[#1073]: https://github.com/stackabletech/kafka-operator/pull/1073

## [26.11.0-rc1] - 2026-11-19

### Added

- Support floating tags for product images via the new `spec.image.stackableVersionPolicy` field
  ([#1021]).
- Support Kerberos (GSSAPI) authentication on KRaft controllers, covering both
  broker-to-controller and controller-to-controller (Raft) traffic ([#1024]).
- The logs of the `containerdebug` process are now collected by the Vector agent and forwarded to
  the Vector aggregator ([#1055]).
- Support for Kafka 4.3.1 ([#1022]).
- Add `/ready` endpoint to the operator Deployment, which reports the CRD installation status ([#1029]).
- Brokers now have a default affinity to the OPA Pods when OPA authorization is configured ([#1035]).
- Add management access via `spec.clusterConfig.managementAccess`. When enabled, the operator
  deploys an agent per KafkaCluster, which authenticates anonymously or with a TLS client
  certificate ([#1028]).
- Add the KafkaTopic CRD to manage topics declaratively. The agent creates and adopts topics,
  replaces their configs with `configOverrides`, increases their partitions and optionally deletes
  them. The operator removes the finalizers of KafkaTopics whose KafkaCluster is deleted ([#1050]).
- The OPA authorizer is now also configured on KRaft controllers. Previously, requests that brokers
  forward to the controllers (e.g. creating or deleting topics) were not authorized at all.
  The Kafka nodes are now configured as super users, so that traffic between them does not hit OPA.
  Controllers now get the same affinity to OPA as brokers, which means users need to update their
  OPA rules for intra-node traffic. ([#1051]).
- New status field `status.kraftBootstrapControllerNodeId` that records the KRaft controller that
  bootstrapped the quorum. Previously a new controller role group would create a second quorum and
  thus make the cluster unusable. A node ID hash collision between role groups is now reported during
  validation, also in ZooKeeper mode ([#1061]).

### Changed

- BREAKING: `spec.image.stackableVersion` must now be a full, valid semver version, e.g. `26.7.1`.
  Abbreviated values such as `26.7` are no longer accepted ([#1021]).
- BREAKING: `spec.image.pullPolicy` now defaults to `IfNotPresent` for non-floating tags instead of
  always defaulting to `Always` ([#1021]).
- The dynamic KRaft quorum created by the operator is now scaled automatically. Previously,
  manual intervention was needed after every scale operation.
  This change introduces a new side-car container (`quorum-manager`) to all controller pods
  that adds the new controller to the voter list.
  On termination, a new `preStop` hook on the controller container (`kafka`) removes the pod from
  the voter list before shutdown.
  The controller `StatefulSet` is now scaled using `OrderedReady` instead of the `Parallel` strategy
  to ensure only one voter is added/removed at a time and thus keep the quorum healthy ([#1010]).
- BREAKING: KRaft nodes now authenticate each other only with their internal TLS certificates,
  also when Kerberos is enabled, and the CONTROLLER listener always requires a client certificate.
  Controllers use individual pod FQDNs for the bootstrap server list while brokers use headless
  Service of all controllers ([#1069]).
- Internal operator refactoring: introduce a build() step in the reconciler that
  assembles all relevant Kubernetes resources before anything is applied ([#985]).
- Bump stackable-operator to 0.121.0 ([#994], [#1011], [#1021], [#1029], [#1043]).
- The RBAC ServiceAccount and RoleBinding are now built with the operator-rs `v2::rbac`
  functions and carry the full set of recommended labels ([#990]).
- BREAKING: The `brokers` role is now required by the CRD; a KafkaCluster without it was
  previously accepted by the API server but failed reconciliation ([#990]).
- All product containers now run with `securityContext.runAsNonRoot` set to `true` to improve security ([#998]).
- The reconciler now applies resources and derives the cluster status in discrete
  apply and update_status steps ([#1000]).
- Environment variable overrides (`envOverrides`) are now merged into the operator-set
  environment variables by name, so an override replaces the operator's value instead of
  producing a duplicated entry whose precedence depended on Kubernetes' duplicate-name
  handling ([#1011]).
- Remove the `app.kubernetes.io/component` and `app.kubernetes.io/role-group` labels from the
  resources they don't apply to ([#1011], [#1052]).
- Make operations infallible where dependent on static inputs ([#1017]).
- Internal operator refactoring: build each role group through per-role modules (brokers,
  controllers) and a shared role group builder, with the broker and controller configuration held
  in typed fields of the validated cluster ([#1041]).
- Remove `serde_yaml` ([#1043]).
- All pods now set `securityContext.seccompProfile.type` to `RuntimeDefault` ([#1043]).
- Support Vector 0.58.0 ([#1039], [#1044], [#1046]).
- test: Update OPA to 1.20.2 in integration tests and docs example ([#1042]).
- The operator Deployment runs with a restricted security context and a read-only root filesystem, so it can be deployed into namespaces that enforce the `restricted` Pod Security Standard ([#1049]).
- The `/ready` endpoint of the operator now also waits for the KafkaTopic CRD. If the CRDs are not
  maintained by the operator (`maintenance.customResourceDefinitions.maintain: false`), install the
  KafkaTopic CRD together with the KafkaCluster CRD ([#1050]).

### Fixed

- Fix a longstanding problem of including empty `categories`, `shortNames` and `additionalPrinterColumns` in the CRDs,
  which could cause problems with GitOps tools (e.g. ArgoCD) reporting a diff in the custom resources.
  See [our internal issue](https://github.com/stackabletech/hdfs-operator/issues/626) and [the fix](https://github.com/kube-rs/kube/pull/2042) for details ([#998]).
- The operator now watches all resources that it creates and early-exits the reconcile action when the
  cluster is marked for deletion ([#1014]).
- A KRaft cluster without a `controllers` role is now rejected during validation.
  Previously, the operator would create a cluster consisting only of `brokers` which would never
  become healthy ([#1010]).
- `spec.clusterConfig.metadataManager` now uses PascalCase values (`ZooKeeper` and `KRaft`) as per
  Kubernetes conventions. The lowercase values `zookeeper` and `kraft` are deprecated, but are still
  accepted for backwards compatibility and may be removed in a future release ([#1034]).
- The `containerdebug` process writes its log file again. The operator set
  `CONTAINERDEBUG_LOG_DIRECTORY`, which containerdebug stopped reading in its version 0.2.0 when it
  moved to `stackable-telemetry`; the directory is now set via `FILE_LOG_DIRECTORY`. The file is
  rotated hourly and at most two files are kept, because rotation is opt-in ([#1055]).

### Removed

- BREAKING: The broker pod's separate `kcat-prober` sidecar container has been removed; its
  `kcat`-based readiness probe now runs directly on the `kafka` container instead (`kcat` has
  shipped in the same product image as `kafka` since #527, so the dedicated container/image was
  no longer needed). The `kcat-prober` value is no longer accepted in a broker's
  `logging.containers` CRD field ([#1010]).
- Support for Kafka 4.1.1 and 4.2.1 (deprecated) ([#1022], [#1047])

[#985]: https://github.com/stackabletech/kafka-operator/pull/985
[#990]: https://github.com/stackabletech/kafka-operator/pull/990
[#994]: https://github.com/stackabletech/kafka-operator/pull/994
[#998]: https://github.com/stackabletech/kafka-operator/pull/998
[#1000]: https://github.com/stackabletech/kafka-operator/pull/1000
[#1010]: https://github.com/stackabletech/kafka-operator/pull/1010
[#1011]: https://github.com/stackabletech/kafka-operator/pull/1011
[#1014]: https://github.com/stackabletech/kafka-operator/pull/1014
[#1017]: https://github.com/stackabletech/kafka-operator/pull/1017
[#1021]: https://github.com/stackabletech/kafka-operator/pull/1021
[#1022]: https://github.com/stackabletech/kafka-operator/pull/1022
[#1024]: https://github.com/stackabletech/kafka-operator/pull/1024
[#1028]: https://github.com/stackabletech/kafka-operator/pull/1028
[#1029]: https://github.com/stackabletech/kafka-operator/pull/1029
[#1034]: https://github.com/stackabletech/kafka-operator/pull/1034
[#1035]: https://github.com/stackabletech/kafka-operator/pull/1035
[#1039]: https://github.com/stackabletech/kafka-operator/pull/1039
[#1041]: https://github.com/stackabletech/kafka-operator/pull/1041
[#1042]: https://github.com/stackabletech/kafka-operator/pull/1042
[#1043]: https://github.com/stackabletech/kafka-operator/pull/1043
[#1044]: https://github.com/stackabletech/kafka-operator/pull/1044
[#1046]: https://github.com/stackabletech/kafka-operator/pull/1046
[#1047]: https://github.com/stackabletech/kafka-operator/pull/1047
[#1049]: https://github.com/stackabletech/kafka-operator/pull/1049
[#1050]: https://github.com/stackabletech/kafka-operator/pull/1050
[#1051]: https://github.com/stackabletech/kafka-operator/pull/1051
[#1052]: https://github.com/stackabletech/kafka-operator/pull/1052
[#1055]: https://github.com/stackabletech/kafka-operator/pull/1055
[#1061]: https://github.com/stackabletech/kafka-operator/pull/1061
[#1069]: https://github.com/stackabletech/kafka-operator/pull/1069

## [26.7.0] - 2026-07-21

## [26.7.0-rc1] - 2026-07-16

### Added

- BREAKING: Add required CLI argument and env var to set the image repository used to construct final product image names: `IMAGE_REPOSITORY` (`--image-repository`), eg. `oci.example.org/my/namespace` ([#961]).
- Add Kafka 3.9.2 and 4.2.1 in tests, docs, getting started guide, etc. ([#973]).

### Changed

- Bump stackable-operator to 0.113.3 ([#984]).
- Document Helm deployed RBAC permissions and remove unnecessary permissions ([#953]).
- BREAKING: `configOverrides` now only accepts the known config files (`broker.properties` and
  `security.properties` for brokers and `controller.properties` and `security.properties` for
  controllers).
  Previously, arbitrary file names were silently accepted and ignored ([#960]).
- Bump `stackable-operator` to 0.111.1 and snafu to 0.9 ([#960], [#961]).
- Internal operator refactoring: introduce dereference() and validate() steps in the reconciler ([#968]).
- BREAKING: Extend the subject DNs of TLS certificates with the FQDNs of the Kafka pods ([#972]).
- test: Bump vector-aggregator to 0.55.0, replace /graphql call with gRPC call ([#971]).
- BREAKING: Removed product-config machinery which is a breaking change in terms of configuration.
￼ Users relying on the product-config `properties.yaml` file have to set these properties via the CRD.
  Config and environment overrides are now merged directly from the CRD into the validated cluster.
  Version labels now include the tag or hash (previously just the version).
  The `--product-config` CLI flag is now a no-op ([#976]).

[#953]: https://github.com/stackabletech/kafka-operator/pull/953
[#960]: https://github.com/stackabletech/kafka-operator/pull/960
[#961]: https://github.com/stackabletech/kafka-operator/pull/961
[#968]: https://github.com/stackabletech/kafka-operator/pull/968
[#971]: https://github.com/stackabletech/kafka-operator/pull/971
[#972]: https://github.com/stackabletech/kafka-operator/pull/972
[#973]: https://github.com/stackabletech/kafka-operator/pull/973
[#976]: https://github.com/stackabletech/kafka-operator/pull/976
[#984]: https://github.com/stackabletech/kafka-operator/pull/984

## [26.3.0] - 2026-03-16

## [26.3.0-rc1] - 2026-03-16

### Added

- Add conversion webhook ([#937]).
- Support objectOverrides using `.spec.objectOverrides`.
  See [objectOverrides concepts page](https://docs.stackable.tech/home/nightly/concepts/overrides/#object-overrides) for details ([#927]).
- Added support for OPA/TLS ([#928]).
- Added experimental support for `4.1.1` ([#929])
- Enable the [restart-controller](https://docs.stackable.tech/home/nightly/commons-operator/restarter/), so that the Pods are automatically restarted on config changes ([#930], [#932]).

### Changed

- Bump stackable-operator to 0.108.0 and strum to 0.28 ([#943], [#945]).
- Gracefully shutdown all concurrent tasks by forwarding the SIGTERM signal ([#934]).
- Refactor: move server configuration properties from the command line to configuration files. ([#911]).
- Add support for ZooKeeper to KRaft migration ([#923]), ([#933]).
- Bump testing-tools to `0.3.0-stackable0.0.0-dev` ([#925]).

### Fixed

- Fix "404 page not found" error for the initial object list ([#945]).

### Removed

- Refactor: remove unused RBAC cluster role ([#914]).
- Refactor: remove superfluous and partly misconfigured Kafka listeners CLIENT_AUTH and CONTROLLER_AUTH ([#915]).
- Remove support for `3.7.2` and `4.1.0` ([#929])

[#911]: https://github.com/stackabletech/kafka-operator/pull/911
[#914]: https://github.com/stackabletech/kafka-operator/pull/914
[#915]: https://github.com/stackabletech/kafka-operator/pull/915
[#923]: https://github.com/stackabletech/kafka-operator/pull/923
[#925]: https://github.com/stackabletech/kafka-operator/pull/925
[#927]: https://github.com/stackabletech/kafka-operator/pull/927
[#928]: https://github.com/stackabletech/kafka-operator/pull/928
[#929]: https://github.com/stackabletech/kafka-operator/pull/929
[#930]: https://github.com/stackabletech/kafka-operator/pull/930
[#932]: https://github.com/stackabletech/kafka-operator/pull/932
[#933]: https://github.com/stackabletech/kafka-operator/pull/933
[#934]: https://github.com/stackabletech/kafka-operator/pull/934
[#937]: https://github.com/stackabletech/kafka-operator/pull/937
[#943]: https://github.com/stackabletech/kafka-operator/pull/943
[#945]: https://github.com/stackabletech/kafka-operator/pull/945

## [25.11.0] - 2025-11-07

## [25.11.0-rc1] - 2025-11-06

### Added

- Helm: Allow Pod `priorityClassName` to be configured ([#890]).
- Add experimental support for Kafka KRaft mode ([#889]).
- Add experimental support for Kafka `4.1.0` ([#889]).
- Add `prometheus.io/path|port|scheme` annotations to metrics service ([#897]).
- Add `client.properties` to the Kafka configuration config map ([#898]).

  Use this file together with the Kafka client shell scripts and preconfigured TLS settings.
  Unfortunately, when Kerberos is enabled this file is incomplete and must be edited first before it can be used.
- Add end-of-support checker ([#895]).
  - `EOS_CHECK_MODE` (`--eos-check-mode`) to set the EoS check mode. Currently, only "offline" is supported.
  - `EOS_INTERVAL` (`--eos-interval`) to set the interval in which the operator checks if it is EoS.
  - `EOS_DISABLED` (`--eos-disabled`) to disable the EoS checker completely.

### Changed

- Deprecate support for Kafka `3.7.2` ([#892]).
- BREAKING: The `<cluster>-<role>-<rolegroup>` rolegroup service was replaced with a `<cluster>-<role>-<rolegroup>-headless`
  and `<cluster>-<role>-<rolegroup>-metrics` rolegroup service ([#897]).
- Small cleanups and updates ([#900])
  - remove the metrics port from services that don't need it
  - use the new `server.yaml` for jmx configuration
  - update metrics tests
  - update monitoring doc
- Replace `kcat` with Kafka client scripts wherever possible ([#898]).
  At the moment, `kcat` is still used for liveliness probes and Kerberos tests.
- Bump stackable-operator to `0.100.1` ([#906]).

[#889]: https://github.com/stackabletech/kafka-operator/pull/889
[#890]: https://github.com/stackabletech/kafka-operator/pull/890
[#892]: https://github.com/stackabletech/kafka-operator/pull/892
[#895]: https://github.com/stackabletech/kafka-operator/pull/895
[#897]: https://github.com/stackabletech/kafka-operator/pull/897
[#898]: https://github.com/stackabletech/kafka-operator/pull/898
[#900]: https://github.com/stackabletech/kafka-operator/pull/900
[#906]: https://github.com/stackabletech/kafka-operator/pull/906

## [25.7.0] - 2025-07-23

## [25.7.0-rc1] - 2025-07-18

### Added

- Adds new telemetry CLI arguments and environment variables ([#851]).
  - Use `--file-log-max-files` (or `FILE_LOG_MAX_FILES`) to limit the number of log files kept.
  - Use `--file-log-rotation-period` (or `FILE_LOG_ROTATION_PERIOD`) to configure the frequency of rotation.
  - Use `--console-log-format` (or `CONSOLE_LOG_FORMAT`) to set the format to `plain` (default) or `json`.
- Add support for Kafka 3.9.1 ([#866]).
- Add RBAC rule to helm template for automatic cluster domain detection ([#878]).

### Changed

- BREAKING: Replace stackable-operator `initialize_logging` with stackable-telemetry `Tracing` ([#840], [#847], [#851]).
  - The console log level was set by `KAFKA_OPERATOR_LOG`, and is now set by `CONSOLE_LOG_LEVEL`.
  - The file log level was set by `KAFKA_OPERATOR_LOG`, and is now set by `FILE_LOG_LEVEL`.
  - The file log directory was set by `KAFKA_OPERATOR_LOG_DIRECTORY`, and is now set
    by `FILE_LOG_DIRECTORY` (or via `--file-log-directory <DIRECTORY>`).
  - Replace stackable-operator `print_startup_string` with `tracing::info!` with fields.
- BREAKING: Inject the vector aggregator address into the vector config using the env var `VECTOR_AGGREGATOR_ADDRESS` instead
    of having the operator write it to the vector config ([#844]).
- test: Bump to Vector `0.46.1` ([#855]).
- Use versioned common structs ([#861]).
- BREAKING: Previously this operator would hardcode the UID and GID of the Pods being created to 1000/0, this has changed now ([#862])
  - The `runAsUser` and `runAsGroup` fields will not be set anymore by the operator
  - The defaults from the docker images itself will now apply, which will be different from 1000/0 going forward
  - This is marked as breaking because tools and policies might exist, which require these fields to be set
- BREAKING: Bump stackable-operator to 0.94.0 and update other dependencies ([#878]).
  - The default Kubernetes cluster domain name is now fetched from the kubelet API unless explicitly configured.
  - This requires operators to have the RBAC permission to get nodes/proxy in the apiGroup "". The helm-chart takes care of this.
  - The CLI argument `--kubernetes-node-name` or env variable `KUBERNETES_NODE_NAME` needs to be set. The helm-chart takes care of this.
- The operator helm-chart now grants RBAC `patch` permissions on `events.k8s.io/events`,
  so events can be aggregated (e.g. "error happened 10 times over the last 5 minutes") ([#879]).

### Fixed

- Use `json` file extension for log files ([#846]).
- Fix a bug where changes to ConfigMaps that are referenced in the KafkaCluster spec didn't trigger a reconciliation ([#844]).
- Allow uppercase characters in domain names ([#878]).

### Removed

- test: ZooKeeper 3.9.2 removed ([#853]).
- Support for Kafka 3.7.1 and 3.8.0 removed ([#860]).
- Remove the `-nodeport` discovery ConfigMap ([#868]).
- Remove the `lastUpdateTime` field from the stacklet status ([#878]).
- Remove role binding to legacy service accounts ([#878]).

[#840]: https://github.com/stackabletech/kafka-operator/pull/840
[#844]: https://github.com/stackabletech/kafka-operator/pull/844
[#846]: https://github.com/stackabletech/kafka-operator/pull/846
[#847]: https://github.com/stackabletech/kafka-operator/pull/847
[#851]: https://github.com/stackabletech/kafka-operator/pull/851
[#853]: https://github.com/stackabletech/kafka-operator/pull/853
[#855]: https://github.com/stackabletech/kafka-operator/pull/855
[#860]: https://github.com/stackabletech/kafka-operator/pull/860
[#861]: https://github.com/stackabletech/kafka-operator/pull/861
[#862]: https://github.com/stackabletech/kafka-operator/pull/862
[#866]: https://github.com/stackabletech/kafka-operator/pull/866
[#868]: https://github.com/stackabletech/kafka-operator/pull/868
[#878]: https://github.com/stackabletech/kafka-operator/pull/878
[#879]: https://github.com/stackabletech/kafka-operator/pull/879

## [25.3.0] - 2025-03-21

### Deprecated

- The `-nodeport` discovery ConfigMaps have been deprecated for removal ([#813]).
  - Any existing uses should be migrated to the primary discovery ConfigMap instead.

### Added

- The lifetime of auto generated TLS certificates is now configurable with the role and roleGroup
  config property `requestedSecretLifetime`. This helps reduce frequent Pod restarts ([#796]).
- Run a `containerdebug` process in the background of each Kafka container to collect debugging information ([#803]).
- Aggregate emitted Kubernetes events on the CustomResources ([#809]).
- Support configuring JVM arguments ([#819]).
- Add Kafka 3.9.0 to tests ([#822]).

### Changed

- Bump `stackable-operator` to 0.87.0 and `stackable-versioned` to 0.6.0 ([#830]).
- Default to OCI for image metadata and product image selection ([#810]).
- Bump Kafka 3.7.1 to 3.7.2 in tests and getting_started, and bump upgrade testing from 3.7.1->3.8.0 to 3.8.0->3.9.0 ([#822]).
- docs: Update supported versions list ([#835]).

### Fixed

- Readiness probe fixed if Kerberos is enabled ([#833]).

[#796]: https://github.com/stackabletech/kafka-operator/pull/796
[#803]: https://github.com/stackabletech/kafka-operator/pull/803
[#809]: https://github.com/stackabletech/kafka-operator/pull/809
[#810]: https://github.com/stackabletech/kafka-operator/pull/810
[#813]: https://github.com/stackabletech/kafka-operator/pull/813
[#819]: https://github.com/stackabletech/kafka-operator/pull/819
[#822]: https://github.com/stackabletech/kafka-operator/pull/822
[#830]: https://github.com/stackabletech/kafka-operator/pull/830
[#833]: https://github.com/stackabletech/kafka-operator/pull/833
[#835]: https://github.com/stackabletech/kafka-operator/pull/835

## [24.11.1] - 2025-01-10

### Fixed

- BREAKING: Use distinct ServiceAccounts for the Stacklets, so that multiple Stacklets can be
  deployed in one namespace. Existing Stacklets will use the newly created ServiceAccounts after
  restart ([#793]).

[#793]: https://github.com/stackabletech/kafka-operator/pull/793

## [24.11.0] - 2024-11-18

### Added

- Support version `3.8.0` ([#753]).
- Add support for Kerberos authentication ([#762]).
- The operator can now run on Kubernetes clusters using a non-default cluster domain.
  Use the env var `KUBERNETES_CLUSTER_DOMAIN` or the operator Helm chart property `kubernetesClusterDomain` to set a non-default cluster domain ([#771]).

### Changed

- Reduce CRD size from `479KB` to `53KB` by accepting arbitrary YAML input instead of the underlying schema for the following fields ([#750]):
  - `podOverrides`
  - `affinity`
- Migrate to exposing Kafka using Listener Operator ([#443]).
  - BREAKING: The existing services will be migrated to the new format. Clients will need to re-read settings from the discovery configmap.
  - BREAKING: Kafka is now only accessible from within the Kubernetes cluster by default. Set listener classes manually to expose it to the outside world (again).
  - BREAKING: To complete an upgrade to this kafka-operator, all existing Kafka StatefulSets must be deleted manually. This will cause some downtime.

### Fixed

- Include the global Kafka bootstrap service (not the rolegroup-specific) DNS record as SAN entry in the generated
  certificates used by Kafka. This allows you to access Kafka brokers secured using TLS via the global bootstrap
  service ([#741]).
- An invalid `KafkaCluster` doesn't cause the operator to stop functioning ([#773]).

### Removed

- Remove versions `3.4.1`, `3.6.1`, `3.6.2` ([#753]).

[#443]: https://github.com/stackabletech/kafka-operator/pull/443
[#741]: https://github.com/stackabletech/kafka-operator/pull/741
[#750]: https://github.com/stackabletech/kafka-operator/pull/750
[#753]: https://github.com/stackabletech/kafka-operator/pull/753
[#762]: https://github.com/stackabletech/kafka-operator/pull/762
[#771]: https://github.com/stackabletech/kafka-operator/pull/771
[#773]: https://github.com/stackabletech/kafka-operator/pull/773

## [24.7.0] - 2024-07-24

### Added

- Support for versions `3.6.2`, `3.7.1` ([#723]).

### Changed

- Bump `stackable-operator` from `0.64.0` to `0.70.0` ([#725]).
- Bump `product-config` from `0.6.0` to `0.7.0` ([#725]).
- Bump other dependencies ([#728]).

### Removed

- Support for version `3.5.2` ([#723]).
- BREAKING: Remove field/arg `controller_config` from `kafka_controller::Ctx`
  struct and `create_controller` function ([#726]).

[#723]: https://github.com/stackabletech/kafka-operator/pull/723
[#725]: https://github.com/stackabletech/kafka-operator/pull/725
[#726]: https://github.com/stackabletech/kafka-operator/pull/726
[#728]: https://github.com/stackabletech/kafka-operator/pull/728

## [24.3.0] - 2024-03-20

### Added

- Various documentation of the CRD ([#645]).
- Helm: support labels in values.yaml ([#657]).
- Support new versions `3.5.2`, `3.6.1` ([#664]).

### Removed

- Support for versions `2.8.2`, `3.4.0`, `3.5.1` ([#664]).

### Fixed

- Processing of corrupted log events fixed; If errors occur, the error
  messages are added to the log event ([#715]).

[#645]: https://github.com/stackabletech/kafka-operator/pull/645
[#657]: https://github.com/stackabletech/kafka-operator/pull/657
[#664]: https://github.com/stackabletech/kafka-operator/pull/664
[#715]: https://github.com/stackabletech/kafka-operator/pull/715

## [23.11.0] - 2023-11-24

### Added

- Default stackableVersion to operator version. It is recommended to remove `spec.image.stackableVersion` from your custom resources ([#611], [#613]).
- Configuration overrides for the JVM security properties, such as DNS caching ([#616]).
- Support PodDisruptionBudgets ([#625]).
- Support new versions 2.8.2, 3.4.1, 3.5.1 ([#627]).
- Document internal clusterId check ([#631]).
- Support graceful shutdown ([#635]).

### Changed

- `vector` `0.26.0` -> `0.33.0` ([#612], [#627]).
- `operator-rs` `0.44.0` -> `0.55.0` ([#611], [#621], [#625], [#627]).
- [BREAKING]: Let secret-operator handle certificate conversion. Doing so we were able to remove the `prepare` init container
  with the effect, that you can't configure the log level for this container anymore.
  You need to remove the field `spec.brokers.config.logging.container.prepare` in case you have specified it ([#621]).
- Combine the operator lib and binary crates ([#638]).

### Removed

- Removed support for versions 2.7.1, 3.1.0, 3.2.0, 3.3.1 ([#627]).

[#611]: https://github.com/stackabletech/kafka-operator/pull/611
[#612]: https://github.com/stackabletech/kafka-operator/pull/612
[#613]: https://github.com/stackabletech/kafka-operator/pull/613
[#616]: https://github.com/stackabletech/kafka-operator/pull/616
[#621]: https://github.com/stackabletech/kafka-operator/pull/621
[#625]: https://github.com/stackabletech/kafka-operator/pull/625
[#627]: https://github.com/stackabletech/kafka-operator/pull/627
[#631]: https://github.com/stackabletech/kafka-operator/pull/631
[#635]: https://github.com/stackabletech/kafka-operator/pull/635
[#638]: https://github.com/stackabletech/kafka-operator/pull/638

## [23.7.0] - 2023-07-14

### Added

- Generate OLM bundle for Release 23.4.0 ([#585]).
- Fixed upgrade test on Openshift ([#585]).
- Missing CRD defaults for `status.conditions` field ([#588]).
- Support Kafka 3.4.0 ([#591]).
- Add support for resource quotas ([#595])
- Support podOverrides ([#602])

### Fixed

- Increase the size limit of the log volume ([#604])

### Changed

- `operator-rs` `0.40.2` -> `0.44.0` ([#583], [#604]).
- Use 0.0.0-dev product images for testing ([#584])
- Use testing-tools 0.2.0 ([#584])
- Added kuttl test suites ([#599])

[#583]: https://github.com/stackabletech/kafka-operator/pull/583
[#584]: https://github.com/stackabletech/kafka-operator/pull/584
[#585]: https://github.com/stackabletech/kafka-operator/pull/585
[#588]: https://github.com/stackabletech/kafka-operator/pull/588
[#591]: https://github.com/stackabletech/kafka-operator/pull/591
[#595]: https://github.com/stackabletech/kafka-operator/pull/595
[#599]: https://github.com/stackabletech/kafka-operator/pull/599
[#602]: https://github.com/stackabletech/kafka-operator/pull/602
[#604]: https://github.com/stackabletech/kafka-operator/pull/604

## [23.4.0] - 2023-04-17

### Added

- Enabled logging and log aggregation ([#547]).
- Deploy default and support custom affinities ([#557]).
- Openshift compatibility ([#572]).
- Extend cluster resources for status and cluster operation (paused, stopped) ([#574]).
- Cluster status conditions ([#575]).

### Changed

- `operator-rs` `0.30.1` -> `0.40.2` ([#545], [#572], [#574], [#577]).
- Bumped stackable versions to "23.4.0-rc1" ([#545]).
- Bumped kafka stackable versions to "23.4.0-rc2" ([#547]).
- Use operator-rs `build_rbac_resources` method ([#572]).
- Updated landing page and restructured usage guide ([#573]).

### Fixed

- Avoid empty log events dated to 1970-01-01 and improve the precision of the
  log event timestamps ([#577]).

[#545]: https://github.com/stackabletech/kafka-operator/pull/545
[#547]: https://github.com/stackabletech/kafka-operator/pull/547
[#557]: https://github.com/stackabletech/kafka-operator/pull/557
[#572]: https://github.com/stackabletech/kafka-operator/pull/572
[#573]: https://github.com/stackabletech/kafka-operator/pull/573
[#574]: https://github.com/stackabletech/kafka-operator/pull/574
[#575]: https://github.com/stackabletech/kafka-operator/pull/575
[#577]: https://github.com/stackabletech/kafka-operator/pull/577

## [23.1.0] - 2023-01-23

### Changed

- Fixed the RoleGroup `selector`. It was not used before. ([#530])
- Updated stackable image versions ([#513]).
- operator-rs: 0.26.0 -> 0.30.1 ([#519], [#530]).
- Don't run init container as root and avoid chmod and chowning ([#524]).
- [BREAKING] Use Product image selection instead of version. `spec.version` has been replaced by `spec.image` ([#482]).
- [BREAKING]: Removed tools image for init and get-svc container and replaced with Kafka product image. This means the latest stackable version has to be used in the product image selection ([#527])
- [BREAKING] Consolidated top-level configuration. Split up TLS encryption and authentication. Moved all top-level fields except `spec.image` below `spec.clusterConfig` ([#532]).

[#530]: https://github.com/stackabletech/kafka-operator/pull/530
[#482]: https://github.com/stackabletech/kafka-operator/pull/482
[#513]: https://github.com/stackabletech/kafka-operator/pull/513
[#519]: https://github.com/stackabletech/kafka-operator/pull/519
[#524]: https://github.com/stackabletech/kafka-operator/pull/524
[#527]: https://github.com/stackabletech/kafka-operator/pull/527
[#532]: https://github.com/stackabletech/kafka-operator/pull/532

## [0.8.0] - 2022-11-07

### Added

- Added default resource requests (memory and cpu) for Kafka pods ([#485]).
- Support for Kafka 3.3.1 ([#492]).
- Orphaned resources are deleted ([#495]).

### Changed

- Change port names from `http`/`https` to `kafka`/`kafka-tls` ([#472]).
- Role and rolegroup configurations are merged correctly ([#499]).
- operator-rs: 0.22.0 -> 0.26.0 ([#495], [#499]).

[#472]: https://github.com/stackabletech/kafka-operator/pull/472
[#485]: https://github.com/stackabletech/kafka-operator/pull/485
[#492]: https://github.com/stackabletech/kafka-operator/pull/492
[#495]: https://github.com/stackabletech/kafka-operator/pull/495
[#499]: https://github.com/stackabletech/kafka-operator/pull/499

## [0.7.0] - 2022-09-06

### Added

- BREAKING: TLS encryption and authentication support for internal and client communications. This is breaking for clients because the cluster is secured per default, which results in a client port change ([#442]).

### Changed

- operator-rs: 0.21.1 -> 0.22.0 ([#430]).
- Include chart name when installing with a custom release name ([#429], [#431]).
- Kafka init container now uses Stackable tools rather than Bitnami kubectl ([#434]).

[#429]: https://github.com/stackabletech/kafka-operator/pull/429
[#430]: https://github.com/stackabletech/kafka-operator/pull/430
[#431]: https://github.com/stackabletech/kafka-operator/pull/431
[#434]: https://github.com/stackabletech/kafka-operator/pull/434
[#442]: https://github.com/stackabletech/kafka-operator/pull/442

## [0.6.0] - 2022-06-30

### Added

- Reconciliation errors are now reported as Kubernetes events ([#346]).
- Support for Kafka 3.1.0 ([#347]).
- Use cli argument `watch-namespace` / env var `WATCH_NAMESPACE` to specify
  a single namespace to watch ([#351]).
- Optional CRD field `log4j` to adapt the `log4j.properties` ([#364]).
- PVCs for data storage, cpu and memory limits are now configurable ([#405]).
- Moved tests from integration tests repo to operator repo ([#409]).

### Changed

- `operator-rs` `0.10.0` → `0.21.1` ([#346], [#351], [#385], [#405]).
- `--kafka-broker-clusterrole` is now only accepted for the `run` subcommand ([#349]).
- BREAKING: Adapted the `opa` field in the crd to `opaConfigMapName` and fixed `authorizer.class.name` to `org.openpolicyagent.kafka.OpaAuthorizer` and `opa.authorizer.metrics.enabled` to `true`. Other settings can be changed via `configOverrides` ([#364]).
- BREAKING: `opaConfigMapName` in CRD adapted to `opa` using the `OpaConfig` from operator-rs ([#385]).
- BREAKING: Specifying the product version has been changed to adhere to [ADR018](https://docs.stackable.tech/home/contributor/adr/ADR018-product_image_versioning.html) instead of just specifying the product version you will now have to add the Stackable image version as well, so version: 3.1.0 becomes (for example) version: 3.1.0-stackable0 ([#409])

[#346]: https://github.com/stackabletech/kafka-operator/pull/346
[#347]: https://github.com/stackabletech/kafka-operator/pull/347
[#349]: https://github.com/stackabletech/kafka-operator/pull/349
[#351]: https://github.com/stackabletech/kafka-operator/pull/351
[#364]: https://github.com/stackabletech/kafka-operator/pull/364
[#385]: https://github.com/stackabletech/kafka-operator/pull/385
[#405]: https://github.com/stackabletech/kafka-operator/pull/405
[#409]: https://github.com/stackabletech/kafka-operator/pull/409

## [0.5.0] - 2022-02-14

### Changed

- Complete rework ([#256]).

[#256]: https://github.com/stackabletech/kafka-operator/pull/256

## [0.4.0] - 2021-12-06

- `operator-rs` `0.3.0` → `0.4.0` ([#214]).
- `stackable-opa-crd` `0.4.1` → `0.5.0` ([#214]).
- `stackable-zookeeper-crd` `0.4.1` → `0.5.0` ([#214]).
- Adapted pod image and container command to docker image ([#214]).
- Adapted documentation to represent new workflow with docker images ([#214]).

[#214]: https://github.com/stackabletech/kafka-operator/pull/214

## [0.3.0] - 2021-10-27

### Added

- Added versioning code from operator-rs for up and downgrades ([#167]).
- Added `ProductVersion` to status ([#167]).
- Added `Condition` to status ([#167]).
- Use sticky scheduler ([#181])
- Added support for Start, Stop Restart commands ([#194]).

### Changed

- `operator-rs` `0.2.2` → `0.3.0` ([#207]).
- `stackable-zookeeper-crd`: `0.2.0` → `0.4.1` ([#207]).
- `stackable-opa-crd`: `0.2.0` → `0.4.1` ([#207]).
- `kube-rs`: `0.58` → `0.60` ([#167]).
- `k8s-openapi` `0.12` → `0.13` and features: `v1_21` → `v1_22` ([#167]).
- `stackable-zookeeper-crd::util` to `stackable-zookeeper-crd::discovery` ([#194]).
- Moved CRD availability check to operator-binary ([#194]).

### Removed

- `kube-runtime` dependency ([#167]).

[#207]: https://github.com/stackabletech/kafka-operator/pull/207
[#181]: https://github.com/stackabletech/kafka-operator/pull/181
[#194]: https://github.com/stackabletech/kafka-operator/pull/194

## [0.2.1] - 2021-09-14

- Fixed Dockerfile to use the correct binary ([#167]).

[#167]: https://github.com/stackabletech/kafka-operator/pull/167

## [0.2.0] - 2021.09.10

### Changed

- **Breaking:** Repository structure was changed and the -server crate renamed to -binary. As part of this change the -server suffix was removed from both the package name for os packages and the name of the executable ([#157]).

[#157]: https://github.com/stackabletech/kafka-operator/pull/157

## [0.1.0] - 2021.09.07

### Added

- Initial release
