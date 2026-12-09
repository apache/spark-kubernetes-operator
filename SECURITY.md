# Security policy

## Reporting a vulnerability

To report a security vulnerability in apache/spark-kubernetes-operator, follow the ASF security process at <https://www.apache.org/security/>.  Reports can be sent privately to security@apache.org or to private@spark.apache.org.

## Threat model

This repository extend K8s resource manager to manage Apache Spark applications via Operator Pattern. Apache Spark's security guidance for operators — covering authentication, encryption, access control, Kerberos integration, trust boundaries, environmental assumptions, security properties provided and not provided, and downstream operator responsibilities — is documented at:

<https://spark.apache.org/docs/latest/security.html>

Automated security scanning agents should consult that document for the project's in-scope / out-of-scope declarations before reporting issues.

## Trust assumptions

Users who can create or update `SparkApplication` or `SparkCluster` resources are trusted within the
RBAC scope that the cluster administrator grants to the operator. The operator acts on their behalf
with its own service account, not with the permissions of the user who created the resource.

The operator builds the driver of a `SparkApplication` from its Spark configuration by running
Apache Spark's submission code in the operator's process. Apache Spark designs some configurations
for `spark-submit`, where the submission code reads files, fetches URLs, and loads classes on the
submitting machine. In the operator, the submitting machine is the operator's container. For
example, a configuration can make the submission code copy a file of the operator's container into
a resource of the application. Therefore, the users who can create or update `SparkApplication`
resources are also trusted with the files in the operator's container, including its service
account token, and with the network position of the operator. Filtering Spark configurations
cannot prevent this, because such configurations are open-ended and change with Apache Spark
releases.

By default, the Helm chart grants the operator cluster-wide permissions
(`operatorRbac.clusterRole.create: true` and `operatorRbac.clusterRoleBinding.create: true`).
Restricting `spark.kubernetes.operator.watchedNamespaces` limits which custom resources the operator
reconciles. It does not limit where the operator's service account may act.

Therefore, a single operator instance is not a tenant isolation boundary between the namespaces it
watches. For tenant isolation, run one operator instance per tenant and grant it namespace-scoped
permissions only: enable `operatorRbac.role.create` and `operatorRbac.roleBinding.create`, disable
`operatorRbac.clusterRole.create` and `operatorRbac.clusterRoleBinding.create`, and list only that
tenant's workload namespaces in `workloadResources.namespaces.data`. See
[docs/architecture.md](docs/architecture.md) and [docs/operations.md](docs/operations.md) for
running multiple operator instances on the same cluster. Install each operator instance in its own
namespace, because its service account may have permissions in that namespace, such as on the
ConfigMaps for the dynamic configuration.

To remove a user from an operator instance, treat the user as a holder of its service account.
Besides revoking the user's RBAC, delete the user's `SparkApplication` and `SparkCluster` resources
and the pods that their applications created, and rotate the secrets that the user could read.
Then, replace the operator pods, for example, with `kubectl rollout restart`, which invalidates the
service account tokens bound to the old pods. When the operator has cluster-wide permissions, also
review the audit logs for the requests made with the operator's service account from outside the
operator pods.

## Pod Security Admission

Cluster administrators should label workload namespaces with the desired
[Pod Security Admission](https://kubernetes.io/docs/concepts/security/pod-security-admission/) level.
The chosen level is enforced by the Kubernetes API server on every pod the operator launches,
whether or not a pod template is supplied. The pod template is, however, the only place to set the
pods' security context: Spark's default pods omit the fields that stricter profiles require (`runAsNonRoot`,
`allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `seccompProfile`), so running under a
stricter level requires supplying a pod template that carries them. A pod that does not meet the
enforced level is rejected by the API server, so the pods never start and the workload fails to
launch.

The operator passes these pod templates through unchanged. For a `SparkApplication`, the driver and
executor pods come from `.spec.driverSpec.podTemplateSpec` and `.spec.executorSpec.podTemplateSpec`,
mirroring Apache Spark's native `spark.kubernetes.[driver/executor].podTemplateFile` feature. For a
`SparkCluster`, the master and worker pods come from the StatefulSet pod templates
`.spec.masterSpec.statefulSetSpec.template` and `.spec.workerSpec.statefulSetSpec.template`.
