# Explicit infrastructure contexts for regional workers

> Experimental extension in the Numspot CAPO fork. Install the matching controller
> **and generated CRDs** before using this field. This is not a released upstream
> capability or a general multi-region control-plane feature.

## What changes

A native OpenStackMachine or OpenStackMachineTemplate can explicitly select its
same-namespace OpenStackCluster with `openStackClusterRef.name`. This selects the
native infrastructure context, not a different CAPI Cluster.

```text
one CAPI Cluster
  Paris worker template  -> Paris OpenStackCluster
  Warsaw worker template -> Warsaw OpenStackCluster
```

If the reference is omitted, CAPO keeps its existing canonical lookup using the
owning CAPI Cluster's infrastructure reference name. An explicit missing, invalid,
foreign, paused or deleting target is not silently replaced by that canonical
cluster. New provisioning waits/fails visibly; retained deleting targets remain
available to finish the cleanup of their existing machines.

The selected native cluster must have a CAPI Cluster owner reference matching the
actual owner namespace, name, group and UID. A non-controller CAPI owner reference
is accepted, including Composite's dual-ownership arrangement. Labels or matching
names alone do not authorize using a foreign cluster.

## Configure new template revisions

Use new MachineTemplate resources and update each MachineDeployment's native
infrastructure template reference. Do not add, remove or change the selector on
existing machines/templates; it is immutable. The field is available in both served
v1beta1 and v1beta2 machine APIs. It is forbidden in bastion machine configuration.

A Warsaw worker template, with example flavor/image names that must be replaced:

```yaml
apiVersion: infrastructure.cluster.x-k8s.io/v1beta2
kind: OpenStackMachineTemplate
metadata:
  name: warsaw-workers-regional-v1
  namespace: default
spec:
  template:
    spec:
      openStackClusterRef:
        name: demo-infra-waw
      flavor:
        filter:
          name: REPLACE_WITH_WARSAW_FLAVOR
      image:
        filter:
          name: REPLACE_WITH_WARSAW_IMAGE
```

The Paris template should likewise explicitly select the canonical Paris native
cluster, for example `openStackClusterRef: {name: demo-infra}`. This also applies to
a canonical CAPO control-plane template if it participates in the same CAPI Cluster.
Use the correct regional CAPI failureDomain/availability zone on each worker pool.
The selector does not infer a region from an AZ name or aggregate native AZs.

Keep the MachineDeployment's original CAPI `clusterName` and real Cluster labels.
Keep its bootstrap reference matched to the selected regional provider. There is
no extra CAPI Cluster and no CompositeMachine in this architecture.

### Credentials and native defaults

Normally omit the machine/template `identityRef` and inherit the selected native
cluster's whole identity reference. The selected cluster supplies its regional
network, subnet, managed worker security group and tag defaults.

For an explicit cluster selector, any supplied machine/template identity reference
must match the selected native cluster identity (an omitted type is treated as
`Secret`). Independent cross-context credential overrides are unsupported for this
opt-in mode: they would invalidate native infrastructure consumer protection.
Legacy resources without the new selector retain native override semantics.

Existing OpenStackServer identity/defaults are snapshots, not automatically moved
when configuration changes. Scope-changing identity/Secret updates are unsupported;
credential rotation must keep the actual account/region/service scope unchanged.
A Secret name or profile region label alone is not proof of physical cloud scope.

ProviderID retains CAPO's documented behavior: an explicit machine identity region
can qualify the ID; an inherited cluster region does not silently change legacy
IDs. Ensure the Node/kubelet bootstrap provider ID matches CAPO's Machine provider
ID. Do not rewrite existing bootstrap sources or immutable profile pins to force a
migration; arrange new approved revisions/replacement if a change is needed.

## Initial safety boundary

- Noncanonical contexts are for **workers only**. Noncanonical control-plane
  placement is rejected; canonical control-plane/API ingress behavior is unchanged.
- The noncanonical native cluster must disable managed API load balancers and API
  floating IPs, and supply the existing shared control-plane endpoint. When the
  owner CAPI endpoint is known, they must match.
- All native contexts sharing the owner Cluster must have bastions disabled, with
  no pre-existing shared bastion object. Otherwise reconciliation is blocked before
  cloud operations. Verify any old bastion cleanup before enabling the pattern;
  do not delete an unknown server merely to clear this check.
- Identical native identity references are rejected in a multi-context composition.
  Different references are not sufficient proof of isolation: actual project,
  region and service endpoints must be distinct and verified for the deployment.
- Same-scope managed infrastructure contexts can collide on legacy cloud resource
  names. This extension does not rename or migrate those resources.
- Inter-region routing, security-group connectivity, CNI, cloud-controller-manager,
  storage and workload latency need their own native-stack configuration.

Cloud client caching now includes effective region and CA trust data in addition
to parsed cloud credentials. It must not reuse a first-region client merely because
two identity references use the same cloud stanza with different region overrides.

## Native deletion protection

CAPO classifies a native machine consumer using its explicit selected-cluster
reference and actual CAPI Machine ownership. An explicitly selected Paris machine
must not block the deletion of an unrelated Warsaw native cluster.

**Legacy machines without a selector keep broad same-owner protection.** Older
workarounds can use regional networks/credentials without recording a selected
cluster. Their real consumers cannot safely be inferred from canonical lookup alone.
Independent regional retirement therefore requires explicit selectors on all
participating CAPO machine/template revisions. Migrate through normal rollout,
not in-place mutation.

Missing or unreadable native machine evidence, inconsistent ownership/membership,
terminating consumers and invalid references retain protection. Other known native
provider kinds are not CAPO consumers. A selected parent's absent initialization or
network status is not proof that its machine/server never existed.

For Composite, keep its bootstrap-consumer guard as well as CAPO's native guard.
Infrastructure absence must be confirmed before bootstrap deletion. A mismatched
bootstrap/native reference must not allow live regional infrastructure to disappear.
Template-only or zero-replica pools must not later fall back to another region if
their selected infrastructure has been retired.

## Rollout and compatibility

1. Inventory actual VM/port IDs, projects and regions before changing any already
   affected installation. A client-cache correction cannot move resources that a
   prior wrong-region client may already have created.
2. Install matching CRDs and controller in a disposable management environment.
   Old schemas may prune/reject the field; old controllers may ignore it. Preflight
   that the server preserves the selector and the controller supports it.
3. Roll a small Warsaw worker pool using a new template, with explicit Paris and
   Warsaw bindings. Verify real Nova region, network/subnets/security groups,
   providerID equality and node joining.
4. Drain/delete Warsaw consumers and verify Warsaw cleanup while Paris remains
   unchanged. Unknown APIs/status are not proof of cloud resource absence.
5. Keep schema/controller support for the field until explicit-reference consumers
   are drained or replaced. Never downgrade CRDs to prune an immutable selector.

Unit, mocked-cloud and envtest checks do not establish real cloud isolation or
worker joining. This extension must not be treated as production-qualified without
the controlled two-region validation above.
