//go:build envtest

package envtest_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The names below are pinned rather than imported. The EnvoyFilter name is
// stored on live objects, and the two filter names are what the gateway's
// shared ExtProc filters are called in the vendored EnvoyFilter, so a rename
// in the controller must fail this suite.
const (
	batchExemptionFilterPrefix = "maas-batch-extproc-bypass-"
	sharedPreAuthFilter        = "envoy.filters.http.ext_proc.ipp-pre"
	sharedPostAuthFilter       = "envoy.filters.http.ext_proc.ipp"
)

// batchAPIRoute is an HTTPRoute for the Batch API attached to the tenant's
// gateway. Rules 0 and 1 are the ones the batch-gateway chart renders; rule 2
// also takes a path that is not the Batch API's.
func batchAPIRoute(namespace, name string) *unstructured.Unstructured {
	prefix := func(value string) map[string]any {
		return map[string]any{"path": map[string]any{"type": "PathPrefix", "value": value}}
	}
	backend := []any{map[string]any{"name": name, "port": int64(8000)}}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1",
		"kind":       "HTTPRoute",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec": map[string]any{
			"parentRefs": []any{map[string]any{"name": gatewayName, "namespace": gatewayNamespace}},
			"rules": []any{
				map[string]any{"matches": []any{prefix("/v1/batches")}, "backendRefs": backend},
				map[string]any{"matches": []any{prefix("/v1/files")}, "backendRefs": backend},
				map[string]any{"matches": []any{prefix("/v1/batches"), prefix("/v1/responses")}, "backendRefs": backend},
			},
		},
	}}
}

// namedRuleRoute is a route on the tenant's gateway whose only rule carries a
// name. Istio names the rule's Envoy route by that name alone.
func namedRuleRoute(namespace, name, ruleName string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1",
		"kind":       "HTTPRoute",
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec": map[string]any{
			"parentRefs": []any{map[string]any{"name": gatewayName, "namespace": gatewayNamespace}},
			"rules": []any{map[string]any{
				"name":        ruleName,
				"matches":     []any{map[string]any{"path": map[string]any{"type": "PathPrefix", "value": "/llm/model"}}},
				"backendRefs": []any{map[string]any{"name": name, "port": int64(8000)}},
			}},
		},
	}}
}

// ownedByBatchGateway marks the route as rendered by the batch operator for an
// LLMBatchGateway, which the operator makes its controller owner. No garbage
// collector runs here, so the owner does not have to exist.
func ownedByBatchGateway(route *unstructured.Unstructured) *unstructured.Unstructured {
	controller := true
	route.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "batch.llm-d.ai/v1alpha1", Kind: "LLMBatchGateway",
		Name: "batch-gateway", UID: "5c1f3f0e-6f0b-4d53-9d0a-0f3d6c0c7b11", Controller: &controller,
	}})
	return route
}

// acceptRoute reports the route Accepted by the tenant's gateway.
func acceptRoute(t *testing.T, c client.Client, route *unstructured.Unstructured) {
	t.Helper()
	require.NoError(t, markRouteAccepted(t.Context(), c, route.GetNamespace(), route.GetName()))
}

// dropRouteStatus removes the gateway's verdict from the route's status, as
// its Gateway controller does once the route no longer attaches to it.
func dropRouteStatus(t *testing.T, c client.Client, route *unstructured.Unstructured) {
	t.Helper()
	latest := &unstructured.Unstructured{}
	latest.SetGroupVersionKind(route.GroupVersionKind())
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(route), latest))
	require.NoError(t, unstructured.SetNestedSlice(latest.Object, []any{}, "status", "parents"))
	require.NoError(t, c.Status().Update(t.Context(), latest))
}

// batchExemptRoutes reads the Envoy route names on which the tenant's gateway
// turns the shared ExtProc off. found is false when the tenant has no batch
// exemption at all.
func batchExemptRoutes(ctx context.Context, c client.Client, tenantName string) (names []string, found bool, err error) {
	filter := &unstructured.Unstructured{}
	filter.SetAPIVersion("networking.istio.io/v1alpha3")
	filter.SetKind("EnvoyFilter")
	err = c.Get(ctx, client.ObjectKey{Namespace: gatewayNamespace, Name: batchExemptionFilterPrefix + tenantName}, filter)
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	patches, _, err := unstructured.NestedSlice(filter.Object, "spec", "configPatches")
	if err != nil {
		return nil, true, err
	}
	for _, raw := range patches {
		patch, _ := raw.(map[string]any)
		name, _, _ := unstructured.NestedString(patch, "match", "routeConfiguration", "vhost", "route", "name")
		for _, extProc := range []string{sharedPreAuthFilter, sharedPostAuthFilter} {
			disabled, _, _ := unstructured.NestedBool(patch, "patch", "value", "typed_per_filter_config", extProc, "disabled")
			if !disabled {
				// Half an exemption still strips the identity or caps the body.
				return nil, true, fmt.Errorf("route %s is exempted but keeps %s on", name, extProc)
			}
		}
		names = append(names, name)
	}
	return names, true, nil
}

func awaitBatchExemption(t *testing.T, c client.Client, tenantName string, want []string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, found, err := batchExemptRoutes(t.Context(), c, tenantName)
		require.NoError(collect, err)
		require.True(collect, found, "tenant %s has no batch exemption", tenantName)
		require.Equal(collect, want, got)
	}, eventTimeout, pollInterval, "the route's own event must exempt its batch rules; no requeue is due in time")
}

func awaitNoBatchExemption(t *testing.T, c client.Client, tenantName string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, found, err := batchExemptRoutes(t.Context(), c, tenantName)
		require.NoError(collect, err)
		require.False(collect, found, "tenant %s still exempts %v", tenantName, got)
	}, eventTimeout, pollInterval, "the route's own event must remove the exemption; no requeue is due in time")
}

func testBatchRouteExemption(t *testing.T, c client.Client) {
	t.Helper()
	// Given an existing Praxis tenant whose gateway has no Batch API route.
	const namespace = "batch-exemption"
	const batchNamespace = "batch-api"
	maas := maasFixture{client: c}
	maas.existingPraxisTenant(t, namespace)
	awaitPraxisInstalled(t, c, namespace)
	_, found, err := batchExemptRoutes(t.Context(), c, namespace)
	require.NoError(t, err)
	require.False(t, found, "a tenant without a batch route has a batch exemption")
	createNamespace(t, c, batchNamespace)

	// When an admin attaches a hand-written batch route, and the gateway accepts it.
	handWritten := batchAPIRoute(batchNamespace, "hand-written")
	require.NoError(t, c.Create(t.Context(), handWritten))
	acceptRoute(t, c, handWritten)

	// And the batch operator renders the route of an LLMBatchGateway.
	route := ownedByBatchGateway(batchAPIRoute(batchNamespace, "batch-gateway-apiserver"))
	require.NoError(t, c.Create(t.Context(), route))

	// Then nothing is exempted while the gateway has not accepted that route.
	assert.Never(t, func() bool {
		_, found, err := batchExemptRoutes(t.Context(), c, namespace)
		return err != nil || found
	}, time.Second, pollInterval, "a route the gateway has not accepted was exempted, or the exemption could not be read")

	// When the gateway accepts it. Only its status changes.
	acceptRoute(t, c, route)

	// Then the shared ExtProc is off on the operator route's two batch rules,
	// and on nothing else: not on its rule that also takes another path, and
	// not on the hand-written route.
	exempt := []string{batchNamespace + ".batch-gateway-apiserver.0", batchNamespace + ".batch-gateway-apiserver.1"}
	awaitBatchExemption(t, c, namespace, exempt)

	// When another route names a rule after the Envoy route of the first batch
	// rule, and the gateway accepts it. Istio would give both rules that name.
	named := namedRuleRoute(batchNamespace, "named-rule", exempt[0])
	require.NoError(t, c.Create(t.Context(), named))
	acceptRoute(t, c, named)

	// Then that name is no longer exempted: the override would turn the shared
	// ExtProc off on the named rule as well.
	awaitBatchExemption(t, c, namespace, exempt[1:])

	// When the named rule is gone.
	require.NoError(t, c.Delete(t.Context(), named))

	// Then both batch rules are exempted again.
	awaitBatchExemption(t, c, namespace, exempt)

	// When the route is detached from the gateway. Again only its status changes.
	dropRouteStatus(t, c, route)

	// Then the exemption is removed.
	awaitNoBatchExemption(t, c, namespace)

	// When the gateway accepts it again, and the LLMBatchGateway is then
	// deleted, which deletes the route it owns.
	acceptRoute(t, c, route)
	awaitBatchExemption(t, c, namespace, exempt)
	require.NoError(t, c.Delete(t.Context(), route))

	// Then the exemption is removed with the gateway's last batch route.
	awaitNoBatchExemption(t, c, namespace)
}
