/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package tenant

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Batch API route exemption (RHAI-57731).
//
// batch-gateway serves the Batch API (/v1/batches, /v1/files) through a tenant
// Gateway on an HTTPRoute of its own, which the batch operator renders for an
// LLMBatchGateway. The shared ExtProc must not process that route: the
// post-auth stage removes the X-MaaS-* identity headers the batch API server
// reads its tenant from, and both stages buffer the request body under a
// limit far below a batch input file.
//
// The tenant reconcile therefore turns both shared ExtProc filters off on the
// batch rules of every such route its Gateway accepted. The overrides are
// HTTP_ROUTE patches matched on the Envoy route name, in an EnvoyFilter of
// their own per tenant Gateway: the route's namespace and name depend on the
// LLMBatchGateway, so they cannot be part of the vendored filter. The
// ExternalModel ExtProc filters need nothing, as they are off on every route
// but an ExternalModel's.
//
// With the shared ExtProc off, the route's backend receives the request as
// the gateway's auth left it, including the caller's credential header. The
// owner check below keeps a route from being exempted by accident. It is not
// a security boundary: whoever may create an HTTPRoute may also write an
// owner reference. The boundary is the Gateway's allowedRoutes, which decides
// who may attach a route at all.

const (
	// BatchExtProcBypassName is the base name of a tenant's batch exemption
	// EnvoyFilter. It does not start with a payload-processing name, so no
	// tenant name makes it equal to another tenant's resource.
	BatchExtProcBypassName = "maas-batch-extproc-bypass" //nolint:gosec // G101: a resource name, not a credential

	batchJobsPath  = "/v1/batches"
	batchFilesPath = "/v1/files"

	// The batch operator makes the LLMBatchGateway the controller owner of
	// everything it renders. The version is not compared, so a later API
	// version of the same kind still counts.
	batchGatewayGroup = "batch.llm-d.ai"
	batchGatewayKind  = "LLMBatchGateway"

	sharedPreAuthExtProcFilter  = "envoy.filters.http.ext_proc.ipp-pre"
	sharedPostAuthExtProcFilter = "envoy.filters.http.ext_proc.ipp"
	extProcPerRouteType         = "type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute"
)

func newHTTPRoute() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvkHTTPRoute)
	return u
}

// routeRules returns the route's spec.rules without copying them.
func routeRules(route *unstructured.Unstructured) []any {
	spec, _ := route.Object["spec"].(map[string]any)
	rules, _ := spec["rules"].([]any)
	return rules
}

// ruleMatches returns a rule's matches without copying them.
func ruleMatches(rule any) []any {
	fields, _ := rule.(map[string]any)
	matches, _ := fields["matches"].([]any)
	return matches
}

// matchedPath returns the path a match names as an exact path or as a prefix.
// PathPrefix is the default match type, and it ignores a trailing slash. A
// match without a path has none, and neither has a regular expression.
func matchedPath(match any) (string, bool) {
	fields, _ := match.(map[string]any)
	path, _ := fields["path"].(map[string]any)
	value, ok := path["value"].(string)
	if !ok {
		return "", false
	}
	switch kind, _ := path["type"].(string); kind {
	case "", "PathPrefix":
		return strings.TrimSuffix(value, "/"), true
	case "Exact":
		return value, true
	default:
		return "", false
	}
}

// isBatchRoute reports whether the route names /v1/batches in a path match
// that takes POST requests. It is the test maas-controller attaches the batch
// creation limit with (isBatchRoute there), so both controllers agree on what
// a Batch API route is. A wider prefix does not count: every model route has
// a rule that takes any path. A route for /v1/files alone may be another
// Files API.
func isBatchRoute(route *unstructured.Unstructured) bool {
	for _, rule := range routeRules(route) {
		for _, match := range ruleMatches(rule) {
			fields, _ := match.(map[string]any)
			if method, _ := fields["method"].(string); method != "" && method != "POST" {
				continue
			}
			if path, ok := matchedPath(match); ok && path == batchJobsPath {
				return true
			}
		}
	}
	return false
}

// controlledByBatchGateway reports whether an LLMBatchGateway is the
// controller owner of the route, as it is of every route the batch operator
// renders. A hand-written batch route has no such owner and stays on the
// shared ExtProc.
func controlledByBatchGateway(route *unstructured.Unstructured) bool {
	owner := metav1.GetControllerOf(route)
	if owner == nil || owner.Kind != batchGatewayKind {
		return false
	}
	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	return err == nil && gv.Group == batchGatewayGroup
}

// exemptBatchRoute reports whether the route is one whose batch rules leave
// the shared ExtProc.
func exemptBatchRoute(route *unstructured.Unstructured) bool {
	return isBatchRoute(route) && controlledByBatchGateway(route)
}

// batchRules returns the indices of the rules that serve the Batch API alone:
// every match of such a rule is the path /v1/batches or /v1/files. A rule that
// also matches another path stays on the shared ExtProc, as does a rule
// without matches, which takes every path.
//
// named holds the batch rules that carry a name. Istio names the Envoy routes
// of a rule "<namespace>.<HTTPRoute-name>.<rule-index>" and gives every match
// of the rule that one name, but a named rule gets its bare name instead,
// which a rule of any other route may share. An override on that name could
// reach those, so named rules are not exempted.
func batchRules(route *unstructured.Unstructured) (indices, named []int) {
	for index, rule := range routeRules(route) {
		matches := ruleMatches(rule)
		if len(matches) == 0 {
			continue
		}
		batchOnly := !slices.ContainsFunc(matches, func(match any) bool {
			path, ok := matchedPath(match)
			return !ok || (path != batchJobsPath && path != batchFilesPath)
		})
		if !batchOnly {
			continue
		}
		fields, _ := rule.(map[string]any)
		if name, _ := fields["name"].(string); name != "" {
			named = append(named, index)
			continue
		}
		indices = append(indices, index)
	}
	return indices, named
}

// parentGateway returns the Gateway a parent reference of a route in
// routeNamespace names. Gateway is the default kind, and the route's namespace
// the default namespace.
func parentGateway(parentRef any, routeNamespace string) (types.NamespacedName, bool) {
	ref, _ := parentRef.(map[string]any)
	if group, ok := ref["group"].(string); ok && group != gvkGateway.Group {
		return types.NamespacedName{}, false
	}
	if kind, ok := ref["kind"].(string); ok && kind != gvkGateway.Kind {
		return types.NamespacedName{}, false
	}
	name, _ := ref["name"].(string)
	if name == "" {
		return types.NamespacedName{}, false
	}
	namespace, _ := ref["namespace"].(string)
	if namespace == "" {
		namespace = routeNamespace
	}
	return types.NamespacedName{Namespace: namespace, Name: name}, true
}

// acceptedRouteGateways returns the Gateways that report Accepted=True for the
// route, on any listener.
func acceptedRouteGateways(route *unstructured.Unstructured) map[types.NamespacedName]struct{} {
	accepted := map[types.NamespacedName]struct{}{}
	status, _ := route.Object["status"].(map[string]any)
	parents, _ := status["parents"].([]any)
	for _, raw := range parents {
		parent, _ := raw.(map[string]any)
		gateway, ok := parentGateway(parent["parentRef"], route.GetNamespace())
		if !ok {
			continue
		}
		conditions, _ := parent["conditions"].([]any)
		if slices.ContainsFunc(conditions, func(raw any) bool {
			condition, _ := raw.(map[string]any)
			return condition["type"] == "Accepted" && condition["status"] == "True"
		}) {
			accepted[gateway] = struct{}{}
		}
	}
	return accepted
}

// batchRouteChanged passes the HTTPRoute events that can change a tenant's
// batch exemption. An update passes when either side is an exempt route, so a
// route that stops being one loses its override, and only when its spec, its
// owner or the Gateways that accept it changed: other status updates, such as
// the conditions Kuadrant writes, change none of them. The accepted Gateways
// are in the status, which a spec-only predicate would never see.
func batchRouteChanged() predicate.Funcs {
	exempt := func(obj client.Object) (*unstructured.Unstructured, bool) {
		route, ok := asUnstructured(obj)
		return route, ok && exemptBatchRoute(route)
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { _, ok := exempt(e.Object); return ok },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRoute, was := exempt(e.ObjectOld)
			newRoute, is := exempt(e.ObjectNew)
			if !was && !is {
				return false
			}
			return was != is || oldRoute.GetGeneration() != newRoute.GetGeneration() ||
				!maps.Equal(acceptedRouteGateways(oldRoute), acceptedRouteGateways(newRoute))
		},
		DeleteFunc:  func(e event.DeleteEvent) bool { _, ok := exempt(e.Object); return ok },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// maasTenantConfigsForBatchRoute maps a route to the tenants whose Gateway
// accepted it: no other tenant's exemption names the route. The watch maps an
// update for the route as it was and as it is, so the tenant of a Gateway that
// stopped accepting the route is enqueued as well.
func (r *Reconciler) maasTenantConfigsForBatchRoute(ctx context.Context, obj client.Object) []reconcile.Request {
	route, ok := asUnstructured(obj)
	if !ok {
		return nil
	}
	gateways := acceptedRouteGateways(route)
	if len(gateways) == 0 {
		return nil
	}
	aitenants := &unstructured.UnstructuredList{}
	aitenants.SetGroupVersionKind(AITenantGVK.GroupVersion().WithKind(AITenantGVK.Kind + "List"))
	if err := r.Client.List(ctx, aitenants); err != nil {
		r.Log.Error(err, "list AITenants for the batch HTTPRoute watch; tenants were not enqueued",
			"namespace", route.GetNamespace(), "name", route.GetName())
		return nil
	}
	var requests []reconcile.Request
	for i := range aitenants.Items {
		aitenant := &aitenants.Items[i]
		name, namespace, ok := GatewayRef(aitenant)
		if !ok {
			continue
		}
		if _, accepted := gateways[types.NamespacedName{Namespace: namespace, Name: name}]; !accepted {
			continue
		}
		tenantNamespace, ok := ConfigNamespace(aitenant)
		if !ok {
			continue
		}
		request := reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: tenantNamespace,
			Name:      MaasTenantConfigInstanceName,
		}}
		if !slices.Contains(requests, request) {
			requests = append(requests, request)
		}
	}
	return requests
}

// batchBypassRouteNames returns the Envoy route names of the batch rules of
// every exempt route the Gateway accepted, in a stable order. A route that is
// being deleted keeps its override: the Gateway serves it until it is gone,
// and its delete event then removes the override.
func (r *Reconciler) batchBypassRouteNames(ctx context.Context, log logr.Logger, gatewayName, gatewayNamespace string) ([]string, error) {
	routes := &unstructured.UnstructuredList{}
	routes.SetGroupVersionKind(gvkHTTPRoute.GroupVersion().WithKind(gvkHTTPRoute.Kind + "List"))
	if err := r.Client.List(ctx, routes); err != nil {
		return nil, fmt.Errorf("list HTTPRoutes for the batch route exemption: %w", err)
	}
	gateway := types.NamespacedName{Namespace: gatewayNamespace, Name: gatewayName}
	var names []string
	for i := range routes.Items {
		route := &routes.Items[i]
		if !exemptBatchRoute(route) {
			continue
		}
		if _, accepted := acceptedRouteGateways(route)[gateway]; !accepted {
			continue
		}
		indices, named := batchRules(route)
		if len(named) > 0 {
			log.Info("batch HTTPRoute rules with a name stay on the shared ExtProc: Istio names their Envoy routes after the rule, "+
				"and an override on that name could reach other routes; remove the rule names to exempt them",
				"namespace", route.GetNamespace(), "name", route.GetName(), "rules", named)
		}
		for _, index := range indices {
			names = append(names, fmt.Sprintf("%s.%s.%d", route.GetNamespace(), route.GetName(), index))
		}
	}
	slices.Sort(names)
	return names, nil
}

// batchBypassEnvoyFilter builds a tenant's batch exemption: one HTTP_ROUTE
// patch per Envoy route name, turning both shared ExtProc filters off on it.
// A name no route has matches nothing.
func batchBypassEnvoyFilter(tenantID, gatewayName, gatewayNamespace string, routeNames []string) unstructured.Unstructured {
	disabled := func() map[string]any {
		return map[string]any{"@type": extProcPerRouteType, "disabled": true}
	}
	patches := make([]any, 0, len(routeNames))
	for _, name := range routeNames {
		patches = append(patches, map[string]any{
			"applyTo": "HTTP_ROUTE",
			"match": map[string]any{
				"context": "GATEWAY",
				"routeConfiguration": map[string]any{"vhost": map[string]any{
					"route": map[string]any{"name": name},
				}},
			},
			"patch": map[string]any{
				"operation": "MERGE",
				"value": map[string]any{"typed_per_filter_config": map[string]any{
					sharedPreAuthExtProcFilter:  disabled(),
					sharedPostAuthExtProcFilter: disabled(),
				}},
			},
		})
	}
	return unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvkEnvoyFilter.GroupVersion().String(),
		"kind":       gvkEnvoyFilter.Kind,
		"metadata": map[string]any{
			"name":      BatchExtProcBypassEnvoyFilterName(tenantID),
			"namespace": gatewayNamespace,
			"labels":    map[string]any{LabelManagedBy: ManagedByAIGatewayController},
		},
		"spec": map[string]any{
			// As for the consumer portal bypass: MERGE patches on routes no
			// other filter of this controller touches, so the order among them
			// does not matter, and a positive priority keeps them after
			// Kuadrant's EnvoyFilter (default priority 0).
			"priority": int64(10),
			"workloadSelector": map[string]any{
				"labels": map[string]any{"gateway.networking.k8s.io/gateway-name": gatewayName},
			},
			"configPatches": patches,
		},
	}}
}

// batchBypass returns the tenant's batch exemption EnvoyFilter, or nil when
// its Gateway accepted no exempt route.
func (r *Reconciler) batchBypass(ctx context.Context, log logr.Logger, tenantID, gatewayName, gatewayNamespace string) (*unstructured.Unstructured, error) {
	names, err := r.batchBypassRouteNames(ctx, log, gatewayName, gatewayNamespace)
	if err != nil || len(names) == 0 {
		return nil, err
	}
	filter := batchBypassEnvoyFilter(tenantID, gatewayName, gatewayNamespace, names)
	return &filter, nil
}
