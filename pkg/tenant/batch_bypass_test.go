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
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/opendatahub-io/ai-gateway-controller/pkg/constants"
)

// batchMatch is an HTTPRoute path match; an empty kind leaves the type unset.
func batchMatch(kind, value string) map[string]any {
	path := map[string]any{"value": value}
	if kind != "" {
		path["type"] = kind
	}
	return map[string]any{"path": path}
}

func batchRule(matches ...map[string]any) map[string]any {
	list := make([]any, len(matches))
	for i, match := range matches {
		list[i] = match
	}
	return map[string]any{"matches": list}
}

// namedRule is a rule that carries a name, which Istio uses as the name of its
// Envoy route.
func namedRule(name string, matches ...map[string]any) map[string]any {
	rule := batchRule(matches...)
	rule["name"] = name
	return rule
}

// chartRules are the two rules the batch-gateway chart renders.
func chartRules() []any {
	return []any{
		batchRule(batchMatch("PathPrefix", "/v1/batches")),
		batchRule(batchMatch("PathPrefix", "/v1/files")),
	}
}

// batchRoute is a route the batch operator rendered for an LLMBatchGateway.
func batchRoute(namespace, name string, rules []any) *unstructured.Unstructured {
	route := newHTTPRoute()
	route.SetNamespace(namespace)
	route.SetName(name)
	route.SetGeneration(1)
	route.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "batch.llm-d.ai/v1alpha1", Kind: "LLMBatchGateway", Name: "batch-gateway",
		UID: types.UID("batch-gateway-uid"), Controller: new(true), BlockOwnerDeletion: new(true),
	}})
	_ = unstructured.SetNestedSlice(route.Object, rules, "spec", "rules")
	return route
}

// attachedTo names the Gateway in the route's parentRefs.
func attachedTo(route *unstructured.Unstructured, gatewayName, gatewayNamespace string) *unstructured.Unstructured {
	parentRefs, _, _ := unstructured.NestedSlice(route.Object, "spec", "parentRefs")
	parentRefs = append(parentRefs, map[string]any{"name": gatewayName, "namespace": gatewayNamespace})
	_ = unstructured.SetNestedSlice(route.Object, parentRefs, "spec", "parentRefs")
	return route
}

// withParentStatus adds the Gateway's verdict on the route to its status.
func withParentStatus(route *unstructured.Unstructured, gatewayName, gatewayNamespace, accepted string) *unstructured.Unstructured {
	parents, _, _ := unstructured.NestedSlice(route.Object, "status", "parents")
	parents = append(parents, map[string]any{
		"parentRef": map[string]any{
			"group": "gateway.networking.k8s.io", "kind": "Gateway", "name": gatewayName, "namespace": gatewayNamespace,
		},
		"controllerName": "istio.io/gateway-controller",
		"conditions": []any{
			map[string]any{"type": "Accepted", "status": accepted, "reason": "Accepted"},
			map[string]any{"type": "ResolvedRefs", "status": "True", "reason": "ResolvedRefs"},
		},
	})
	_ = unstructured.SetNestedSlice(route.Object, parents, "status", "parents")
	return route
}

// acceptedBy attaches the route to the Gateway and reports it accepted.
func acceptedBy(route *unstructured.Unstructured, gatewayName, gatewayNamespace string) *unstructured.Unstructured {
	return withParentStatus(attachedTo(route, gatewayName, gatewayNamespace), gatewayName, gatewayNamespace, "True")
}

func withoutOwner(route *unstructured.Unstructured) *unstructured.Unstructured {
	route.SetOwnerReferences(nil)
	return route
}

func TestIsBatchRoute(t *testing.T) {
	withMethod := func(match map[string]any, method string) map[string]any {
		match["method"] = method
		return match
	}
	tests := []struct {
		name  string
		rules []any
		want  bool
	}{
		{"the chart's rules", chartRules(), true},
		{"default match type is a prefix", []any{batchRule(batchMatch("", "/v1/batches"))}, true},
		{"prefix with a trailing slash", []any{batchRule(batchMatch("PathPrefix", "/v1/batches/"))}, true},
		{"exact path", []any{batchRule(batchMatch("Exact", "/v1/batches"))}, true},
		{"exact path with a trailing slash is another path", []any{batchRule(batchMatch("Exact", "/v1/batches/"))}, false},
		{"POST only", []any{batchRule(withMethod(batchMatch("PathPrefix", "/v1/batches"), "POST"))}, true},
		{"GET only takes no creation", []any{batchRule(withMethod(batchMatch("PathPrefix", "/v1/batches"), "GET"))}, false},
		{"files alone may be another Files API", []any{batchRule(batchMatch("PathPrefix", "/v1/files"))}, false},
		{"a wider prefix", []any{batchRule(batchMatch("PathPrefix", "/v1"))}, false},
		{"a longer path", []any{batchRule(batchMatch("PathPrefix", "/v1/batches/abc"))}, false},
		{"a regular expression", []any{batchRule(batchMatch("RegularExpression", "/v1/batches"))}, false},
		{"a match without a path", []any{batchRule(map[string]any{"headers": []any{map[string]any{"name": "X-Gateway-Model-Name", "value": "m"}}})}, false},
		{"a rule without matches", []any{map[string]any{}}, false},
		{"no rules", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isBatchRoute(batchRoute("batch-api", "route", tt.rules)); got != tt.want {
				t.Fatalf("isBatchRoute = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestControlledByBatchGateway(t *testing.T) {
	owner := func(apiVersion, kind string, controller *bool) []metav1.OwnerReference {
		return []metav1.OwnerReference{{APIVersion: apiVersion, Kind: kind, Name: "owner", UID: "uid", Controller: controller}}
	}
	tests := []struct {
		name   string
		owners []metav1.OwnerReference
		want   bool
	}{
		{"the operator's owner reference", owner("batch.llm-d.ai/v1alpha1", "LLMBatchGateway", new(true)), true},
		{"a later version of the API", owner("batch.llm-d.ai/v1", "LLMBatchGateway", new(true)), true},
		{"an owner that is not the controller", owner("batch.llm-d.ai/v1alpha1", "LLMBatchGateway", new(false)), false},
		{"an owner without the controller flag", owner("batch.llm-d.ai/v1alpha1", "LLMBatchGateway", nil), false},
		{"the kind in another group", owner("example.com/v1alpha1", "LLMBatchGateway", new(true)), false},
		{"another kind of the group", owner("batch.llm-d.ai/v1alpha1", "Other", new(true)), false},
		{"no owner", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			route := newHTTPRoute()
			route.SetOwnerReferences(tt.owners)
			if got := controlledByBatchGateway(route); got != tt.want {
				t.Fatalf("controlledByBatchGateway = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBatchRules(t *testing.T) {
	named := batchRule(batchMatch("PathPrefix", "/v1/files"))
	named["name"] = "files"
	tests := []struct {
		name        string
		rules       []any
		wantIndices []int
		wantNamed   []int
	}{
		{"the chart's rules", chartRules(), []int{0, 1}, nil},
		{
			"both paths in one rule",
			[]any{batchRule(batchMatch("PathPrefix", "/v1/batches"), batchMatch("Exact", "/v1/files"))},
			[]int{0}, nil,
		},
		{
			"a rule that also matches another path stays on the ExtProc",
			[]any{
				batchRule(batchMatch("PathPrefix", "/v1/batches"), batchMatch("PathPrefix", "/v1/chat/completions")),
				batchRule(batchMatch("PathPrefix", "/v1/files")),
			},
			[]int{1}, nil,
		},
		{
			"a rule that also matches on headers alone takes every path",
			[]any{batchRule(batchMatch("PathPrefix", "/v1/batches"), map[string]any{"headers": []any{}})},
			nil, nil,
		},
		{
			"other rules of the route keep their index",
			[]any{
				batchRule(batchMatch("PathPrefix", "/healthz")),
				batchRule(batchMatch("PathPrefix", "/v1/batches")),
				map[string]any{},
				batchRule(batchMatch("PathPrefix", "/v1/files/")),
			},
			[]int{1, 3}, nil,
		},
		{"a regular expression is not a batch path", []any{batchRule(batchMatch("RegularExpression", "/v1/batches"))}, nil, nil},
		{"a named rule is reported, not exempted", []any{batchRule(batchMatch("PathPrefix", "/v1/batches")), named}, []int{0}, []int{1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			indices, namedRules := batchRules(batchRoute("batch-api", "route", tt.rules))
			if !slices.Equal(indices, tt.wantIndices) || !slices.Equal(namedRules, tt.wantNamed) {
				t.Fatalf("batchRules = %v, %v; want %v, %v", indices, namedRules, tt.wantIndices, tt.wantNamed)
			}
		})
	}
}

func TestGeneratedRouteNameShape(t *testing.T) {
	tests := map[string]bool{
		"batch-api.apiserver.0":       true,
		"batch-api.apiserver.12":      true,
		"batch-api.api.server.v1.3":   true, // an HTTPRoute name may hold dots
		"":                            false,
		"files":                       false,
		"apiserver.0":                 false, // no namespace
		"batch-api.apiserver.files":   false,
		"batch-api.apiserver.01":      false, // Istio writes the index without a leading zero
		"batch-api.apiserver.0.extra": false,
	}
	for name, want := range tests {
		if got := generatedRouteNameShape(name); got != want {
			t.Errorf("generatedRouteNameShape(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestAcceptedRouteGateways(t *testing.T) {
	route := batchRoute("batch-api", "route", chartRules())
	withParentStatus(route, "tenant-gateway", "tenant-gateways", "True")
	withParentStatus(route, "rejecting", "tenant-gateways", "False")
	accepted := []any{map[string]any{"type": "Accepted", "status": "True"}}
	parents, _, _ := unstructured.NestedSlice(route.Object, "status", "parents")
	parents = append(parents,
		// No namespace, group or kind: a Gateway in the route's namespace.
		map[string]any{"parentRef": map[string]any{"name": "same-namespace"}, "conditions": accepted},
		map[string]any{"parentRef": map[string]any{"group": "", "kind": "Service", "name": "mesh-parent"}, "conditions": accepted},
		map[string]any{"parentRef": map[string]any{"group": "example.com", "kind": "Gateway", "name": "other-api"}, "conditions": accepted},
		map[string]any{"parentRef": map[string]any{"name": "no-verdict"}},
	)
	_ = unstructured.SetNestedSlice(route.Object, parents, "status", "parents")

	want := map[types.NamespacedName]struct{}{
		{Namespace: "tenant-gateways", Name: "tenant-gateway"}: {},
		{Namespace: "batch-api", Name: "same-namespace"}:       {},
	}
	if got := acceptedRouteGateways(route); !reflect.DeepEqual(got, want) {
		t.Fatalf("acceptedRouteGateways = %v, want %v", got, want)
	}
}

func TestBatchRouteChangedPredicate(t *testing.T) {
	pred := batchRouteChanged()
	accepted := func() *unstructured.Unstructured {
		return acceptedBy(batchRoute("batch-api", "route", chartRules()), "gw", "gw-ns")
	}
	modelRoute := func() *unstructured.Unstructured {
		return acceptedBy(withoutOwner(batchRoute("models", "model", []any{batchRule(batchMatch("PathPrefix", "/llm/model"))})), "gw", "gw-ns")
	}

	if !pred.Create(event.CreateEvent{Object: accepted()}) {
		t.Error("the create of a batch route was dropped")
	}
	if !pred.Delete(event.DeleteEvent{Object: accepted()}) {
		t.Error("the delete of a batch route was dropped")
	}
	if pred.Create(event.CreateEvent{Object: modelRoute()}) || pred.Delete(event.DeleteEvent{Object: modelRoute()}) {
		t.Error("a route that is no batch route was admitted")
	}
	if pred.Create(event.CreateEvent{Object: withoutOwner(accepted())}) {
		t.Error("a batch route no LLMBatchGateway controls was admitted")
	}
	if pred.Generic(event.GenericEvent{Object: accepted()}) {
		t.Error("a generic event was admitted")
	}
	// A rule named like a generated Envoy route name can take the name of a
	// batch rule; any other rule name cannot.
	withRuleNamed := func(name string) *unstructured.Unstructured {
		rules := []any{namedRule(name, batchMatch("PathPrefix", "/llm/model"))}
		return acceptedBy(withoutOwner(batchRoute("models", "model", rules)), "gw", "gw-ns")
	}
	if !pred.Create(event.CreateEvent{Object: withRuleNamed("batch-api.route.0")}) ||
		!pred.Delete(event.DeleteEvent{Object: withRuleNamed("batch-api.route.0")}) {
		t.Error("a route with a rule named like a generated Envoy route name was dropped")
	}
	if pred.Create(event.CreateEvent{Object: withRuleNamed("chat")}) {
		t.Error("a route with an ordinary rule name was admitted")
	}

	updates := []struct {
		name   string
		old    *unstructured.Unstructured
		mutate func(*unstructured.Unstructured) *unstructured.Unstructured
		want   bool
	}{
		{
			"the Gateway accepts the route", attachedTo(batchRoute("batch-api", "route", chartRules()), "gw", "gw-ns"),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				return withParentStatus(route, "gw", "gw-ns", "True")
			}, true,
		},
		{
			"the Gateway stops accepting the route", accepted(),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				unstructured.RemoveNestedField(route.Object, "status", "parents")
				return withParentStatus(route, "gw", "gw-ns", "False")
			}, true,
		},
		{
			"another Gateway accepts the route too", accepted(),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				return withParentStatus(route, "second", "gw-ns", "True")
			}, true,
		},
		{
			"the spec changes", accepted(),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				route.SetGeneration(route.GetGeneration() + 1)
				return route
			}, true,
		},
		{
			"the route stops being the operator's", accepted(),
			withoutOwner, true,
		},
		{
			"a hand-written route gets the operator's owner", withoutOwner(accepted()),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				route.SetOwnerReferences(batchRoute("", "", nil).GetOwnerReferences())
				return route
			}, true,
		},
		{
			"a policy controller writes its own status", accepted(),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				parents, _, _ := unstructured.NestedSlice(route.Object, "status", "parents")
				parents = append(parents, map[string]any{
					"parentRef":      map[string]any{"name": "gw", "namespace": "gw-ns"},
					"controllerName": "kuadrant.io/policy-controller",
					"conditions":     []any{map[string]any{"type": "kuadrant.io/AuthPolicyAffected", "status": "True"}},
				})
				_ = unstructured.SetNestedSlice(route.Object, parents, "status", "parents")
				return route
			}, false,
		},
		{
			"a label changes", accepted(),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				route.SetLabels(map[string]string{"touched": "true"})
				return route
			}, false,
		},
		{
			"a model route changes its spec", modelRoute(),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				route.SetGeneration(route.GetGeneration() + 1)
				return route
			}, false,
		},
		{
			"a model route names a rule like a generated Envoy route name", modelRoute(),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				rules := []any{namedRule("batch-api.route.0", batchMatch("PathPrefix", "/llm/model"))}
				_ = unstructured.SetNestedSlice(route.Object, rules, "spec", "rules")
				route.SetGeneration(route.GetGeneration() + 1)
				return route
			}, true,
		},
		{
			"the Gateway accepts a route with such a rule name",
			attachedTo(withoutOwner(batchRoute("models", "model",
				[]any{namedRule("batch-api.route.0", batchMatch("PathPrefix", "/llm/model"))})), "gw", "gw-ns"),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				return withParentStatus(route, "gw", "gw-ns", "True")
			}, true,
		},
		{
			"a route with such a rule name gets a label", withRuleNamed("batch-api.route.0"),
			func(route *unstructured.Unstructured) *unstructured.Unstructured {
				route.SetLabels(map[string]string{"touched": "true"})
				return route
			}, false,
		},
		{
			"a batch route with such a rule name stops being the operator's",
			acceptedBy(batchRoute("batch-api", "route", append(chartRules(),
				namedRule("batch-api.route.9", batchMatch("PathPrefix", "/healthz")))), "gw", "gw-ns"),
			withoutOwner, true,
		},
	}
	for _, tt := range updates {
		t.Run(tt.name, func(t *testing.T) {
			updated := tt.mutate(tt.old.DeepCopy())
			if got := pred.Update(event.UpdateEvent{ObjectOld: tt.old, ObjectNew: updated}); got != tt.want {
				t.Fatalf("Update admitted = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMaasTenantConfigsForBatchRoute(t *testing.T) {
	onGateway := newAITenantOwner("redteam", "ai-tenants", AITenantPhaseActive, "tenant-gateway", "tenant-gateways", "redteam-ns")
	sharing := newAITenantOwner("blueteam", "ai-tenants", AITenantPhaseActive, "tenant-gateway", "tenant-gateways", "blueteam-ns")
	elsewhere := newAITenantOwner("other", "ai-tenants", AITenantPhaseActive, "other-gateway", "tenant-gateways", "other-ns")
	unbound := newAITenantOwner("unbound", "ai-tenants", AITenantPhaseActive, "tenant-gateway", "tenant-gateways", "")
	fakeClient := fake.NewClientBuilder().WithScheme(mtcSchemeForTests()).WithObjects(onGateway, sharing, elsewhere, unbound).Build()
	r := &Reconciler{Client: fakeClient, Log: logr.Discard()}

	request := func(namespace string) reconcile.Request {
		return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: MaasTenantConfigInstanceName}}
	}
	sorted := func(requests []reconcile.Request) []string {
		out := make([]string, len(requests))
		for i, req := range requests {
			out[i] = req.String()
		}
		slices.Sort(out)
		return out
	}

	accepted := acceptedBy(batchRoute("batch-api", "route", chartRules()), "tenant-gateway", "tenant-gateways")
	want := sorted([]reconcile.Request{request("redteam-ns"), request("blueteam-ns")})
	if got := sorted(r.maasTenantConfigsForBatchRoute(context.Background(), accepted)); !slices.Equal(got, want) {
		t.Fatalf("a route the Gateway accepted maps to %v, want %v", got, want)
	}

	both := withParentStatus(accepted.DeepCopy(), "other-gateway", "tenant-gateways", "True")
	want = sorted([]reconcile.Request{request("redteam-ns"), request("blueteam-ns"), request("other-ns")})
	if got := sorted(r.maasTenantConfigsForBatchRoute(context.Background(), both)); !slices.Equal(got, want) {
		t.Fatalf("a route two Gateways accepted maps to %v, want %v", got, want)
	}

	// Attached but not accepted: no tenant's exemption names the route.
	pending := attachedTo(batchRoute("batch-api", "route", chartRules()), "tenant-gateway", "tenant-gateways")
	rejected := withParentStatus(pending.DeepCopy(), "tenant-gateway", "tenant-gateways", "False")
	for name, route := range map[string]*unstructured.Unstructured{"pending": pending, "rejected": rejected} {
		if got := r.maasTenantConfigsForBatchRoute(context.Background(), route); len(got) != 0 {
			t.Fatalf("a %s route maps to %v, want nothing", name, got)
		}
	}
}

// batchRun reconciles praxis tenants and keeps the batch exemptions they apply.
type batchRun struct {
	client client.Client
	rec    *recorder
	r      *Reconciler

	mu      sync.Mutex
	applied map[string]*unstructured.Unstructured
}

func newBatchRun(t *testing.T, objects ...client.Object) *batchRun {
	t.Helper()
	requireManifests(t)
	b := &batchRun{rec: &recorder{}, applied: map[string]*unstructured.Unstructured{}}
	funcs := b.rec.funcs()
	record := funcs.Patch
	funcs.Patch = func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if filter, ok := obj.(*unstructured.Unstructured); ok && filter.GetKind() == gvkEnvoyFilter.Kind {
			b.mu.Lock()
			b.applied[filter.GetNamespace()+"/"+filter.GetName()] = filter.DeepCopy()
			b.mu.Unlock()
		}
		return record(ctx, c, obj, patch, opts...)
	}
	b.client = fake.NewClientBuilder().WithScheme(mtcSchemeForTests()).WithObjects(objects...).WithInterceptorFuncs(funcs).Build()
	b.r = &Reconciler{
		Client: b.client, APIReader: b.client, ManifestPath: manifestPath, Image: "img",
		MaaSAPIRouteNameBase: "maas-api-route", ResyncInterval: time.Minute, Log: logr.Discard(),
	}
	return b
}

func (b *batchRun) reconcile(t *testing.T, tenantNamespace string) reconcile.Result {
	t.Helper()
	res, err := b.r.Reconcile(context.Background(), mtcRequest(tenantNamespace))
	if err != nil {
		t.Fatalf("Reconcile %s: %v", tenantNamespace, err)
	}
	return res
}

// bypass returns the batch exemption last applied under namespace/name.
func (b *batchRun) bypass(namespace, name string) *unstructured.Unstructured {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.applied[namespace+"/"+name]
}

// steadyTenant is a praxis tenant that serves from its own names, with its
// AITenant and Gateway. The tenant and its MaasTenantConfig namespace share
// the name tenantName; an empty name is the default tenant.
func steadyTenant(tenantName, gatewayName, gatewayNamespace string) []client.Object {
	name := tenantName
	if name == "" {
		name = DefaultAITenantName
	}
	return []client.Object{
		withMarker(newMTC(name, tenantName, PayloadProcessingBackendPraxis, name, "ai-tenants"), PayloadProcessingStatusSteady),
		newAITenantOwner(name, "ai-tenants", AITenantPhaseActive, gatewayName, gatewayNamespace, name),
		newGateway(gatewayName, gatewayNamespace),
	}
}

// bypassedRoutes reads the Envoy route names a batch exemption overrides, and
// fails unless each override turns both shared ExtProc filters off.
func bypassedRoutes(t *testing.T, filter *unstructured.Unstructured) []string {
	t.Helper()
	patches, _, err := unstructured.NestedSlice(filter.Object, "spec", "configPatches")
	if err != nil {
		t.Fatalf("read configPatches: %v", err)
	}
	names := make([]string, 0, len(patches))
	for _, raw := range patches {
		patch, _ := raw.(map[string]any)
		if patch["applyTo"] != "HTTP_ROUTE" {
			t.Fatalf("patch applies to %v, want HTTP_ROUTE", patch["applyTo"])
		}
		if context, _, _ := unstructured.NestedString(patch, "match", "context"); context != "GATEWAY" {
			t.Fatalf("patch context = %q, want GATEWAY", context)
		}
		if operation, _, _ := unstructured.NestedString(patch, "patch", "operation"); operation != "MERGE" {
			t.Fatalf("patch operation = %q, want MERGE", operation)
		}
		name, _, _ := unstructured.NestedString(patch, "match", "routeConfiguration", "vhost", "route", "name")
		perFilter, _, _ := unstructured.NestedMap(patch, "patch", "value", "typed_per_filter_config")
		want := map[string]any{
			"envoy.filters.http.ext_proc.ipp-pre": map[string]any{
				"@type": "type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute", "disabled": true,
			},
			"envoy.filters.http.ext_proc.ipp": map[string]any{
				"@type": "type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute", "disabled": true,
			},
		}
		if !reflect.DeepEqual(perFilter, want) {
			t.Fatalf("route %s overrides %v, want %v", name, perFilter, want)
		}
		names = append(names, name)
	}
	return names
}

func TestReconcileExemptsBatchRulesOnEachTenantGateway(t *testing.T) {
	objects := slices.Concat(
		steadyTenant("", "maas-default-gateway", "openshift-ingress"),
		steadyTenant("redteam", "redteam-gateway", "redteam-gateways"),
	)
	objects = append(objects,
		acceptedBy(batchRoute("batch-api", "batch-gateway-apiserver", chartRules()), "maas-default-gateway", "openshift-ingress"),
		acceptedBy(batchRoute("redteam-batch", "redteam-apiserver", chartRules()), "redteam-gateway", "redteam-gateways"),
		// A model route, which stays on the shared ExtProc.
		acceptedBy(withoutOwner(batchRoute("models", "model", []any{batchRule(batchMatch("PathPrefix", "/llm/model"))})),
			"maas-default-gateway", "openshift-ingress"),
	)
	b := newBatchRun(t, objects...)
	b.reconcile(t, DefaultAITenantName)
	b.reconcile(t, "redteam")

	tests := []struct {
		tenantID, gatewayName, gatewayNamespace, filterName string
		wantRoutes                                          []string
	}{
		{
			"", "maas-default-gateway", "openshift-ingress", "maas-batch-extproc-bypass",
			[]string{"batch-api.batch-gateway-apiserver.0", "batch-api.batch-gateway-apiserver.1"},
		},
		{
			"redteam", "redteam-gateway", "redteam-gateways", "maas-batch-extproc-bypass-redteam",
			[]string{"redteam-batch.redteam-apiserver.0", "redteam-batch.redteam-apiserver.1"},
		},
	}
	for _, tt := range tests {
		if got := BatchExtProcBypassEnvoyFilterName(tt.tenantID); got != tt.filterName {
			t.Fatalf("filter name for tenant %q = %q, want %q", tt.tenantID, got, tt.filterName)
		}
		filter := b.bypass(tt.gatewayNamespace, tt.filterName)
		if filter == nil {
			t.Fatalf("no batch exemption %s/%s was applied", tt.gatewayNamespace, tt.filterName)
		}
		if got := bypassedRoutes(t, filter); !slices.Equal(got, tt.wantRoutes) {
			t.Errorf("%s overrides %v, want %v", tt.filterName, got, tt.wantRoutes)
		}
		selector, _, _ := unstructured.NestedStringMap(filter.Object, "spec", "workloadSelector", "labels")
		if want := map[string]string{"gateway.networking.k8s.io/gateway-name": tt.gatewayName}; !reflect.DeepEqual(selector, want) {
			t.Errorf("%s selects %v, want %v", tt.filterName, selector, want)
		}
		if got := filter.GetLabels()[LabelManagedBy]; got != ManagedByAIGatewayController {
			t.Errorf("%s label %s = %q, want %q", tt.filterName, LabelManagedBy, got, ManagedByAIGatewayController)
		}
	}
}

func TestReconcileExemptsOnlyBatchRulesOfAcceptedOperatorRoutes(t *testing.T) {
	const gatewayName, gatewayNamespace = "redteam-gateway", "redteam-gateways"
	mixed := []any{
		batchRule(batchMatch("PathPrefix", "/v1/batches"), batchMatch("PathPrefix", "/v1/responses")),
		batchRule(batchMatch("PathPrefix", "/v1/files")),
		batchRule(batchMatch("PathPrefix", "/v1/batches")),
	}
	tests := []struct {
		name   string
		routes []client.Object
		want   []string
	}{
		{
			"a rule that mixes a batch path with another path",
			[]client.Object{acceptedBy(batchRoute("batch-api", "mixed", mixed), gatewayName, gatewayNamespace)},
			[]string{"batch-api.mixed.1", "batch-api.mixed.2"},
		},
		{
			"a batch route no LLMBatchGateway controls",
			[]client.Object{acceptedBy(withoutOwner(batchRoute("batch-api", "hand-written", chartRules())), gatewayName, gatewayNamespace)},
			nil,
		},
		{
			"a route the Gateway did not accept",
			[]client.Object{withParentStatus(
				attachedTo(batchRoute("batch-api", "rejected", chartRules()), gatewayName, gatewayNamespace),
				gatewayName, gatewayNamespace, "False")},
			nil,
		},
		{
			"a route the Gateway has not reported on yet",
			[]client.Object{attachedTo(batchRoute("batch-api", "pending", chartRules()), gatewayName, gatewayNamespace)},
			nil,
		},
		{
			"a route another Gateway accepted",
			[]client.Object{acceptedBy(batchRoute("batch-api", "elsewhere", chartRules()), "other-gateway", gatewayNamespace)},
			nil,
		},
		{
			"a route that is being deleted is served until it is gone",
			[]client.Object{withDeletionTimestamp(acceptedBy(batchRoute("batch-api", "leaving", chartRules()), gatewayName, gatewayNamespace))},
			[]string{"batch-api.leaving.0", "batch-api.leaving.1"},
		},
		{
			"a named rule of another route holds the Envoy route name of a batch rule",
			[]client.Object{
				acceptedBy(batchRoute("batch-api", "apiserver", chartRules()), gatewayName, gatewayNamespace),
				acceptedBy(withoutOwner(batchRoute("models", "model", []any{
					namedRule("batch-api.apiserver.0", batchMatch("PathPrefix", "/llm/model")),
				})), gatewayName, gatewayNamespace),
			},
			[]string{"batch-api.apiserver.1"},
		},
		{
			"named rules hold the Envoy route names of every batch rule",
			[]client.Object{
				acceptedBy(batchRoute("batch-api", "apiserver", chartRules()), gatewayName, gatewayNamespace),
				acceptedBy(withoutOwner(batchRoute("models", "model", []any{
					namedRule("batch-api.apiserver.0", batchMatch("PathPrefix", "/llm/model")),
					namedRule("batch-api.apiserver.1", batchMatch("PathPrefix", "/llm/other")),
				})), gatewayName, gatewayNamespace),
			},
			nil,
		},
		{
			"a named rule of the batch route itself holds the name of its batch rule",
			[]client.Object{acceptedBy(batchRoute("batch-api", "apiserver", []any{
				batchRule(batchMatch("PathPrefix", "/v1/batches")),
				namedRule("batch-api.apiserver.0", batchMatch("PathPrefix", "/v1/chat/completions")),
			}), gatewayName, gatewayNamespace)},
			nil,
		},
		{
			"a named rule on a route another Gateway accepted takes nothing away",
			[]client.Object{
				acceptedBy(batchRoute("batch-api", "apiserver", chartRules()), gatewayName, gatewayNamespace),
				acceptedBy(withoutOwner(batchRoute("models", "model", []any{
					namedRule("batch-api.apiserver.0", batchMatch("PathPrefix", "/llm/model")),
				})), "other-gateway", gatewayNamespace),
			},
			[]string{"batch-api.apiserver.0", "batch-api.apiserver.1"},
		},
		{
			"a named rule on a route the Gateway did not accept takes nothing away",
			[]client.Object{
				acceptedBy(batchRoute("batch-api", "apiserver", chartRules()), gatewayName, gatewayNamespace),
				withParentStatus(attachedTo(withoutOwner(batchRoute("models", "model", []any{
					namedRule("batch-api.apiserver.0", batchMatch("PathPrefix", "/llm/model")),
				})), gatewayName, gatewayNamespace), gatewayName, gatewayNamespace, "False"),
			},
			[]string{"batch-api.apiserver.0", "batch-api.apiserver.1"},
		},
		{
			"two routes in a stable order",
			[]client.Object{
				acceptedBy(batchRoute("zeta", "apiserver", chartRules()), gatewayName, gatewayNamespace),
				acceptedBy(batchRoute("alpha", "apiserver", chartRules()), gatewayName, gatewayNamespace),
			},
			[]string{"alpha.apiserver.0", "alpha.apiserver.1", "zeta.apiserver.0", "zeta.apiserver.1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newBatchRun(t, append(steadyTenant("redteam", gatewayName, gatewayNamespace), tt.routes...)...)
			b.reconcile(t, "redteam")
			filter := b.bypass(gatewayNamespace, BatchExtProcBypassEnvoyFilterName("redteam"))
			if tt.want == nil {
				if filter != nil {
					t.Fatalf("a batch exemption was applied for %v", bypassedRoutes(t, filter))
				}
				return
			}
			if filter == nil {
				t.Fatal("no batch exemption was applied")
			}
			if got := bypassedRoutes(t, filter); !slices.Equal(got, tt.want) {
				t.Fatalf("exempt routes = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestReconcileDeletesTheBatchExemptionWithTheLastRoute(t *testing.T) {
	const gatewayName, gatewayNamespace = "redteam-gateway", "redteam-gateways"
	name := BatchExtProcBypassEnvoyFilterName("redteam")
	existing := func(managedBy string) *unstructured.Unstructured {
		filter := &unstructured.Unstructured{}
		filter.SetGroupVersionKind(gvkEnvoyFilter)
		filter.SetNamespace(gatewayNamespace)
		filter.SetName(name)
		filter.SetLabels(map[string]string{LabelManagedBy: managedBy})
		return filter
	}
	exists := func(t *testing.T, b *batchRun) bool {
		t.Helper()
		filter := &unstructured.Unstructured{}
		filter.SetGroupVersionKind(gvkEnvoyFilter)
		err := b.client.Get(context.Background(), client.ObjectKey{Namespace: gatewayNamespace, Name: name}, filter)
		if client.IgnoreNotFound(err) != nil {
			t.Fatalf("get the batch exemption: %v", err)
		}
		return err == nil
	}

	t.Run("its own filter is deleted", func(t *testing.T) {
		b := newBatchRun(t, append(steadyTenant("redteam", gatewayName, gatewayNamespace), existing(ManagedByAIGatewayController))...)
		b.reconcile(t, "redteam")
		if exists(t, b) {
			t.Fatal("the batch exemption outlived the Gateway's last batch route")
		}
	})

	t.Run("a filter of that name it does not own is not overwritten", func(t *testing.T) {
		objects := append(steadyTenant("redteam", gatewayName, gatewayNamespace), existing("someone-else"),
			acceptedBy(batchRoute("batch-api", "apiserver", chartRules()), gatewayName, gatewayNamespace))
		b := newBatchRun(t, objects...)
		if res := b.reconcile(t, "redteam"); res.RequeueAfter != constants.NotReadyRequeueInterval {
			t.Fatalf("RequeueAfter = %v, want %v while another owner holds the name", res.RequeueAfter, constants.NotReadyRequeueInterval)
		}
		if names, _, _ := b.rec.snapshot(); len(names) != 0 {
			t.Fatalf("applied %v over a foreign EnvoyFilter", names)
		}
	})
}

func TestTenantCleanupDeletesTheBatchExemption(t *testing.T) {
	want := cleanupTarget{gvkEnvoyFilter, "maas-batch-extproc-bypass-redteam", "gateway-ns"}
	if !slices.Contains(cleanupTargets("redteam", "gateway-ns", "tenant-ns"), want) {
		t.Fatalf("cleanupTargets lacks %v", want)
	}
	// The standby identifier names the same object, so retiring a standby
	// does not delete the exemption of the tenant it stood in for.
	if got := BatchExtProcBypassEnvoyFilterName(StandbyID("redteam")); got != want.name {
		t.Fatalf("filter name under the standby identifier = %q, want %q", got, want.name)
	}
}

// A standby next to the legacy IPP gets no EnvoyFilter, the batch exemption
// included; the takeover applies it with the filters it overrides.
func TestHandoverAppliesTheBatchExemptionWithTheEnvoyFilters(t *testing.T) {
	standby := StandbyID(handoverTenant)
	route := func() *unstructured.Unstructured {
		return acceptedBy(batchRoute("batch-api", "apiserver", chartRules()), "my-gateway", handoverNamespace)
	}
	bypass := "EnvoyFilter/" + BatchExtProcBypassEnvoyFilterName(handoverTenant)

	t.Run("staging", func(t *testing.T) {
		h := newHandoverRun(t, map[string]string{AnnotationPayloadProcessingHandover: PayloadProcessingHandoverRequested},
			legacyEnvoyFilter(), route())
		h.reconcile(t)
		requireNoEnvoyFilterApplied(t, h.applied())
	})

	t.Run("takeover", func(t *testing.T) {
		objects := append(extProcDeployments(standby, true), legacyEnvoyFilter(), route())
		h := newHandoverRun(t, map[string]string{
			AnnotationPayloadProcessingStatus:   PayloadProcessingStatusSteady,
			AnnotationPayloadProcessingHandover: PayloadProcessingHandoverRequested,
			AnnotationPraxisStandby:             PraxisStandbyReady,
		}, objects...)
		h.reconcile(t)
		applied := h.applied()
		requireEnvoyFiltersAppliedLast(t, applied)
		assertContains(t, applied, bypass)
	})
}
