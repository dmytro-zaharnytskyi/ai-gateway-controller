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
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/opendatahub-io/ai-gateway-controller/pkg/constants"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/render"
)

const (
	handoverTenant    = "redteam"
	handoverNamespace = "tenant-ns"
	handoverResync    = 5 * time.Minute
)

var handoverClock = time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)

// handoverRun reconciles one praxis tenant whose gateway and tenant namespace
// are both handoverNamespace.
type handoverRun struct {
	client client.Client
	rec    *recorder
	r      *Reconciler
	// refuseMarker makes the write of this AnnotationPraxisStandby value fail.
	refuseMarker string
	// envoyFilter is the tenant's shared EnvoyFilter as the run last applied it.
	envoyFilter *unstructured.Unstructured
}

// newHandoverRun starts from a tenant with the given handshake annotations.
// The AITenant is Pending, as maas-controller reports it for most of a
// handover.
func newHandoverRun(t *testing.T, annotations map[string]string, objects ...client.Object) *handoverRun {
	t.Helper()
	requireManifests(t)
	previous := handoverNow
	handoverNow = func() time.Time { return handoverClock }
	t.Cleanup(func() { handoverNow = previous })

	mtc := newMTC(handoverNamespace, handoverTenant, PayloadProcessingBackendPraxis, handoverTenant, "ai-tenants")
	merged := mtc.GetAnnotations()
	maps.Copy(merged, annotations)
	mtc.SetAnnotations(merged)
	aitenant := newAITenantOwner(handoverTenant, "ai-tenants", "Pending", "my-gateway", handoverNamespace, handoverNamespace)

	h := &handoverRun{rec: &recorder{}}
	funcs := h.rec.funcs()
	record := funcs.Patch
	funcs.Patch = func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if h.refuseMarker != "" && obj.GetAnnotations()[AnnotationPraxisStandby] == h.refuseMarker {
			return errors.New("marker write refused")
		}
		if filter, ok := obj.(*unstructured.Unstructured); ok && filter.GetKind() == gvkEnvoyFilter.Kind &&
			filter.GetName() == PayloadProcessingEnvoyFilterName(handoverTenant) {
			h.envoyFilter = filter.DeepCopy()
		}
		return record(ctx, c, obj, patch, opts...)
	}
	objects = append(objects, mtc, aitenant, newGateway("my-gateway", handoverNamespace))
	h.client = fake.NewClientBuilder().WithScheme(mtcSchemeForTests()).WithObjects(objects...).WithInterceptorFuncs(funcs).Build()
	h.r = &Reconciler{
		Client: h.client, APIReader: h.client, ManifestPath: manifestPath, Image: "img",
		MaaSAPIRouteNameBase: "maas-api-route", ResyncInterval: handoverResync,
	}
	return h
}

func (h *handoverRun) reconcile(t *testing.T) ctrl.Result {
	t.Helper()
	res, err := h.r.Reconcile(context.Background(), mtcRequest(handoverNamespace))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	return res
}

func (h *handoverRun) annotations(t *testing.T) map[string]string {
	t.Helper()
	got := NewMaasTenantConfig()
	if err := h.client.Get(context.Background(), mtcRequest(handoverNamespace).NamespacedName, got); err != nil {
		t.Fatalf("get MaasTenantConfig: %v", err)
	}
	return got.GetAnnotations()
}

// applied lists what the run applied so far as "Kind/name", in order.
func (h *handoverRun) applied() []string {
	names, _, _ := h.rec.snapshot()
	kinds := h.rec.kindSnapshot()
	out := make([]string, len(names))
	for i := range names {
		out[i] = kinds[i] + "/" + names[i]
	}
	return out
}

func (h *handoverRun) deleted() []string {
	_, _, deleted := h.rec.snapshot()
	return deleted
}

func (h *handoverRun) add(t *testing.T, objects ...client.Object) {
	t.Helper()
	for _, obj := range objects {
		if err := h.client.Create(context.Background(), obj); err != nil {
			t.Fatalf("create %s: %v", obj.GetName(), err)
		}
	}
}

func handoverObject(gvk schema.GroupVersionKind, name, managedBy string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	u.SetName(name)
	u.SetNamespace(handoverNamespace)
	u.SetLabels(map[string]string{LabelManagedBy: managedBy})
	return u
}

// extProcDeployments are the pre- and post-auth Deployments this controller
// applied under id, rolled out or still starting.
func extProcDeployments(id string, available bool) []client.Object {
	return []client.Object{
		extProcDeployment(PayloadPreProcessingDeploymentName(id), available),
		extProcDeployment(PayloadProcessingDeploymentName(id), available),
	}
}

func extProcDeployment(name string, available bool) *unstructured.Unstructured {
	var availableReplicas int64
	if available {
		availableReplicas = 1
	}
	deployment := handoverObject(gvkDeployment, name, ManagedByAIGatewayController)
	deployment.SetGeneration(1)
	_ = unstructured.SetNestedField(deployment.Object, int64(1), "spec", "replicas")
	_ = unstructured.SetNestedMap(deployment.Object, map[string]any{
		"observedGeneration": int64(1),
		"updatedReplicas":    int64(1),
		"availableReplicas":  availableReplicas,
	}, "status")
	return deployment
}

// legacyEnvoyFilter is the tenant's EnvoyFilter while maas-controller still
// owns it and it sends to the legacy IPP.
func legacyEnvoyFilter() *unstructured.Unstructured {
	return handoverObject(gvkEnvoyFilter, PayloadProcessingEnvoyFilterName(handoverTenant), "maas-controller")
}

// requireEnvoyFiltersAppliedLast fails unless the tenant's EnvoyFilter was
// applied, and after every object it sends traffic to.
func requireEnvoyFiltersAppliedLast(t *testing.T, applied []string) {
	t.Helper()
	filter := "EnvoyFilter/" + PayloadProcessingEnvoyFilterName(handoverTenant)
	first := slices.Index(applied, filter)
	if first < 0 {
		t.Fatalf("applied %v, want %s", applied, filter)
	}
	for _, later := range applied[first:] {
		if !strings.HasPrefix(later, "EnvoyFilter/") {
			t.Fatalf("%s was applied after the EnvoyFilter that points at it: %v", later, applied)
		}
	}
}

func requireNoEnvoyFilterApplied(t *testing.T, applied []string) {
	t.Helper()
	for _, a := range applied {
		if strings.HasPrefix(a, "EnvoyFilter/") {
			t.Fatalf("%s was applied before its ExtProc is available: %v", a, applied)
		}
	}
}

// extProcRouting is where a shared EnvoyFilter sends ext_proc calls: the
// clusters its filters name, and the Service each cluster it defines sends to.
type extProcRouting struct {
	filters  []string
	clusters map[string]string
}

func routingOf(t *testing.T, filter *unstructured.Unstructured) extProcRouting {
	t.Helper()
	if filter == nil {
		t.Fatal("no shared EnvoyFilter was applied")
	}
	patches, _, err := unstructured.NestedSlice(filter.Object, "spec", "configPatches")
	if err != nil {
		t.Fatal(err)
	}
	routing := extProcRouting{clusters: map[string]string{}}
	for _, raw := range patches {
		patch, _ := raw.(map[string]any)
		if patch["applyTo"] != "CLUSTER" {
			calledClusters(patch, func(name string) {
				if !slices.Contains(routing.filters, name) {
					routing.filters = append(routing.filters, name)
				}
			})
			continue
		}
		value, _, _ := unstructured.NestedMap(patch, "patch", "value")
		name, _ := value["name"].(string)
		var address string
		if endpoints, _, _ := unstructured.NestedSlice(value, "load_assignment", "endpoints"); len(endpoints) == 1 {
			endpoint, _ := endpoints[0].(map[string]any)
			if lbEndpoints, _, _ := unstructured.NestedSlice(endpoint, "lb_endpoints"); len(lbEndpoints) == 1 {
				lbEndpoint, _ := lbEndpoints[0].(map[string]any)
				address, _, _ = unstructured.NestedString(lbEndpoint, "endpoint", "address", "socket_address", "address")
			}
		}
		sni, _, _ := unstructured.NestedString(value, "transport_socket", "typed_config", "sni")
		if sni != address {
			t.Errorf("cluster %s: SNI %q, address %q", name, sni, address)
		}
		routing.clusters[name] = address
	}
	slices.Sort(routing.filters)
	return routing
}

// calledClusters calls visit with every cluster an ext_proc filter in v, a
// JSON value, sends to.
func calledClusters(v any, visit func(string)) {
	switch typed := v.(type) {
	case map[string]any:
		for key, value := range typed {
			// The disabled per-route ext_proc stand-in names cluster "dummy".
			if name, ok := value.(string); ok && key == "cluster_name" && name != "dummy" {
				visit(name)
			}
			calledClusters(value, visit)
		}
	case []any:
		for _, value := range typed {
			calledClusters(value, visit)
		}
	}
}

// requireCallsDefinedClusters fails unless every cluster the EnvoyFilters in
// resources send ext_proc calls to is one they define.
func requireCallsDefinedClusters(t *testing.T, resources []unstructured.Unstructured) {
	t.Helper()
	defined := map[string]bool{}
	var called []string
	for i := range resources {
		if resources[i].GetKind() != gvkEnvoyFilter.Kind {
			continue
		}
		patches, _, err := unstructured.NestedSlice(resources[i].Object, "spec", "configPatches")
		if err != nil {
			t.Fatal(err)
		}
		for _, raw := range patches {
			patch, _ := raw.(map[string]any)
			if patch["applyTo"] == "CLUSTER" {
				name, _, _ := unstructured.NestedString(patch, "patch", "value", "name")
				defined[name] = true
				continue
			}
			calledClusters(patch, func(name string) { called = append(called, resources[i].GetName()+" -> "+name) })
		}
	}
	if len(called) == 0 {
		t.Fatal("no EnvoyFilter calls an ExtProc cluster")
	}
	for _, call := range called {
		if !defined[call[strings.LastIndex(call, " -> ")+len(" -> "):]] {
			t.Errorf("EnvoyFilter %s, a cluster no EnvoyFilter defines", call)
		}
	}
}

// requireRouting fails unless filter sends ext_proc calls through the clusters
// of id, and defines the clusters of each identifier in defined and no other.
func requireRouting(t *testing.T, filter *unstructured.Unstructured, namespace, id string, defined ...string) {
	t.Helper()
	clusters := func(id string) map[string]string {
		out := map[string]string{}
		for cluster, service := range sharedExtProcClusters(id, namespace) {
			if id != canonicalID(id) {
				cluster += standbyClusterSuffix
			}
			out[cluster] = service
		}
		return out
	}
	routing := routingOf(t, filter)
	if want := slices.Sorted(maps.Keys(clusters(id))); !slices.Equal(routing.filters, want) {
		t.Errorf("the filters send to clusters %v, want %v", routing.filters, want)
	}
	want := map[string]string{}
	for _, definedID := range defined {
		maps.Copy(want, clusters(definedID))
	}
	if !maps.Equal(routing.clusters, want) {
		t.Errorf("the EnvoyFilter defines clusters %v, want %v", routing.clusters, want)
	}
}

func TestSeparateStandbyClusters(t *testing.T) {
	requireManifests(t)
	const namespace = "gateway-ns"
	standby := StandbyID(handoverTenant)
	sharedFilter := func(resources map[string]unstructured.Unstructured) *unstructured.Unstructured {
		filter := resources["EnvoyFilter//"+PayloadProcessingEnvoyFilterName(handoverTenant)]
		return &filter
	}
	separated := func(t *testing.T, plan praxisPlan, marker string) []unstructured.Unstructured {
		t.Helper()
		resources := slices.Collect(maps.Values(renderForID(t, plan.namingID)))
		annotations := map[string]string{}
		if marker != "" {
			annotations[AnnotationPraxisStandby] = marker
		}
		plan.separateStandbyClusters(resources, newMTCFixture(handoverNamespace, annotations), handoverTenant, namespace)
		return resources
	}
	byKey := func(resources []unstructured.Unstructured) map[string]unstructured.Unstructured {
		out := map[string]unstructured.Unstructured{}
		for _, obj := range resources {
			out[obj.GetKind()+"/"+obj.GetNamespace()+"/"+obj.GetName()] = obj
		}
		return out
	}

	t.Run("no standby", func(t *testing.T) {
		resources := separated(t, praxisPlan{phase: phaseServe, namingID: handoverTenant}, "")
		if want := renderForID(t, handoverTenant); !reflect.DeepEqual(byKey(resources), want) {
			t.Fatal("a tenant without a standby must get its resources as rendered")
		}
		requireCallsDefinedClusters(t, resources)
	})
	t.Run("standby", func(t *testing.T) {
		for _, plan := range []praxisPlan{{phase: phaseTakeOver, namingID: standby}, {phase: phaseServe, namingID: standby}} {
			resources := separated(t, plan, PraxisStandbyActive)
			got := byKey(resources)
			requireRouting(t, sharedFilter(got), namespace, standby, standby)
			// The ExternalModel filters call the shared pre-processing ExtProc too.
			requireCallsDefinedClusters(t, resources)
			rendered := renderForID(t, standby)
			for key, obj := range got {
				if obj.GetKind() != gvkEnvoyFilter.Kind && !reflect.DeepEqual(obj, rendered[key]) {
					t.Errorf("%s changed; only EnvoyFilters name the standby's clusters", key)
				}
			}
		}
	})
	t.Run("standby the gateway may have used", func(t *testing.T) {
		// staging and ready: the marker write after a move failed, and the
		// pass that moves the gateway on finds the marker it left.
		for _, marker := range []string{PraxisStandbyStaging, PraxisStandbyReady, PraxisStandbyActive, PraxisStandbyRetiring} {
			resources := separated(t, praxisPlan{phase: phaseSettle, namingID: handoverTenant}, marker)
			requireRouting(t, sharedFilter(byKey(resources)), namespace, handoverTenant, handoverTenant, standby)
			requireCallsDefinedClusters(t, resources)
		}
	})
}

func TestStandbyIDRoundTrips(t *testing.T) {
	for _, id := range []string{"", "redteam", "praxis", "praxis-redteam"} {
		if got := canonicalID(StandbyID(id)); got != id {
			t.Errorf("canonicalID(StandbyID(%q)) = %q", id, got)
		}
		if got := canonicalID(id); got != id {
			t.Errorf("canonicalID(%q) = %q, want it unchanged", id, got)
		}
	}
	// The default tenant's standby must not take the names of a tenant that
	// happens to be called like the suffix.
	if PayloadProcessingDeploymentName(StandbyID("")) == PayloadProcessingDeploymentName("praxis") {
		t.Fatal("the default tenant's standby collides with tenant \"praxis\"")
	}
}

func renderForID(t *testing.T, id string) map[string]unstructured.Unstructured {
	t.Helper()
	base, err := render.Build(manifestPath)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	resources, err := Rename(base, id, "gateway-ns")
	if err != nil {
		t.Fatalf("Rename(%q): %v", id, err)
	}
	resources, err = SplitPostAuthResources(resources, id, "gateway-ns", handoverNamespace)
	if err != nil {
		t.Fatalf("SplitPostAuthResources(%q): %v", id, err)
	}
	out := make(map[string]unstructured.Unstructured, len(resources))
	for i := range resources {
		out[resources[i].GetKind()+"/"+resources[i].GetNamespace()+"/"+resources[i].GetName()] = resources[i]
	}
	return out
}

func TestStandbyRendersNextToTheTenantsOwnNames(t *testing.T) {
	requireManifests(t)
	// The last name is long enough for its standby names to be hashed.
	for _, tenantID := range []string{"", handoverTenant, "a-tenant-with-a-name-long-enough-to-be-hashed"} {
		t.Run("tenant "+tenantID, func(t *testing.T) {
			own := renderForID(t, tenantID)
			standby := renderForID(t, StandbyID(tenantID))
			if len(standby) != len(own) {
				t.Fatalf("standby renders %d objects, the tenant's own names %d", len(standby), len(own))
			}
			// What no tenant suffixes is the same object for every tenant already.
			other := renderForID(t, "another-tenant")

			for key, obj := range standby {
				for _, problem := range invalidNamesAndLabels(&obj) {
					t.Errorf("%s: %s", key, problem)
				}
				_, shared := own[key]
				_, clusterWide := other[key]
				externalModel := slices.Contains([]string{
					PayloadProcessingExternalModelDeploymentName(tenantID),
					PayloadProcessingExternalModelPluginsConfigMapForTenant(tenantID),
				}, obj.GetName())
				wantShared := clusterWide || externalModel || obj.GetKind() == gvkEnvoyFilter.Kind
				if shared != wantShared {
					t.Errorf("%s: same object under the tenant's own names = %v, want %v", key, shared, wantShared)
				}
			}

			filter := standby["EnvoyFilter//"+PayloadProcessingEnvoyFilterName(tenantID)]
			raw, err := json.Marshal(filter.Object)
			if err != nil {
				t.Fatal(err)
			}
			for _, service := range []string{PayloadPreProcessingServiceName(StandbyID(tenantID)), PayloadProcessingServiceName(StandbyID(tenantID))} {
				if !strings.Contains(string(raw), service+".") {
					t.Errorf("the standby's EnvoyFilter does not send to Service %s", service)
				}
			}
		})
	}
}

// invalidNamesAndLabels reports what the API server would reject in the name
// and in the label values an identifier ends up in.
func invalidNamesAndLabels(obj *unstructured.Unstructured) []string {
	problems := validation.IsDNS1123Subdomain(obj.GetName())
	if obj.GetKind() == gvkService.Kind {
		problems = append(problems, validation.IsDNS1035Label(obj.GetName())...)
	}
	for _, path := range [][]string{
		{"metadata", "labels"},
		{"spec", "selector"},
		{"spec", "selector", "matchLabels"},
		{"spec", "template", "metadata", "labels"},
	} {
		labels, _, _ := unstructured.NestedMap(obj.Object, path...)
		for key, value := range labels {
			text, ok := value.(string)
			if !ok {
				continue
			}
			for _, problem := range validation.IsValidLabelValue(text) {
				problems = append(problems, strings.Join(path, ".")+"["+key+"]: "+problem)
			}
		}
	}
	return problems
}

func TestPlanPraxis(t *testing.T) {
	standby := StandbyID(handoverTenant)
	for _, tc := range []struct {
		name                     string
		status, handover, marker string
		want                     praxisPlan
	}{
		{name: "no handover", status: PayloadProcessingStatusSteady,
			want: praxisPlan{phase: phaseServe, namingID: handoverTenant}},
		{name: "standby requested next to IPP", handover: PayloadProcessingHandoverRequested,
			want: praxisPlan{phase: phaseStage, namingID: standby}},
		{name: "standby still starting", handover: PayloadProcessingHandoverRequested, marker: PraxisStandbyStaging,
			want: praxisPlan{phase: phaseStage, namingID: standby}},
		{name: "IPP writers stopped", status: PayloadProcessingStatusSteady, handover: PayloadProcessingHandoverRequested, marker: PraxisStandbyReady,
			want: praxisPlan{phase: phaseTakeOver, namingID: standby}},
		{name: "request made again after its standby was deleted", status: PayloadProcessingStatusSteady, handover: PayloadProcessingHandoverRequested,
			want: praxisPlan{phase: phaseTakeOver, namingID: standby}},
		{name: "IPP draining", status: PayloadProcessingStatusSteady, handover: "draining", marker: PraxisStandbyActive,
			want: praxisPlan{phase: phaseServe, namingID: standby}},
		{name: "IPP deleted", status: PayloadProcessingStatusSteady, marker: PraxisStandbyActive,
			want: praxisPlan{phase: phaseSettle, namingID: handoverTenant}},
		{name: "maas-controller fell back while the standby started", status: PayloadProcessingStatusSteady, marker: PraxisStandbyStaging,
			want: praxisPlan{phase: phaseSettle, namingID: handoverTenant}},
		{name: "standby draining", status: PayloadProcessingStatusSteady, marker: PraxisStandbyRetiring,
			want: praxisPlan{phase: phaseServe, namingID: handoverTenant}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			annotations := map[string]string{}
			for key, value := range map[string]string{
				AnnotationPayloadProcessingStatus:   tc.status,
				AnnotationPayloadProcessingHandover: tc.handover,
				AnnotationPraxisStandby:             tc.marker,
			} {
				if value != "" {
					annotations[key] = value
				}
			}
			if got := planPraxis(newMTCFixture(handoverNamespace, annotations), handoverTenant); got != tc.want {
				t.Fatalf("planPraxis = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestHandoverStagesStandbyNextToLegacyIPP(t *testing.T) {
	standby := StandbyID(handoverTenant)
	h := newHandoverRun(t, map[string]string{AnnotationPayloadProcessingHandover: PayloadProcessingHandoverRequested}, legacyEnvoyFilter())

	res := h.reconcile(t)
	if res.RequeueAfter != constants.NotReadyRequeueInterval {
		t.Fatalf("RequeueAfter = %v, want %v while the standby starts", res.RequeueAfter, constants.NotReadyRequeueInterval)
	}
	if got := h.annotations(t)[AnnotationPraxisStandby]; got != PraxisStandbyStaging {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got, PraxisStandbyStaging)
	}
	applied := h.applied()
	assertContains(t, applied, "Deployment/"+PayloadPreProcessingDeploymentName(standby))
	assertContains(t, applied, "Deployment/"+PayloadProcessingDeploymentName(standby))
	assertContains(t, applied, "Service/"+PayloadProcessingServiceName(standby))
	requireNoEnvoyFilterApplied(t, applied)
	for _, a := range applied {
		kind, name, _ := strings.Cut(a, "/")
		if strings.HasPrefix(name, PayloadProcessingExternalModelName) {
			t.Errorf("%s applied: IPP still serves the tenant's ExternalModels", a)
		}
		clusterWide := kind == "ClusterRole" || name == PayloadProcessingMetricsReaderName
		if !clusterWide && !strings.Contains(name, standbyIDPrefix) {
			t.Errorf("%s applied under a name the legacy IPP may hold", a)
		}
	}

	h.add(t, extProcDeployments(standby, true)...)
	res = h.reconcile(t)
	if res.RequeueAfter != handoverResync {
		t.Fatalf("RequeueAfter = %v, want %v once the standby is available", res.RequeueAfter, handoverResync)
	}
	annotations := h.annotations(t)
	if got := annotations[AnnotationPraxisStandby]; got != PraxisStandbyReady {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got, PraxisStandbyReady)
	}
	if got := annotations[AnnotationPayloadProcessingStatus]; got != "" {
		t.Fatalf("status = %q, want it left to maas-controller", got)
	}
	requireNoEnvoyFilterApplied(t, h.applied())
	if deleted := h.deleted(); len(deleted) != 0 {
		t.Fatalf("deleted %v, want nothing", deleted)
	}
}

// A failed pass asks for its retry with the error alone: controller-runtime
// ignores a requeue delay returned next to one, and warns about it.
func TestHandoverReturnsOnlyTheErrorWhenTheReadyMarkerIsRefused(t *testing.T) {
	annotations := map[string]string{
		AnnotationPayloadProcessingHandover: PayloadProcessingHandoverRequested,
		AnnotationPraxisStandby:             PraxisStandbyStaging,
	}
	objects := append(extProcDeployments(StandbyID(handoverTenant), true), legacyEnvoyFilter())
	h := newHandoverRun(t, annotations, objects...)
	h.refuseMarker = PraxisStandbyReady

	res, err := h.r.Reconcile(context.Background(), mtcRequest(handoverNamespace))
	if err == nil {
		t.Fatal("Reconcile succeeded, want the marker write error so the pass is retried")
	}
	if !res.IsZero() {
		t.Fatalf("result = %+v next to an error, want none", res)
	}
}

// maas-controller deletes IPP first when no answer comes in time. An answer
// decided on an older read must not land on top of that.
func TestHandoverAnswerIsRefusedOnceTheTenantConfigChanged(t *testing.T) {
	h := newHandoverRun(t, map[string]string{AnnotationPayloadProcessingHandover: PayloadProcessingHandoverRequested}, legacyEnvoyFilter())
	read := NewMaasTenantConfig()
	if err := h.client.Get(context.Background(), mtcRequest(handoverNamespace).NamespacedName, read); err != nil {
		t.Fatalf("get MaasTenantConfig: %v", err)
	}
	fellBack := read.DeepCopy()
	annotations := fellBack.GetAnnotations()
	annotations[AnnotationPayloadProcessingHandover] = "fallback"
	fellBack.SetAnnotations(annotations)
	if err := h.client.Update(context.Background(), fellBack); err != nil {
		t.Fatalf("update MaasTenantConfig: %v", err)
	}

	_, err := h.r.prepareStandby(context.Background(), ctrl.Log, read, handoverNamespace)

	if !apierrors.IsConflict(err) {
		t.Fatalf("prepareStandby error = %v, want a conflict", err)
	}
	if value, present := h.annotations(t)[AnnotationPraxisStandby]; present {
		t.Fatalf("%s = %q, want no answer to a request that is over", AnnotationPraxisStandby, value)
	}
	if applied := h.applied(); len(applied) != 0 {
		t.Fatalf("applied %v, want nothing", applied)
	}
}

func TestHandoverRetiresStandbyWhenTheRequestIsWithdrawn(t *testing.T) {
	standby := StandbyID(handoverTenant)
	objects := append(extProcDeployments(standby, true),
		handoverObject(gvkService, PayloadProcessingServiceName(standby), ManagedByAIGatewayController),
		legacyEnvoyFilter(),
	)
	want := []string{PayloadPreProcessingDeploymentName(standby), PayloadProcessingDeploymentName(standby), PayloadProcessingServiceName(standby)}
	grants := nemoCallerRBAC([]nemoCallout{{serviceName: "nemo", serviceNamespace: "nemo-ns", authenticated: true}},
		handoverNamespace, handoverNamespace, PayloadProcessingPostServiceAccountName(standby))
	for i := range grants {
		objects = append(objects, grants[i].DeepCopy())
		want = append(want, grants[i].GetName())
	}
	// IPP stays: the migration is blocked, or maas-controller deletes IPP first.
	h := newHandoverRun(t, map[string]string{AnnotationPraxisStandby: PraxisStandbyReady}, objects...)

	if res := h.reconcile(t); res.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter = %v, want to wait for the next MaasTenantConfig event", res.RequeueAfter)
	}
	if applied := h.applied(); len(applied) != 0 {
		t.Fatalf("applied %v, want nothing", applied)
	}
	deleted := h.deleted()
	slices.Sort(deleted)
	slices.Sort(want)
	if !slices.Equal(deleted, want) {
		t.Fatalf("deleted %v, want the standby and its NeMo grants only: %v", deleted, want)
	}
	if got, present := h.annotations(t)[AnnotationPraxisStandby]; present {
		t.Fatalf("%s = %q, want it removed", AnnotationPraxisStandby, got)
	}
}

func TestHandoverTakesOverTheEnvoyFilterOnceTheStandbyIsAvailable(t *testing.T) {
	standby := StandbyID(handoverTenant)
	annotations := map[string]string{
		AnnotationPayloadProcessingStatus:   PayloadProcessingStatusSteady,
		AnnotationPayloadProcessingHandover: PayloadProcessingHandoverRequested,
		AnnotationPraxisStandby:             PraxisStandbyReady,
	}

	t.Run("standby lost its replicas", func(t *testing.T) {
		objects := append(extProcDeployments(standby, false), legacyEnvoyFilter())
		h := newHandoverRun(t, annotations, objects...)

		if res := h.reconcile(t); res.RequeueAfter != constants.NotReadyRequeueInterval {
			t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, constants.NotReadyRequeueInterval)
		}
		requireNoEnvoyFilterApplied(t, h.applied())
		if got := h.annotations(t)[AnnotationPraxisStandby]; got != PraxisStandbyReady {
			t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got, PraxisStandbyReady)
		}
	})

	t.Run("standby available", func(t *testing.T) {
		objects := append(extProcDeployments(standby, true), legacyEnvoyFilter())
		h := newHandoverRun(t, annotations, objects...)

		if res := h.reconcile(t); res.RequeueAfter != handoverResync {
			t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, handoverResync)
		}
		applied := h.applied()
		requireEnvoyFiltersAppliedLast(t, applied)
		assertContains(t, applied, "Deployment/"+PayloadProcessingDeploymentName(standby))
		if slices.Contains(applied, "Deployment/"+PayloadProcessingDeploymentName(handoverTenant)) {
			t.Fatalf("applied %v: the legacy IPP still holds the tenant's own Deployment name", applied)
		}
		if got := h.annotations(t)[AnnotationPraxisStandby]; got != PraxisStandbyActive {
			t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got, PraxisStandbyActive)
		}
		if deleted := h.deleted(); len(deleted) != 0 {
			t.Fatalf("deleted %v: the EnvoyFilter must be replaced in place", deleted)
		}
		requireRouting(t, h.envoyFilter, handoverNamespace, standby, standby)
	})

	t.Run("a marker that could not be written is retried", func(t *testing.T) {
		objects := append(extProcDeployments(standby, true), legacyEnvoyFilter())
		h := newHandoverRun(t, annotations, objects...)
		h.refuseMarker = PraxisStandbyActive

		if _, err := h.r.Reconcile(context.Background(), mtcRequest(handoverNamespace)); err == nil {
			t.Fatal("Reconcile succeeded, want the marker write error so the pass is retried")
		}
		if got := h.annotations(t)[AnnotationPraxisStandby]; got != PraxisStandbyReady {
			t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got, PraxisStandbyReady)
		}

		h.refuseMarker = ""
		h.reconcile(t)
		if got := h.annotations(t)[AnnotationPraxisStandby]; got != PraxisStandbyActive {
			t.Fatalf("%s = %q after the retry, want %q", AnnotationPraxisStandby, got, PraxisStandbyActive)
		}
	})

	t.Run("no other phase replaces a foreign EnvoyFilter", func(t *testing.T) {
		settling := maps.Clone(annotations)
		delete(settling, AnnotationPayloadProcessingHandover)
		settling[AnnotationPraxisStandby] = PraxisStandbyActive
		objects := append(extProcDeployments(handoverTenant, true), legacyEnvoyFilter())
		h := newHandoverRun(t, settling, objects...)

		if res := h.reconcile(t); res.RequeueAfter != constants.NotReadyRequeueInterval {
			t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, constants.NotReadyRequeueInterval)
		}
		if applied := h.applied(); len(applied) != 0 {
			t.Fatalf("applied %v, want nothing while another controller owns the EnvoyFilter", applied)
		}
	})
}

func TestHandoverClaimsTheStatusBeforeItTakesOver(t *testing.T) {
	standby := StandbyID(handoverTenant)
	objects := append(extProcDeployments(standby, true), legacyEnvoyFilter())
	h := newHandoverRun(t, map[string]string{
		AnnotationPayloadProcessingStatus:   PayloadProcessingStatusCleanupComplete,
		AnnotationPayloadProcessingHandover: PayloadProcessingHandoverRequested,
		AnnotationPraxisStandby:             PraxisStandbyReady,
	}, objects...)

	if res := h.reconcile(t); res.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter = %v, want to wait for the claim's own event", res.RequeueAfter)
	}
	got := h.annotations(t)
	if got[AnnotationPayloadProcessingStatus] != PayloadProcessingStatusSteady {
		t.Fatalf("status = %q, want %q", got[AnnotationPayloadProcessingStatus], PayloadProcessingStatusSteady)
	}
	if got[AnnotationPraxisStandby] != PraxisStandbyReady {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got[AnnotationPraxisStandby], PraxisStandbyReady)
	}
	if applied, deleted := h.applied(), h.deleted(); len(applied) != 0 || len(deleted) != 0 {
		t.Fatalf("applied %v, deleted %v: the claiming pass must leave the standby and the EnvoyFilter alone", applied, deleted)
	}
}

func TestHandoverKeepsServingFromTheStandbyWhileIPPDrains(t *testing.T) {
	standby := StandbyID(handoverTenant)
	h := newHandoverRun(t, map[string]string{
		AnnotationPayloadProcessingStatus:   PayloadProcessingStatusSteady,
		AnnotationPayloadProcessingHandover: "draining",
		AnnotationPraxisStandby:             PraxisStandbyActive,
	})

	if res := h.reconcile(t); res.RequeueAfter != handoverResync {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, handoverResync)
	}
	applied := h.applied()
	assertContains(t, applied, "Deployment/"+PayloadProcessingDeploymentName(standby))
	assertContains(t, applied, "EnvoyFilter/"+PayloadProcessingEnvoyFilterName(handoverTenant))
	if slices.Contains(applied, "Deployment/"+PayloadProcessingDeploymentName(handoverTenant)) {
		t.Fatalf("applied %v: the draining IPP still holds the tenant's own Deployment name", applied)
	}
	if got := h.annotations(t)[AnnotationPraxisStandby]; got != PraxisStandbyActive {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got, PraxisStandbyActive)
	}
	// The same EnvoyFilter as the takeover applied: the gateway stays where it is.
	requireRouting(t, h.envoyFilter, handoverNamespace, standby, standby)
}

func TestHandoverSettlesOnTheTenantsOwnNames(t *testing.T) {
	standby := StandbyID(handoverTenant)
	annotations := map[string]string{
		AnnotationPayloadProcessingStatus: PayloadProcessingStatusSteady,
		AnnotationPraxisStandby:           PraxisStandbyActive,
	}
	h := newHandoverRun(t, annotations, extProcDeployments(standby, true)...)

	res := h.reconcile(t)
	if res.RequeueAfter != constants.NotReadyRequeueInterval {
		t.Fatalf("RequeueAfter = %v, want %v while the ExtProc under the tenant's names starts", res.RequeueAfter, constants.NotReadyRequeueInterval)
	}
	applied := h.applied()
	assertContains(t, applied, "Deployment/"+PayloadProcessingDeploymentName(handoverTenant))
	requireNoEnvoyFilterApplied(t, applied)
	if got := h.annotations(t)[AnnotationPraxisStandby]; got != PraxisStandbyActive {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got, PraxisStandbyActive)
	}

	h.add(t, extProcDeployments(handoverTenant, true)...)
	res = h.reconcile(t)
	if res.RequeueAfter != defaultHandoverDrain {
		t.Fatalf("RequeueAfter = %v, want the drain %v", res.RequeueAfter, defaultHandoverDrain)
	}
	requireEnvoyFiltersAppliedLast(t, h.applied())
	// The connections the standby still serves keep its clusters while the
	// listener drains them.
	requireRouting(t, h.envoyFilter, handoverNamespace, handoverTenant, handoverTenant, standby)
	got := h.annotations(t)
	if got[AnnotationPraxisStandby] != PraxisStandbyRetiring {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got[AnnotationPraxisStandby], PraxisStandbyRetiring)
	}
	if want := handoverClock.Format(time.RFC3339); got[AnnotationPraxisStandbyTime] != want {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandbyTime, got[AnnotationPraxisStandbyTime], want)
	}
	if deleted := h.deleted(); len(deleted) != 0 {
		t.Fatalf("deleted %v: the standby still finishes the requests it took", deleted)
	}
}

// The standby drains from the moment it began retiring, not from the start of
// that second: a drain shorter than a second would otherwise be over at once.
func TestHandoverKeepsADrainShorterThanASecond(t *testing.T) {
	const drain = 500 * time.Millisecond
	annotations := map[string]string{
		AnnotationPayloadProcessingStatus:        PayloadProcessingStatusSteady,
		AnnotationPraxisStandby:                  PraxisStandbyActive,
		AnnotationPayloadProcessingHandoverDrain: drain.String(),
	}
	objects := append(extProcDeployments(StandbyID(handoverTenant), true), extProcDeployments(handoverTenant, true)...)
	h := newHandoverRun(t, annotations, objects...)
	now := handoverClock.Add(750 * time.Millisecond)
	handoverNow = func() time.Time { return now }

	if res := h.reconcile(t); res.RequeueAfter != drain {
		t.Fatalf("RequeueAfter = %v, want the drain %v", res.RequeueAfter, drain)
	}
	got := h.annotations(t)
	if got[AnnotationPraxisStandby] != PraxisStandbyRetiring {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandby, got[AnnotationPraxisStandby], PraxisStandbyRetiring)
	}
	if want := now.Format(time.RFC3339Nano); got[AnnotationPraxisStandbyTime] != want {
		t.Fatalf("%s = %q, want %q", AnnotationPraxisStandbyTime, got[AnnotationPraxisStandbyTime], want)
	}
	if deleted := h.deleted(); len(deleted) != 0 {
		t.Fatalf("deleted %v: the standby still finishes the requests it took", deleted)
	}
}

func TestHandoverDeletesTheStandbyAfterItsDrain(t *testing.T) {
	standby := StandbyID(handoverTenant)
	retiringSince := func(age time.Duration, extra map[string]string) map[string]string {
		annotations := map[string]string{
			AnnotationPayloadProcessingStatus: PayloadProcessingStatusSteady,
			AnnotationPraxisStandby:           PraxisStandbyRetiring,
			AnnotationPraxisStandbyTime:       handoverClock.Add(-age).Format(time.RFC3339),
		}
		maps.Copy(annotations, extra)
		return annotations
	}
	key := func(obj client.Object) string {
		return obj.GetObjectKind().GroupVersionKind().Kind + "/" + obj.GetName()
	}
	// The objects that serve the tenant, and the standby's: only the
	// EnvoyFilter is the same object in both.
	own := map[string]client.Object{}
	for _, obj := range seedPraxisOwnedForCleanup(handoverTenant, handoverNamespace) {
		switch obj.GetObjectKind().GroupVersionKind() {
		case gvkDeployment, gvkService, gvkConfigMap, gvkServiceAccount, gvkEnvoyFilter, gvkDestinationRule:
			own[key(obj)] = obj
		}
	}
	standbyOnly := map[string]client.Object{}
	for _, obj := range seedPraxisOwnedForCleanup(standby, handoverNamespace) {
		if _, shared := own[key(obj)]; !shared {
			standbyOnly[key(obj)] = obj
		}
	}
	if _, shared := own["EnvoyFilter/"+PayloadProcessingEnvoyFilterName(standby)]; !shared || len(standbyOnly) == 0 {
		t.Fatalf("fixture: want the EnvoyFilter shared and the rest of the standby apart, got own=%v standby=%v", slices.Collect(maps.Keys(own)), slices.Collect(maps.Keys(standbyOnly)))
	}
	objects := func() []client.Object {
		var out []client.Object
		for _, obj := range slices.Concat(slices.Collect(maps.Values(own)), slices.Collect(maps.Values(standbyOnly))) {
			if copied, ok := obj.DeepCopyObject().(client.Object); ok {
				out = append(out, copied)
			}
		}
		return out
	}
	missing := func(t *testing.T, h *handoverRun, set map[string]client.Object) []string {
		t.Helper()
		var out []string
		for name, obj := range set {
			live := &unstructured.Unstructured{}
			live.SetGroupVersionKind(obj.GetObjectKind().GroupVersionKind())
			err := h.client.Get(context.Background(), client.ObjectKeyFromObject(obj), live)
			if apierrors.IsNotFound(err) {
				out = append(out, name)
			} else if err != nil {
				t.Fatalf("get %s: %v", name, err)
			}
		}
		slices.Sort(out)
		return out
	}

	t.Run("drain still running", func(t *testing.T) {
		h := newHandoverRun(t, retiringSince(time.Minute, nil), objects()...)
		if res := h.reconcile(t); res.RequeueAfter != defaultHandoverDrain-time.Minute {
			t.Fatalf("RequeueAfter = %v, want the rest of the drain", res.RequeueAfter)
		}
		if gone := missing(t, h, standbyOnly); len(gone) != 0 {
			t.Fatalf("deleted %v before the drain ended", gone)
		}
		requireRouting(t, h.envoyFilter, handoverNamespace, handoverTenant, handoverTenant, standby)
	})

	t.Run("drain shortened by the tenant", func(t *testing.T) {
		h := newHandoverRun(t, retiringSince(time.Minute, map[string]string{AnnotationPayloadProcessingHandoverDrain: "90s"}), objects()...)
		if res := h.reconcile(t); res.RequeueAfter != 30*time.Second {
			t.Fatalf("RequeueAfter = %v, want 30s", res.RequeueAfter)
		}
	})

	t.Run("drain ended", func(t *testing.T) {
		h := newHandoverRun(t, retiringSince(defaultHandoverDrain, nil), objects()...)
		if res := h.reconcile(t); res.RequeueAfter != handoverResync {
			t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, handoverResync)
		}
		if gone := missing(t, h, standbyOnly); len(gone) != len(standbyOnly) {
			t.Fatalf("deleted %v of the standby, want all of %v", gone, slices.Sorted(maps.Keys(standbyOnly)))
		}
		if gone := missing(t, h, own); len(gone) != 0 {
			t.Fatalf("deleted %v, which serve the tenant", gone)
		}
		got := h.annotations(t)
		for _, key := range []string{AnnotationPraxisStandby, AnnotationPraxisStandbyTime} {
			if value, present := got[key]; present {
				t.Errorf("%s = %q, want it removed", key, value)
			}
		}
		// The marker's removal brings the next pass, which drops the
		// standby's clusters.
		h.reconcile(t)
		requireRouting(t, h.envoyFilter, handoverNamespace, handoverTenant, handoverTenant)
	})

	t.Run("drain ended before the tenant published its infrastructure namespace", func(t *testing.T) {
		h := newHandoverRun(t, retiringSince(defaultHandoverDrain, nil), objects()...)
		mtc := NewMaasTenantConfig()
		if err := h.client.Get(context.Background(), mtcRequest(handoverNamespace).NamespacedName, mtc); err != nil {
			t.Fatalf("get MaasTenantConfig: %v", err)
		}
		unstructured.RemoveNestedField(mtc.Object, "status", "infraNamespace")
		if err := h.client.Update(context.Background(), mtc); err != nil {
			t.Fatalf("update MaasTenantConfig: %v", err)
		}

		if res := h.reconcile(t); res.RequeueAfter != constants.NotReadyRequeueInterval {
			t.Fatalf("RequeueAfter = %v, want %v until the namespace is published", res.RequeueAfter, constants.NotReadyRequeueInterval)
		}
		if gone := missing(t, h, standbyOnly); len(gone) != len(standbyOnly) {
			t.Fatalf("deleted %v of the standby, want all of %v", gone, slices.Sorted(maps.Keys(standbyOnly)))
		}
		if value, present := h.annotations(t)[AnnotationPraxisStandby]; present {
			t.Errorf("%s = %q, want it removed", AnnotationPraxisStandby, value)
		}
	})
}

func TestSwitchBackToIPPDeletesTheStandbyToo(t *testing.T) {
	standby := StandbyID(handoverTenant)
	mtc := withMTCFinalizer(newMTC(handoverNamespace, handoverTenant, PayloadProcessingBackendIPP, handoverTenant, "ai-tenants"))
	annotations := mtc.GetAnnotations()
	annotations[AnnotationPayloadProcessingStatus] = PayloadProcessingStatusSteady
	annotations[AnnotationPraxisStandby] = PraxisStandbyActive
	mtc.SetAnnotations(annotations)
	aitenant := newAITenantOwner(handoverTenant, "ai-tenants", AITenantPhaseActive, "my-gateway", handoverNamespace, handoverNamespace)
	rec := &recorder{}
	objects := append([]client.Object{mtc, aitenant}, extProcDeployments(standby, true)...)
	objects = append(objects, seedPraxisOwnedForCleanup(handoverTenant, handoverNamespace)...)
	c := fake.NewClientBuilder().WithScheme(mtcSchemeForTests()).WithObjects(objects...).WithInterceptorFuncs(rec.funcs()).Build()
	r := &Reconciler{Client: c, APIReader: c, ManifestPath: manifestPath, Image: "img", ResyncInterval: time.Minute}

	if _, err := r.Reconcile(context.Background(), mtcRequest(handoverNamespace)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	_, _, deleted := rec.snapshot()
	for _, name := range expectedCleanupNames(handoverTenant) {
		assertContains(t, deleted, name)
	}
	assertContains(t, deleted, PayloadPreProcessingDeploymentName(standby))
	assertContains(t, deleted, PayloadProcessingDeploymentName(standby))

	got := NewMaasTenantConfig()
	if err := c.Get(context.Background(), mtcRequest(handoverNamespace).NamespacedName, got); err != nil {
		t.Fatalf("get MaasTenantConfig: %v", err)
	}
	if status := PayloadProcessingStatus(got); status != PayloadProcessingStatusCleanupComplete {
		t.Fatalf("status = %q, want %q", status, PayloadProcessingStatusCleanupComplete)
	}
	if value, present := got.GetAnnotations()[AnnotationPraxisStandby]; present {
		t.Fatalf("%s = %q, want it removed with the standby", AnnotationPraxisStandby, value)
	}
}

// A tenant that leaves praxis while its standby still waits next to the legacy
// IPP was never taken over, so there is no cleanup to report: a
// cleanup-complete here could be claimed by a later switch to praxis as
// maas-controller's word that IPP is gone.
func TestSwitchBackToIPPBeforeTheTakeoverLeavesTheStatusAbsent(t *testing.T) {
	standby := StandbyID(handoverTenant)
	mtc := withMTCFinalizer(newMTC(handoverNamespace, handoverTenant, PayloadProcessingBackendIPP, handoverTenant, "ai-tenants"))
	annotations := mtc.GetAnnotations()
	annotations[AnnotationPayloadProcessingHandover] = PayloadProcessingHandoverRequested
	annotations[AnnotationPraxisStandby] = PraxisStandbyReady
	mtc.SetAnnotations(annotations)
	aitenant := newAITenantOwner(handoverTenant, "ai-tenants", "Pending", "my-gateway", handoverNamespace, handoverNamespace)
	rec := &recorder{}
	objects := append([]client.Object{mtc, aitenant, legacyEnvoyFilter()}, extProcDeployments(standby, true)...)
	c := fake.NewClientBuilder().WithScheme(mtcSchemeForTests()).WithObjects(objects...).WithInterceptorFuncs(rec.funcs()).Build()
	r := &Reconciler{Client: c, APIReader: c, ManifestPath: manifestPath, Image: "img", ResyncInterval: time.Minute}

	if _, err := r.Reconcile(context.Background(), mtcRequest(handoverNamespace)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	_, _, deleted := rec.snapshot()
	assertContains(t, deleted, PayloadPreProcessingDeploymentName(standby))
	assertContains(t, deleted, PayloadProcessingDeploymentName(standby))
	if legacy := PayloadProcessingEnvoyFilterName(handoverTenant); slices.Contains(deleted, legacy) {
		t.Fatalf("deleted EnvoyFilter %s, which still sends the tenant to the legacy IPP", legacy)
	}

	got := NewMaasTenantConfig()
	if err := c.Get(context.Background(), mtcRequest(handoverNamespace).NamespacedName, got); err != nil {
		t.Fatalf("get MaasTenantConfig: %v", err)
	}
	if status, present := got.GetAnnotations()[AnnotationPayloadProcessingStatus]; present {
		t.Fatalf("status = %q, want it absent: the legacy IPP never stopped serving", status)
	}
	if value, present := got.GetAnnotations()[AnnotationPraxisStandby]; present {
		t.Fatalf("%s = %q, want it removed with the standby", AnnotationPraxisStandby, value)
	}
	if controllerutil.ContainsFinalizer(got, PraxisCleanupFinalizer) {
		t.Fatalf("finalizer %s is still set after the cleanup", PraxisCleanupFinalizer)
	}
}

func TestMarkPayloadProcessingCleanupCompleteRemovesAStandbyMarkerLeftBehind(t *testing.T) {
	mtc := newMTCFixture("ns-mark", map[string]string{
		AnnotationPayloadProcessingStatus: PayloadProcessingStatusCleanupComplete,
		AnnotationPraxisStandby:           PraxisStandbyRetiring,
		AnnotationPraxisStandbyTime:       handoverClock.Format(time.RFC3339),
	})
	c := fake.NewClientBuilder().WithScheme(mtcSchemeForTests()).WithObjects(mtc).Build()

	if err := MarkPayloadProcessingCleanupComplete(context.Background(), c, mtc); err != nil {
		t.Fatalf("MarkPayloadProcessingCleanupComplete: %v", err)
	}
	got := NewMaasTenantConfig()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(mtc), got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	want := map[string]string{AnnotationPayloadProcessingStatus: PayloadProcessingStatusCleanupComplete}
	if !maps.Equal(got.GetAnnotations(), want) {
		t.Fatalf("annotations = %v, want %v", got.GetAnnotations(), want)
	}
}

func TestHandoverDrain(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"":      defaultHandoverDrain,
		"0s":    0,
		"45s":   45 * time.Second,
		"30m":   maxHandoverDrain,
		"31m":   defaultHandoverDrain,
		"-1s":   defaultHandoverDrain,
		"later": defaultHandoverDrain,
	} {
		annotations := map[string]string{}
		if value != "" {
			annotations[AnnotationPayloadProcessingHandoverDrain] = value
		}
		if got := handoverDrain(newMTCFixture(handoverNamespace, annotations)); got != want {
			t.Errorf("handoverDrain(%q) = %v, want %v", value, got, want)
		}
	}
}

func TestExtProcAvailable(t *testing.T) {
	deployments := func(mutate func(pre, post *unstructured.Unstructured)) []client.Object {
		pre, post := extProcDeployment(PayloadPreProcessingDeploymentName(handoverTenant), true), extProcDeployment(PayloadProcessingDeploymentName(handoverTenant), true)
		mutate(pre, post)
		return []client.Object{pre, post}
	}
	for _, tc := range []struct {
		name    string
		objects []client.Object
		want    bool
	}{
		{name: "both rolled out", objects: deployments(func(_, _ *unstructured.Unstructured) {}), want: true},
		{name: "not applied yet"},
		{name: "post-auth missing", objects: extProcDeployments(handoverTenant, true)[:1]},
		{name: "pre-auth has no available replica", objects: deployments(func(pre, _ *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(pre.Object, int64(0), "status", "availableReplicas")
		})},
		{name: "post-auth still on the previous spec", objects: deployments(func(_, post *unstructured.Unstructured) {
			post.SetGeneration(2)
		})},
		{name: "post-auth rollout in progress", objects: deployments(func(_, post *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(post.Object, int64(0), "status", "updatedReplicas")
		})},
		{name: "post-auth still runs a pod of the previous spec", objects: deployments(func(_, post *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(post.Object, int64(2), "status", "replicas")
		})},
		{name: "scaled to zero", objects: deployments(func(pre, _ *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(pre.Object, int64(0), "spec", "replicas")
		})},
		{name: "second replica not available", objects: deployments(func(pre, _ *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(pre.Object, int64(2), "spec", "replicas")
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(mtcSchemeForTests()).WithObjects(tc.objects...).Build()
			r := &Reconciler{Client: c, APIReader: c}
			got, err := r.extProcAvailable(context.Background(), handoverTenant, handoverNamespace)
			if err != nil {
				t.Fatalf("extProcAvailable: %v", err)
			}
			if got != tc.want {
				t.Fatalf("extProcAvailable = %v, want %v", got, tc.want)
			}
		})
	}
}
