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
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aigatewayv1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/aigateway/v1alpha1"
	v1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/inference/v1alpha1"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/constants"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/envelope"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/render"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/resolver"
)

// Reconciler primarily watches MaasTenantConfig CRs (owned by
// maas-controller) — mirroring maas-controller's own TenantReconciler — and,
// for every tenant that UsesPraxis (default when AnnotationPayloadProcessingType
// is absent or "praxis"), renders and SSA-applies a per-tenant copy of the
// vendored praxis-extproc manifests into that tenant's Gateway namespace.
// Tenants annotated with PayloadProcessingBackendIPP are ignored:
// maas-controller's own TenantReconciler owns their legacy IPP deployment.
//
// Reconciler still Gets a tenant's owning AITenant (see
// OwningAITenantRef / GatewayRef) — status.gatewayRef and status.phase live
// there, not on MaasTenantConfig — but it only watches AITenant secondarily,
// to react to gatewayRef/phase changes that AnnotationPayloadProcessingType
// alone would miss.
//
// Reconciler does not write AITenant at all (status or otherwise). It does
// track, via PraxisCleanupFinalizer on MaasTenantConfig, whether it has (or
// may have) applied resources for a tenant, so it can delete them again
// when the tenant switches away from praxis or the MaasTenantConfig is
// deleted — SSA only ever upserts the current render set, it never deletes
// what falls out of it.
type Reconciler struct {
	// Client applies the rendered resources and reads/updates MaasTenantConfig
	// (and reads AITenant).
	Client client.Client
	// APIReader reads directly from the API server, bypassing the informer
	// cache. Live reads are required for the AITenant identity/ownership/
	// readiness fence (cache lag can compare stale-to-stale across a
	// delete+recreate) and for the plugins ConfigMap migration guard (cache
	// lag can miss a leftover IPP-shaped ConfigMap before ForceOwnership apply).
	APIReader client.Reader
	// ManifestPath is the controller-owned kustomize entrypoint, e.g.
	// config/manifests/external-model/overlays/odh. It composes the pinned
	// upstream praxis-extproc tree with controller-specific patches.
	ManifestPath string
	// Image replaces the vendored overlay's placeholder container image.
	Image string
	// SkipNetworkPolicy omits the controller-managed payload-processing
	// NetworkPolicy when an installation supplies equivalent networking and the
	// target namespace disallows this controller from creating policies. It is
	// false by default and must be set explicitly by the installer.
	SkipNetworkPolicy bool
	// MaaSAPIRouteNameBase is the base name used to disable ext_proc on
	// maas-api's own HTTPRoute rules; suffixed per tenant like every other
	// resource this package renames.
	MaaSAPIRouteNameBase string
	// ResyncInterval is the RequeueAfter used once a tenant's resources have
	// been successfully applied, so drift gets corrected periodically even
	// without a new watch event (mirrors maas-controller's TenantReconciler
	// setFinalStatus, and this controller's own former --resync-interval
	// ticker). Must be positive.
	ResyncInterval time.Duration
	// DeletionTimeout bounds how long Reconcile keeps retrying cleanup
	// before force-removing PraxisCleanupFinalizer without confirming
	// cleanup succeeded (mirrors maas-controller's
	// AITenantReconciler.DeletionTimeout / forceRemoveAITenantFinalizer):
	// without this, a persistent cleanup failure (or this controller being
	// down) would block MaasTenantConfig (and therefore AITenant) deletion
	// forever. Zero disables the timeout and retries indefinitely.
	DeletionTimeout time.Duration
	// Log receives one entry per reconcile, plus any render/apply/cleanup
	// error.
	Log logr.Logger
	// Recorder publishes a Warning Event on an AIGuardrail this tenant fails
	// closed although the guardrail reconciler accepted it. Nil disables them.
	Recorder events.EventRecorder

	// nemoOutsideInfra holds, per tenant namespace, what reportNemoOutsideInfra
	// last reported, so it reports only changes.
	nemoOutsideInfra sync.Map
}

// tenantEventPredicates returns the watch predicates that filter the tenant
// reconciler's watches so that only events that can change the rendered
// praxis stack enqueue a reconcile.
//
// Without predicates, every update to a watched object — including status-only
// writes and Secret metadata bumps — re-applied the whole tenant stack. In
// busy namespaces (maas-controller status writebacks, test-driven model churn,
// this controller's own ExternalModel status writes) that produced one full
// praxis re-apply per unrelated event at event cadence.
//
// GenerationChangedPredicate admits creates, deletes, generic events, and
// updates whose spec changed (metadata.generation bumped); it drops status-only
// and metadata-only updates, which cannot change the rendered output.
//
// The AITenant watch additionally needs status updates that the enqueue
// mapper or the apply path reads: status.tenantNamespace (the mapper reads
// it, so the event that first populates it must be admitted or a new
// AITenant would never map to its MaasTenantConfig), and status.gatewayRef /
// DeployReady transitions (the apply path targets the Gateway they name, and
// steady state returns without a requeue). Other status-only writes are
// dropped. The MaasTenantConfig watch additionally admits annotation
// changes and changes to the labels IdentifierFor reads, neither of which
// bumps metadata.generation.
func tenantEventPredicates() map[string]predicate.Predicate {
	aitenantUpdate := predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				aitenantConfigNamespace(e.ObjectOld) != aitenantConfigNamespace(e.ObjectNew) {
				return true
			}
			// The reconcile reads status.gatewayRef and DeployReady to pick
			// the target Gateway, and the steady-state path returns without
			// scheduling a requeue: admit their transitions so a gateway
			// re-claim or Ready↔Failed flip reconciles promptly instead of
			// waiting out the resync interval.
			old, oldOK := asUnstructured(e.ObjectOld)
			current, currentOK := asUnstructured(e.ObjectNew)
			if !oldOK || !currentOK {
				return false
			}
			oldName, oldNamespace, oldReady := GatewayRef(old)
			newName, newNamespace, newReady := GatewayRef(current)
			return oldName != newName || oldNamespace != newNamespace || oldReady != newReady ||
				DeployReady(old) != DeployReady(current)
		},
	}
	// Annotations carry the payload-processing backend, maas-controller's IPP
	// handoff signal and the operator overrides (experimental-*,
	// AnnotationForcePayloadProcessingMigration), and none of them bump
	// metadata.generation. Every annotation change is admitted, as in
	// maas-controller's MaasTenantConfig watch: the handoff and migration
	// gate waits return without a requeue and rely on it, and a tenant that
	// never used praxis returns without any. The controllers' own handoff
	// writes cost one extra pass each; they are transitions, not a loop.
	//
	// IdentifierFor names every per-tenant resource from two labels, so a
	// change to it is admitted too; other label changes are dropped.
	tenantIdentityChanged := predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			return IdentifierFor(e.ObjectOld) != IdentifierFor(e.ObjectNew)
		},
	}
	maastenantconfigUpdate := predicate.Or(
		predicate.GenerationChangedPredicate{},
		predicate.AnnotationChangedPredicate{},
		tenantIdentityChanged,
	)
	return map[string]predicate.Predicate{
		"maastenantconfig": maastenantconfigUpdate,
		"aitenant":         aitenantUpdate,
		"externalmodel":    predicate.GenerationChangedPredicate{},
		"externalprovider": predicate.GenerationChangedPredicate{},
	}
}

// asUnstructured converts a watch object to *unstructured.Unstructured.
func asUnstructured(obj client.Object) (*unstructured.Unstructured, bool) {
	u, ok := obj.(*unstructured.Unstructured)
	return u, ok
}

// aitenantConfigNamespace reads the MaasTenantConfig namespace an AITenant's
// status points at; empty when unset or the object is not an AITenant.
func aitenantConfigNamespace(obj client.Object) string {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return ""
	}
	namespace, _ := ConfigNamespace(u)
	return namespace
}

// notControllerOwned reports whether an object was not rendered by this
// controller, e.g. a credential source rather than controller output.
func notControllerOwned(obj client.Object) bool {
	return obj.GetLabels()[managedByLabel] != render.FieldOwner
}

// tenantSecretPredicate filters the tenant Secret watch. The watch exists to
// react to credential sources changing in the tenant namespace; without the
// filter it also fired on this controller's own output — projected credential
// copies (agc-cred-*) and the payload-processing ServiceAccount's dockercfg —
// self-triggering a full praxis re-apply per write. OpenShift-injected
// dockercfg churn (builder/deployer/default tokens) is not excludable at watch
// time, but it only occurs at namespace lifecycle boundaries, before the
// MaasTenantConfig it would enqueue exists.
//
// Deletes are always admitted, including of controller-owned copies: a copy
// is removed by the attachment reconciler acting on the model in the model's
// namespace, which no tenant-side watch maps back to this tenant, so the
// Secret delete is the only event that can trigger the tenant reconcile
// dropping the candidate (and its Secret mount) from the rendered stack.
// Dropping it would leave the ExtProc mounting a deleted Secret — blocking
// new pods — until the resync interval.
//
// Creates of copies are admitted for the same reason in reverse: when the
// delete above removed an attachment-only tenant's ExtProc, re-attaching the
// model republishes a byte-identical overlay (its inert entry was never
// dropped), so no ConfigMap event fires and the copy create is the only event
// that renders the ExtProc again (RHOAIENG-103279). Only the ExternalModel
// reconciler creates copies, so this never self-triggers; their updates stay
// filtered, as they cannot change the rendered stack.
func tenantSecretPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return notControllerOwned(e.Object) || e.Object.GetLabels()[LabelCredentialCopy] == "true"
		},
		UpdateFunc:  func(e event.UpdateEvent) bool { return notControllerOwned(e.ObjectNew) },
		GenericFunc: func(e event.GenericEvent) bool { return notControllerOwned(e.Object) },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
	}
}

// pluginsConfigMapPredicate filters the plugins ConfigMap watch to writes this
// controller did not make: an IPP-shaped leftover that blocks the
// RHOAIENG-98846 migration gate belongs to maas-controller or an operator,
// while this controller's own applies need no second pass. An update away
// from IPP-shaped data is admitted whoever owns the ConfigMap, since only that
// change or a delete can end the gate's wait, and this controller never
// writes IPP-shaped data. Deletes are always admitted: removing a leftover
// ends the gate's wait, and a removed rendered ConfigMap must be applied again.
func pluginsConfigMapPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return notControllerOwned(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return notControllerOwned(e.ObjectNew) || ippShapedConfigMap(e.ObjectOld)
		},
		GenericFunc: func(e event.GenericEvent) bool { return notControllerOwned(e.Object) },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
	}
}

// SetupWithManager registers the MaasTenantConfig watch (primary trigger)
// and secondary watches mapped back to the owning MaasTenantConfig,
// mirroring maas-controller's own TenantReconciler.SetupWithManager shape.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	preds := tenantEventPredicates()
	// IndexField only records the extractor against a cache that has not
	// started yet, so context.Background is sufficient (as in pkg/guardrail).
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), NewMaasTenantConfig(), pluginsConfigMapIndex, indexMaasTenantConfigByPluginsConfigMap); err != nil {
		return fmt.Errorf("index MaasTenantConfigs by plugins ConfigMap name: %w", err)
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(NewMaasTenantConfig(), builder.WithPredicates(preds["maastenantconfig"])).
		Watches(
			NewAITenant(),
			handler.EnqueueRequestsFromMapFunc(r.enqueueMaasTenantConfigForAITenant),
			builder.WithPredicates(preds["aitenant"]),
		).
		Watches(&v1alpha1.ExternalModel{}, handler.EnqueueRequestsFromMapFunc(r.maasTenantConfigForNamespace),
			builder.WithPredicates(preds["externalmodel"])).
		Watches(&v1alpha1.ExternalProvider{}, handler.EnqueueRequestsFromMapFunc(r.maasTenantConfigForNamespace),
			builder.WithPredicates(preds["externalprovider"])).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.maasTenantConfigForNamespace),
			builder.WithPredicates(tenantSecretPredicate())).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.maasTenantConfigForRoutingOverlay)).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.maasTenantConfigForPluginsConfigMap),
			builder.WithPredicates(pluginsConfigMapPredicate())).
		Watches(&aigatewayv1alpha1.AIGuardrail{},
			handler.EnqueueRequestsFromMapFunc(r.maasTenantConfigForNamespace),
			builder.WithPredicates(nemoCalloutChanged())).
		Watches(newMaaSSubscription(), handler.EnqueueRequestsFromMapFunc(r.maasTenantConfigForNamespace)).
		Watches(newMaaSModelRef(), handler.EnqueueRequestsFromMapFunc(r.enqueueMaasTenantConfigForModelRef)).
		// A Batch API route that appears, changes its rules, is accepted by or
		// detached from the tenant's Gateway, or is deleted changes the batch
		// exemption without any change to the tenant. So does a route with a
		// rule named like the Envoy route of a batch rule.
		Watches(newHTTPRoute(), handler.EnqueueRequestsFromMapFunc(r.maasTenantConfigsForBatchRoute),
			builder.WithPredicates(batchRouteChanged())).
		Complete(r)
}

func (r *Reconciler) maasTenantConfigForRoutingOverlay(ctx context.Context, obj client.Object) []reconcile.Request {
	if obj.GetName() != praxisOverlayName {
		return nil
	}
	return r.maasTenantConfigForNamespace(ctx, obj)
}

// ippShapedConfigMap reports whether obj is a ConfigMap holding legacy IPP
// plugin configuration.
func ippShapedConfigMap(obj client.Object) bool {
	cm, ok := obj.(*corev1.ConfigMap)
	return ok && isIPPPluginsConfigMapData(cm.Data)
}

// pluginsConfigMapIndex indexes MaasTenantConfigs by the name of the plugins
// ConfigMap their tenant renders. The name is indexed rather than parsed back
// into a tenant, because ResourceName hashes long tenant identifiers.
const pluginsConfigMapIndex = "tenant.pluginsConfigMapName"

func indexMaasTenantConfigByPluginsConfigMap(obj client.Object) []string {
	return []string{PayloadProcessingPluginsConfigMapForTenant(IdentifierFor(obj))}
}

// maasTenantConfigForPluginsConfigMap maps a payload-processing plugins
// ConfigMap back to its tenant's MaasTenantConfig. Only a live Praxis tenant
// whose gateway namespace holds the ConfigMap is enqueued: a tenant being torn
// down deletes the ConfigMap itself, a tenant on legacy IPP has no migration
// gate to wake, and the same name elsewhere is not this tenant's. A tenant
// whose owner cannot be resolved from the cache is still enqueued; its
// reconcile resolves the owner itself.
func (r *Reconciler) maasTenantConfigForPluginsConfigMap(ctx context.Context, obj client.Object) []reconcile.Request {
	if !isReleasedPluginConfigMap(obj) {
		return nil
	}
	configs := &unstructured.UnstructuredList{}
	configs.SetGroupVersionKind(MaasTenantConfigGVK.GroupVersion().WithKind(MaasTenantConfigGVK.Kind + "List"))
	if err := r.Client.List(ctx, configs, client.MatchingFields{pluginsConfigMapIndex: obj.GetName()}); err != nil {
		r.Log.Error(err, "list MaasTenantConfigs for the plugins ConfigMap watch; tenants were not enqueued",
			"namespace", obj.GetNamespace(), "name", obj.GetName())
		return nil
	}
	var requests []reconcile.Request
	for i := range configs.Items {
		mtc := &configs.Items[i]
		if !mtc.GetDeletionTimestamp().IsZero() || !UsesPraxis(mtc) {
			continue
		}
		if gatewayNamespace, ok := r.tenantGatewayNamespace(ctx, mtc); ok && gatewayNamespace != obj.GetNamespace() {
			continue
		}
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(mtc)})
	}
	return requests
}

// tenantGatewayNamespace reads the gateway namespace mtc's owning AITenant
// publishes, from the cache; false when it cannot be resolved.
func (r *Reconciler) tenantGatewayNamespace(ctx context.Context, mtc *unstructured.Unstructured) (string, bool) {
	name, namespace, ok := OwningAITenantRef(mtc)
	if !ok {
		return "", false
	}
	aitenant := NewAITenant()
	if err := r.Client.Get(ctx, client.ObjectKey{Name: name, Namespace: namespace}, aitenant); err != nil {
		return "", false
	}
	_, gatewayNamespace, ok := GatewayRef(aitenant)
	return gatewayNamespace, ok
}

func (r *Reconciler) maasTenantConfigForNamespace(_ context.Context, obj client.Object) []reconcile.Request {
	if obj.GetNamespace() == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{
		Namespace: obj.GetNamespace(),
		Name:      MaasTenantConfigInstanceName,
	}}}
}

// enqueueMaasTenantConfigForModelRef picks the tenant to update when a model ref changes.
// A model ref in the tenant namespace updates that tenant. One stored with the model
// updates each tenant whose subscription points at it, not a tenant config in the model namespace.
func (r *Reconciler) enqueueMaasTenantConfigForModelRef(ctx context.Context, obj client.Object) []reconcile.Request {
	namespaces, err := ModelRefTenants(ctx, r.Client, obj)
	if err != nil {
		r.Log.Error(err, "resolve tenants for MaaSModelRef watch; subscribing tenants were not enqueued")
	}
	requests := make([]reconcile.Request, 0, len(namespaces))
	for _, namespace := range namespaces {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: namespace,
			Name:      MaasTenantConfigInstanceName,
		}})
	}
	return requests
}

// enqueueMaasTenantConfigForAITenant updates the tenant named by status.tenantNamespace.
// The AI Tenant object itself can live in a different namespace.
func (r *Reconciler) enqueueMaasTenantConfigForAITenant(_ context.Context, obj client.Object) []reconcile.Request {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	namespace, ok := ConfigNamespace(u)
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{
		Namespace: namespace,
		Name:      MaasTenantConfigInstanceName,
	}}}
}

// Reconcile implements the logic documented on Reconciler.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := r.Log.WithValues("maastenantconfig", req.NamespacedName)

	mtc := NewMaasTenantConfig()
	if err := r.Client.Get(ctx, req.NamespacedName, mtc); err != nil {
		if apierrors.IsNotFound(err) {
			// Already fully gone: our finalizer (if we ever added one)
			// must have already been cleared, or we never added one.
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("get MaasTenantConfig %s: %w", req.NamespacedName, err)
	}

	tenantID := IdentifierFor(mtc)

	if !mtc.GetDeletionTimestamp().IsZero() {
		return r.reconcileDelete(ctx, log, mtc, tenantID)
	}

	if !UsesPraxis(mtc) {
		return r.reconcileNotPraxis(ctx, log, mtc, tenantID)
	}

	return r.reconcilePraxis(ctx, log, mtc, tenantID)
}

// resolveOwnedAITenant Gets the AITenant named by OwningAITenantRef and
// verifies status.tenantNamespace owns mtc. It does not require phase Active:
// cleanup/delete must still use status.gatewayRef while the AITenant is
// Terminating (otherwise PraxisCleanupFinalizer blocks MTC deletion until
// DeletionTimeout). A nil aitenant with a nil error means annotations aren't
// populated yet or the AITenant is gone — a normal transient state.
func (r *Reconciler) resolveOwnedAITenant(ctx context.Context, mtc *unstructured.Unstructured) (aitenant *unstructured.Unstructured, err error) {
	name, namespace, ok := OwningAITenantRef(mtc)
	if !ok {
		return nil, nil
	}
	aitenant = NewAITenant()
	if err := r.Client.Get(ctx, client.ObjectKey{Name: name, Namespace: namespace}, aitenant); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get owning AITenant %s/%s: %w", namespace, name, err)
	}
	ownedNS, ownedOK := ConfigNamespace(aitenant)
	if !ownedOK || ownedNS != mtc.GetNamespace() {
		return nil, fmt.Errorf(
			"AITenant %s/%s status.tenantNamespace %q does not own MaasTenantConfig in %q; refusing spoofed owning-AITenant annotations",
			namespace, name, ownedNS, mtc.GetNamespace())
	}
	return aitenant, nil
}

// resolveOwningAITenant is resolveOwnedAITenant plus a readiness bool for
// the praxis apply path. ready follows DeployReady: current Ready
// observedGeneration and not Failed. maas writes status.gatewayRef before the
// exclusive gateway claim, so gatewayRef alone is not enough.
func (r *Reconciler) resolveOwningAITenant(ctx context.Context, mtc *unstructured.Unstructured) (aitenant *unstructured.Unstructured, ready bool, err error) {
	aitenant, err = r.resolveOwnedAITenant(ctx, mtc)
	if err != nil || aitenant == nil {
		return aitenant, false, err
	}
	return aitenant, DeployReady(aitenant), nil
}

// gatewayExists verifies the Gateway API object named by status.gatewayRef
// is present.
func (r *Reconciler) gatewayExists(ctx context.Context, namespace, name string) error {
	gw := &unstructured.Unstructured{}
	gw.SetGroupVersionKind(gvkGateway)
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, gw); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("gateway %s/%s not found: the specified Gateway must exist before applying praxis-extproc", namespace, name)
		}
		return fmt.Errorf("failed to look up gateway %s/%s: %w", namespace, name, err)
	}
	return nil
}

// aiTenantStillValidForApply re-reads the owning AITenant live (via APIReader,
// not the informer cache) immediately before the praxis-extproc apply and
// reports whether it is still the exact object, in the exact state, that this
// reconcile resolved and rendered against. It is the TOCTOU (Time-of-Check to
// Time-of-Use) fence for the apply path (RHAI-2514): between the cached resolve
// and the write, the AITenant may have been deleted, recreated with a new UID,
// or re-homed to a different gateway. Any of those means the resources
// computed from the resolved copy would target the wrong tenant/gateway, so
// it must requeue.
//
// It returns false (transient ⇒ requeue, not an error) when, read live, the
// AITenant: is gone; has a different metadata.uid than wantUID; has a
// different metadata.generation than wantGeneration; no longer binds
// this MaasTenantConfig (status.tenantNamespace); no longer publishes the same
// status.gatewayRef this reconcile rendered against; or has a non-zero
// deletionTimestamp (delete already in flight). An empty wantUID disables the
// check, so a live object always carries a UID and only tests can opt out;
// a zero wantGeneration opts out of the generation check the same way.
// This guards the apply path only: delete/cleanup must run regardless of
// identity (see resolveOwnedAITenant).
func (r *Reconciler) aiTenantStillValidForApply(ctx context.Context, mtc *unstructured.Unstructured, wantUID types.UID, wantGeneration int64, wantGatewayName, wantGatewayNamespace string) (bool, error) {
	if wantUID == "" {
		return true, nil
	}
	name, namespace, ok := OwningAITenantRef(mtc)
	if !ok {
		return false, nil
	}
	aitenant := NewAITenant()
	// Read live from the API server, not the informer cache: a cache-backed
	// re-read can lag a delete+recreate or a spec update during a watch
	// disruption, defeating this fence. APIReader must be wired (see
	// Reconciler.APIReader); reads fail rather than silently degrade.
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: name, Namespace: namespace}, aitenant); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("re-read owning AITenant %s/%s: %w", namespace, name, err)
	}
	// Terminating: the owner's delete/cleanup is already in flight, so a fresh
	// apply would provision for a tenant on its way out. deletionTimestamp is the
	// signal — uid/bind/gatewayRef can all still pass while the object is
	// finalizing.
	if !aitenant.GetDeletionTimestamp().IsZero() {
		return false, nil
	}
	// Identity: the same object, not a delete+recreate that reused the name.
	if aitenant.GetUID() != wantUID {
		return false, nil
	}
	// The same spec. DeployReady below rejects a status that is behind the
	// spec, but it passes once maas re-stamps the condition at the newer
	// generation -- and by then the resolved copy this reconcile rendered
	// from is the stale one. spec.guardrails is read on that copy, so a
	// generation that moved means the check tree about to be written is not
	// the one the live spec asks for.
	if wantGeneration != 0 && aitenant.GetGeneration() != wantGeneration {
		return false, nil
	}
	// Ownership bind still holds live (anti-spoof): re-checked because the
	// resolve above read the possibly-stale cache.
	if ns, ok := ConfigNamespace(aitenant); !ok || ns != mtc.GetNamespace() {
		return false, nil
	}
	// The gateway we rendered against must still be the live one: a re-home
	// (new status.gatewayRef for the same object) must not be applied against
	// the old gateway.
	gwName, gwNamespace, gwReady := GatewayRef(aitenant)
	if !gwReady || gwName != wantGatewayName || gwNamespace != wantGatewayNamespace {
		return false, nil
	}
	// Re-check DeployReady live: a GatewayClaimFailed (or stale Ready stamp)
	// that landed after resolve must not proceed to apply.
	if !DeployReady(aitenant) {
		return false, nil
	}
	return true, nil
}

// preparePraxisOwnerForApply ensures cleanup protection and resolves a ready
// AITenant/Gateway before the Praxis resources are rendered or applied.
func (r *Reconciler) preparePraxisOwnerForApply(
	ctx context.Context,
	log logr.Logger,
	mtc *unstructured.Unstructured,
) (*unstructured.Unstructured, string, string, ctrl.Result, error) {
	if err := r.ensureFinalizer(ctx, mtc); err != nil {
		return nil, "", "", ctrl.Result{}, fmt.Errorf("ensure finalizer: %w", err)
	}

	aitenant, ready, err := r.resolveOwningAITenant(ctx, mtc)
	if err != nil {
		return nil, "", "", ctrl.Result{}, err
	}
	if !ready {
		log.Info("MaasTenantConfig opted into praxis but owning AITenant is not DeployReady yet (missing/Failed/stale Ready stamp); will retry")
		return nil, "", "", ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}

	gatewayName, gatewayNamespace, gwReady := GatewayRef(aitenant)
	if !gwReady {
		log.Info("owning AITenant status.gatewayRef is not populated; will retry")
		return nil, "", "", ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}
	if err := r.gatewayExists(ctx, gatewayNamespace, gatewayName); err != nil {
		log.Info("owning AITenant gatewayRef Gateway object is not ready; will retry", "error", err)
		return nil, "", "", ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}

	// Handshake: claim cleanup-complete → steady. Absent means wait (existing
	// tenants are assumed to still run legacy IPP until they signal
	// cleanup-complete). Status itself is the durable claim — no bundleExists gate.
	ready, err = EnsurePraxisMayDeploy(ctx, r.Client, mtc)
	if err != nil {
		return nil, "", "", ctrl.Result{}, fmt.Errorf("ensure praxis may deploy: %w", err)
	}
	if !ready {
		stage, err := r.prepareStandby(ctx, log, mtc, gatewayNamespace)
		if err != nil {
			return nil, "", "", ctrl.Result{}, err
		}
		if stage {
			// The legacy IPP serves and maas-controller asked for a standby
			// next to it; reconcilePraxis stages it.
			return aitenant, gatewayName, gatewayNamespace, ctrl.Result{}, nil
		}
		// Only MaasTenantConfig annotations end this wait (the handoff status,
		// including this pass's own claim, the handover request, and the
		// backend selection), and the MaasTenantConfig watch admits every
		// annotation change, so there is nothing to poll. A new input that is
		// not an annotation needs its own watch.
		log.Info("waiting for the payload-processing handoff before applying praxis-extproc",
			"status", PayloadProcessingStatus(mtc))
		return nil, "", "", ctrl.Result{}, nil
	}
	return aitenant, gatewayName, gatewayNamespace, ctrl.Result{}, nil
}

// reconcilePraxis is the steady-state path for a tenant that currently
// opts into praxis: ensure the cleanup finalizer is present (before doing
// anything else, so even a partially-applied tenant is guaranteed a
// cleanup pass later), wait for readiness, then render/apply.
func (r *Reconciler) reconcilePraxis(ctx context.Context, log logr.Logger, mtc *unstructured.Unstructured, tenantID string) (ctrl.Result, error) {
	aitenant, gatewayName, gatewayNamespace, result, err := r.preparePraxisOwnerForApply(ctx, log, mtc)
	if err != nil || aitenant == nil {
		return result, err
	}
	// Outside a handover from the legacy IPP the plan is phaseServe under the
	// tenant's own names, which is everything below as it always ran.
	plan := planPraxis(mtc, tenantID)
	namingID := plan.namingID

	// The maas-api HTTPRoute lives in the tenant's infrastructure namespace,
	// and the EnvoyFilter's route-name matches must be qualified with it
	// (Istio names Gateway API route rules
	// "<namespace>.<HTTPRoute-name>.<rule-index>"). maas-controller normally
	// publishes it on the MaasTenantConfig status before it waits on this
	// controller's EnvoyFilter. If it is not set (an upgrade path where the
	// status is not republished promptly, for example), the praxis dataplane
	// must still be rendered and applied: the bypass patches silently no-op
	// with unqualified names, and the requeue below re-applies the filter
	// with qualified names once the status appears.
	infraNamespace, _, _ := unstructured.NestedString(mtc.Object, "status", "infraNamespace")
	missingInfraNamespace := infraNamespace == ""
	if missingInfraNamespace {
		log.Info("MaasTenantConfig status.infraNamespace is not set; applying the praxis dataplane with unqualified maas-api bypass names; will re-apply once it is published")
	}

	rendered, err := render.Build(r.ManifestPath)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("render: %w", err)
	}

	resources := render.PostRender(rendered, render.Params{
		Namespace:             gatewayNamespace,
		GatewayName:           gatewayName,
		Image:                 r.Image,
		MaaSAPIRouteName:      ResourceName(r.MaaSAPIRouteNameBase, tenantID),
		MaaSAPIRouteNamespace: infraNamespace,
	})

	resources, err = Rename(resources, namingID, gatewayNamespace)
	if err != nil {
		// Not retryable until the tenant's name changes: don't requeue, or
		// every resync would fail identically for the same reason. A future
		// change re-triggers reconciliation via the watch.
		log.Error(err, "cannot render praxis-extproc resources for this tenant name; will not retry until the tenant changes")
		return ctrl.Result{}, nil
	}
	apiTranslation, err := APITranslationEnabled(mtc)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("read authoritative MaaS apiTranslation setting: %w", err)
	}
	extProcMaxBodyBytes := resolveExtProcMaxBodyBytes(mtc, log)
	extProcResponseBodyMode := constrainExtProcResponseBodyMode(
		resolveExtProcResponseBodyMode(mtc, log), apiTranslation, false, log)
	if err := configureSharedExtProc(resources, namingID, gatewayNamespace, apiTranslation, extProcMaxBodyBytes, extProcResponseBodyMode); err != nil {
		return ctrl.Result{}, fmt.Errorf("configure shared ExtProc: %w", err)
	}
	tenantNamespace := mtc.GetNamespace()
	runtimeCandidates, serving, overlayReady, err := r.externalModelServing(
		ctx, log, plan, tenantID, tenantNamespace, gatewayName, gatewayNamespace, apiTranslation)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !overlayReady {
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}

	resources, err = SplitPostAuthResources(resources, namingID, gatewayNamespace, tenantNamespace)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("split ExternalModel ExtProc resources: %w", err)
	}
	if serving {
		if err := configureExternalModelExtProc(resources, namingID, tenantNamespace, runtimeCandidates, apiTranslation, extProcMaxBodyBytes); err != nil {
			return ctrl.Result{}, fmt.Errorf("configure ExternalModel ExtProc: %w", err)
		}
	} else {
		resources = RemoveExternalModelResources(resources, namingID)
	}
	extProcMaxRequests := resolveExtProcMaxRequests(mtc, log)
	if err := configureExtProcConcurrency(resources, extProcMaxRequests); err != nil {
		return ctrl.Result{}, fmt.Errorf("configure ExtProc concurrency: %w", err)
	}
	if err := configureExtProcBodyLimits(resources, extProcMaxBodyBytes); err != nil {
		return ctrl.Result{}, err
	}
	resources = omitNetworkPolicies(resources, r.SkipNetworkPolicy, log, gatewayNamespace)
	scaling := resolveIPPScaling(mtc, log)
	if err := configureIPPScaling(log, &resources, namingID, gatewayNamespace, scaling); err != nil {
		return ctrl.Result{}, fmt.Errorf("configure IPP scaling: %w", err)
	}
	for i := range resources {
		labels := resources[i].GetLabels()
		if labels == nil {
			labels = make(map[string]string)
		}
		labels[managedByLabel] = render.FieldOwner
		resources[i].SetLabels(labels)
	}
	callouts, err := acceptedNemoCallouts(ctx, r.Client, tenantNamespace, apiTranslation)
	if errors.Is(err, errStaleBinding) {
		log.Info("guardrail status is behind its spec; keeping the checks already published", "error", err)
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}
	if err != nil && !softCalloutErr(err) {
		return ctrl.Result{}, err
	}
	if err != nil {
		log.Error(err, "guardrail catalog is incomplete; affected checks fail closed and the rest are published")
	}
	r.reportNemoOutsideInfra(ctx, log, tenantNamespace, infraNamespace, pinNemoCalloutsToInfra(callouts, infraNamespace))
	// Output-phase checks need a BUFFERED response body (Praxis StreamBuffer).
	// pinNemoCalloutsToInfra has already replaced out-of-infra Output checks
	// with closed request-only stand-ins, so only remaining response hooks
	// force BUFFERED over the STREAMED default / annotation. The default stays
	// STREAMED when no Output callouts remain.
	if constrained := constrainExtProcResponseBodyMode(
		extProcResponseBodyMode, false, calloutsNeedResponseBody(callouts), log,
	); constrained != extProcResponseBodyMode {
		extProcResponseBodyMode = constrained
		if err := configureSharedExtProcResponseMode(resources, namingID, extProcResponseBodyMode, apiTranslation); err != nil {
			return ctrl.Result{}, fmt.Errorf("configure shared ExtProc response mode: %w", err)
		}
	}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	bindNemoPodSelectors(ctx, reader, callouts)
	resources, err = configureNemoCallouts(resources, namingID, gatewayNamespace, tenantNamespace, callouts)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("compile NeMo callouts: %w", err)
	}
	// Drop optional kinds whose CRD is absent, and released plugins ConfigMaps
	// annotated opendatahub.io/managed=false (unless force migration must
	// overwrite an IPP leftover), before ownership / apply.
	resources, err = r.omitOptionalUnavailableResources(ctx, log, mtc, resources)
	if err != nil {
		return ctrl.Result{}, err
	}
	// The batch exemption is applied with the EnvoyFilters it overrides: a
	// standby next to the legacy IPP gets neither.
	batchBypass, err := r.batchBypass(ctx, log, tenantID, gatewayName, gatewayNamespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	if batchBypass != nil {
		resources = append(resources, *batchBypass)
	}
	plan.separateStandbyClusters(resources, mtc, tenantID, gatewayNamespace)
	resources, envoyFilters, takenOver := plan.holdBackEnvoyFilters(resources, tenantID)
	if err := r.waitForForeignOwnership(ctx, slices.Concat(resources, envoyFilters), takenOver); err != nil {
		log.Info("praxis-extproc resources are still owned by another controller; waiting for handoff", "error", err)
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}

	// RHOAIENG-98846: do not ForceOwnership-overwrite a leftover IPP plugins
	// ConfigMap unless the operator force-annotated the MaasTenantConfig.
	if err := r.ensurePluginsConfigMapMigrationAllowed(ctx, mtc, gatewayNamespace, namingID); err != nil {
		return r.pluginsMigrationGateResult(ctx, log, mtc, err)
	}

	// Re-validate the owning AITenant live, immediately before writing cluster
	// resources: the resolve above read the informer cache, which can lag a
	// delete+recreate (new UID), a re-home (new gatewayRef), or a spec bump
	// (generation ahead of status) during a watch disruption. Everything
	// rendered — gateway namespace, tenant identifier — was computed from the
	// resolved copy, so if the live object no longer matches on identity,
	// ownership, readiness, generation, or gateway, it must not be applied
	// (RHAI-2514 apply-path fence). Transient ⇒ requeue.
	if valid, err := r.aiTenantStillValidForApply(ctx, mtc, aitenant.GetUID(), aitenant.GetGeneration(), gatewayName, gatewayNamespace); err != nil {
		return ctrl.Result{}, err
	} else if !valid {
		log.Info("owning AITenant changed (uid, ownership, readiness, generation, or gatewayRef) before praxis-extproc apply; will re-resolve")
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}

	if err := render.Apply(ctx, r.Client, resources); err != nil {
		log.Error(err, "praxis-extproc apply failed for tenant; will retry")
		return ctrl.Result{}, fmt.Errorf("apply: %w", err)
	}
	if done, result, err := r.advanceHandover(ctx, log, mtc, plan, gatewayNamespace, envoyFilters); !done {
		return result, err
	}
	if err := r.cleanupOrphanedIPPHPAs(ctx, namingID, gatewayNamespace, scaling); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.pruneAfterApply(ctx, mtc, tenantID, gatewayNamespace, resources, batchBypass != nil); err != nil {
		return ctrl.Result{}, err
	}

	log.Info("praxis-extproc install applied",
		"tenantID", tenantID, "namespace", gatewayNamespace, "gatewayName", gatewayName)
	resync, err := r.finishStandbyDrain(ctx, log, mtc, tenantID, gatewayNamespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	if missingInfraNamespace {
		// The bypass route names were rendered unqualified; re-apply once the
		// MaasTenantConfig publishes its infrastructure namespace.
		resync = noLaterThan(resync, constants.NotReadyRequeueInterval)
	}
	return ctrl.Result{RequeueAfter: resync}, nil
}

// pruneAfterApply deletes what a serving tenant no longer needs once its
// resources are applied: SSA only upserts the current render set. resources is
// that set, and batchExempt reports that it holds a batch exemption.
func (r *Reconciler) pruneAfterApply(
	ctx context.Context,
	mtc *unstructured.Unstructured,
	tenantID, gatewayNamespace string,
	resources []unstructured.Unstructured,
	batchExempt bool,
) error {
	tenantNamespace := mtc.GetNamespace()
	if !batchExempt {
		// The Gateway's last Batch API route is gone, or was never there.
		if err := r.deleteResourceIfOwned(ctx, gvkEnvoyFilter, BatchExtProcBypassEnvoyFilterName(tenantID), gatewayNamespace); err != nil {
			return err
		}
	}
	if err := r.pruneNemoCallerRBACAfterApply(ctx, mtc, tenantNamespace, resources); err != nil {
		return err
	}

	// Drop any leftover tenant-scoped standalone Praxis hop from earlier
	// releases. ExtProc is the dataplane; ExternalModel routes backend to
	// provider ExternalName Services directly.
	if err := r.deleteStandalonePraxis(ctx, tenantID, tenantNamespace); err != nil {
		return err
	}
	// Drop leftover reader bindings from older installs. ExtProc must not hold
	// API grants; both the main and post-split binding names may still exist.
	if err := r.deleteResourceIfOwned(ctx, gvkClusterRoleBinding, PayloadProcessingReaderClusterRoleBindingNameForTenant(tenantID), ""); err != nil {
		return err
	}
	return r.deleteResourceIfOwned(ctx, gvkClusterRoleBinding, PayloadProcessingReaderClusterRoleBindingPostNameForTenant(tenantID), "")
}

// advanceHandover finishes the apply of a handover phase after the ExtProc of
// plan was applied. done reports that the gateway uses that ExtProc, as it
// does in every pass without a handover, and the pass goes on as a serving
// one; otherwise the caller returns result.
func (r *Reconciler) advanceHandover(
	ctx context.Context,
	log logr.Logger,
	mtc *unstructured.Unstructured,
	plan praxisPlan,
	gatewayNamespace string,
	envoyFilters []unstructured.Unstructured,
) (done bool, result ctrl.Result, err error) {
	if plan.phase == phaseServe {
		return true, ctrl.Result{}, nil
	}
	available, err := r.extProcAvailable(ctx, plan.namingID, gatewayNamespace)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	if !available {
		// Nothing this controller watches reports a Deployment becoming
		// available, so the wait polls. The gateway keeps its current backend.
		log.Info("praxis-extproc is not available yet; the gateway keeps its current payload-processing backend",
			"namingID", plan.namingID, "namespace", gatewayNamespace)
		return false, ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}
	if plan.phase == phaseStage {
		// maas-controller answers with the status, which starts the next pass.
		log.Info("praxis standby is available", "namespace", gatewayNamespace)
		if err := r.markPraxisStandby(ctx, mtc, PraxisStandbyReady); err != nil {
			return false, ctrl.Result{}, err
		}
		return false, ctrl.Result{RequeueAfter: r.ResyncInterval}, nil
	}
	if err := render.Apply(ctx, r.Client, envoyFilters); err != nil {
		log.Error(err, "praxis-extproc EnvoyFilter apply failed for tenant; will retry")
		return false, ctrl.Result{}, fmt.Errorf("apply EnvoyFilters: %w", err)
	}
	next := PraxisStandbyActive
	if plan.phase == phaseSettle {
		next = PraxisStandbyRetiring
	}
	log.Info("gateway moved to the available praxis-extproc", "namingID", plan.namingID, "standby", next)
	if err := r.markPraxisStandby(ctx, mtc, next); err != nil {
		return false, ctrl.Result{}, err
	}
	return true, ctrl.Result{}, nil
}

// pluginsMigrationGateResult maps an ensurePluginsConfigMapMigrationAllowed
// failure to the reconcile result. A failed read is returned for retry. A
// refusal waits: the force annotation arrives through the MaasTenantConfig
// watch, and a change to or removal of the leftover ConfigMap through the
// plugins ConfigMap watch, but only once the informer holds the version that
// refused. A ConfigMap the informer never saw, such as one created during a
// watch gap, produces no delete event even after a relist, so until the cache
// catches up the gate polls. Since nothing repeats a refusal once it waits on
// events, it is also reported as a Warning event on the MaasTenantConfig.
func (r *Reconciler) pluginsMigrationGateResult(ctx context.Context, log logr.Logger, mtc *unstructured.Unstructured, err error) (ctrl.Result, error) {
	refusal, ok := errors.AsType[*pluginsMigrationRefusedError](err)
	if !ok {
		return ctrl.Result{}, err
	}
	log.Info("waiting for plugins ConfigMap migration gate before applying praxis-extproc", "error", err)
	if r.Recorder != nil {
		r.Recorder.Eventf(mtc, nil, corev1.EventTypeWarning, reasonPluginsMigrationRefused, applyPraxisAction, "%s", err.Error())
	}
	cached := &corev1.ConfigMap{}
	err = r.Client.Get(ctx, refusal.key, cached)
	if apierrors.IsNotFound(err) {
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("read cached plugins ConfigMap %s: %w", refusal.key, err)
	}
	if cached.ResourceVersion != refusal.resourceVersion {
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}
	return ctrl.Result{}, nil
}

// omitNetworkPolicies drops controller-managed NetworkPolicies when the
// Reconciler is configured to leave network policy ownership elsewhere.
func omitNetworkPolicies(resources []unstructured.Unstructured, skip bool, log logr.Logger, namespace string) []unstructured.Unstructured {
	if !skip {
		return resources
	}
	filtered := make([]unstructured.Unstructured, 0, len(resources))
	for _, resource := range resources {
		if resource.GetKind() != "NetworkPolicy" {
			filtered = append(filtered, resource)
		}
	}
	log.Info("omitting controller-managed NetworkPolicy by explicit configuration", "namespace", namespace)
	return filtered
}

// optionalInstallGVKs are rendered with praxis-extproc but must not block
// ExtProc when their CRD is absent (e.g. prometheus-operator on kind/ODH).
// Required kinds like EnvoyFilter stay hard-fail so a broken Istio install
// cannot look like a successful apply.
var optionalInstallGVKs = map[schema.GroupVersionKind]struct{}{
	gvkServiceMonitor: {},
}

// omitOptionalUnavailableResources drops resources that must not reach
// ownership / apply:
//   - optional kinds whose API is not registered (missing CRD used to stall
//     every ExtProc install via waitForForeignOwnership)
//   - released plugins ConfigMaps annotated opendatahub.io/managed=false
//     (local filter edits must survive the periodic resync), except when
//     force-payload-processing-migration must overwrite an IPP leftover
func (r *Reconciler) omitOptionalUnavailableResources(ctx context.Context, log logr.Logger, mtc *unstructured.Unstructured, resources []unstructured.Unstructured) ([]unstructured.Unstructured, error) {
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	available := map[schema.GroupVersionKind]bool{}
	out := make([]unstructured.Unstructured, 0, len(resources))
	for i := range resources {
		desired := &resources[i]
		gvk := desired.GroupVersionKind()
		if _, optional := optionalInstallGVKs[gvk]; !optional {
			out = append(out, resources[i])
			continue
		}
		ok, known := available[gvk]
		if !known {
			probe := desired.DeepCopy()
			err := reader.Get(ctx, client.ObjectKeyFromObject(probe), probe)
			switch {
			case err == nil, apierrors.IsNotFound(err):
				ok = true
			case meta.IsNoMatchError(err):
				ok = false
				log.Info("omitting optional praxis-extproc resource; CRD not installed",
					"gvk", gvk.String(), "name", desired.GetName(), "namespace", desired.GetNamespace())
			default:
				return nil, fmt.Errorf("probe optional %s %s/%s: %w", gvk.Kind, desired.GetNamespace(), desired.GetName(), err)
			}
			available[gvk] = ok
		}
		if ok {
			out = append(out, resources[i])
		}
	}
	return r.omitUnmanagedReleasedPluginConfigMaps(ctx, log, reader, forcePayloadProcessingMigration(mtc), out)
}

// externalModelServing resolves what the tenant's ExternalModel ExtProc serves
// in this pass, and removes that ExtProc when it serves nothing. A false
// overlayReady with a nil error means the routing overlay is not ready yet.
//
// A standby next to the legacy IPP has no ExternalModel ExtProc: IPP serves
// the tenant's ExternalModels until the status is steady, and the
// ExternalModel reconciler publishes no routing overlay before that.
func (r *Reconciler) externalModelServing(
	ctx context.Context,
	log logr.Logger,
	plan praxisPlan,
	tenantID, tenantNamespace, gatewayName, gatewayNamespace string,
	apiTranslation bool,
) (candidates []envelope.Candidate, serving, overlayReady bool, err error) {
	if plan.phase == phaseStage {
		return nil, false, true, nil
	}
	candidates, serving, overlayReady, reason, err := r.resolvePraxisRuntimeCandidates(
		ctx, tenantNamespace, gatewayName, gatewayNamespace, apiTranslation)
	if err != nil {
		return nil, false, false, err
	}
	if !overlayReady {
		log.Info("routing overlay is not ready for ExternalModel ExtProc", "reason", reason, "namespace", tenantNamespace)
		return nil, false, false, nil
	}
	if !serving {
		if err := r.cleanupExternalModelResources(ctx, tenantID, gatewayNamespace, tenantNamespace); err != nil {
			return nil, false, false, fmt.Errorf("clean up ExternalModel ExtProc resources: %w", err)
		}
	}
	return candidates, serving, true, nil
}

func (r *Reconciler) resolvePraxisRuntimeCandidates(
	ctx context.Context,
	tenantNamespace, gatewayName, gatewayNamespace string,
	apiTranslation bool,
) ([]envelope.Candidate, bool, bool, string, error) {
	hasModels, err := r.hasActiveExternalModels(ctx, tenantNamespace, gatewayName, gatewayNamespace)
	if err != nil {
		return nil, false, false, "", err
	}
	attached, unreadableOverlay, err := r.attachedOverlayCandidates(ctx, tenantNamespace)
	if err != nil {
		return nil, false, false, "", err
	}
	homeCandidates, policyExcludedOnly, homeErr := r.runtimeCandidates(ctx, tenantNamespace, gatewayName, gatewayNamespace, apiTranslation)
	if homeErr != nil && !errors.Is(homeErr, resolver.ErrNoRoutes) {
		return nil, false, false, "", homeErr
	}
	// An unreadable overlay may still carry attachments: keep the processor
	// and let routingOverlayReady report it, as for the tenant's own models.
	serving := hasModels || len(homeCandidates) > 0 || len(attached) > 0 || unreadableOverlay
	if !serving {
		return nil, false, true, "", nil
	}

	if policyExcludedOnly && len(attached) == 0 && !unreadableOverlay {
		// The model controller has withdrawn every home route on purpose. Its
		// overlay may already be gone, so do not wait for it before applying
		// shared tenant configuration and cleanup.
		return nil, false, true, "", nil
	}

	_, requiredProviders, err := r.providersForTenant(ctx, tenantNamespace, gatewayName, gatewayNamespace, apiTranslation)
	if err != nil {
		return nil, false, false, "", err
	}
	ready, reason, err := r.routingOverlayReady(ctx, tenantNamespace, requiredProviders)
	if err != nil {
		return nil, false, false, "", fmt.Errorf("check routing overlay: %w", err)
	}
	if !ready {
		return nil, true, false, reason, nil
	}
	candidates, err := combineRuntimeCandidates(homeCandidates, attached, homeErr, policyExcludedOnly)
	if err != nil {
		return nil, false, false, "", err
	}
	return candidates, true, true, "", nil
}

// deleteStandalonePraxis removes controller-owned standalone Praxis resources
// left from releases that deployed a tenant-scoped praxis-ai hop.
func (r *Reconciler) deleteStandalonePraxis(ctx context.Context, tenantID, tenantNamespace string) error {
	for _, t := range []struct {
		gvk  schema.GroupVersionKind
		name string
	}{
		{gvkServiceAccount, ResourceName(praxisServiceAccount, tenantID)},
		{gvkConfigMap, ResourceName(praxisConfigMapName, tenantID)},
		{gvkService, ResourceName(praxisServiceName, tenantID)},
		{gvkDeployment, ResourceName(praxisDeploymentName, tenantID)},
	} {
		if err := r.deleteResourceIfOwned(ctx, t.gvk, t.name, tenantNamespace); err != nil {
			return err
		}
	}
	return nil
}

// ServedByTenantGateway reports whether the tenant serves a model from its
// own namespace: gatewayRefs omitted (tenant-local resolution) or naming the
// tenant's Gateway. An explicit binding never falls back to that Gateway.
func ServedByTenantGateway(model *v1alpha1.ExternalModel, gatewayName, gatewayNamespace string) bool {
	return len(model.Spec.GatewayRefs) == 0 ||
		slices.Contains(model.Spec.GatewayRefs, v1alpha1.NamespacedObjectReference{Name: gatewayName, Namespace: gatewayNamespace})
}

// ownExternalModels lists the models the tenant serves from its namespace.
func (r *Reconciler) ownExternalModels(ctx context.Context, namespace, gatewayName, gatewayNamespace string) ([]v1alpha1.ExternalModel, error) {
	var models v1alpha1.ExternalModelList
	if err := r.Client.List(ctx, &models, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list tenant ExternalModels: %w", err)
	}
	own := make([]v1alpha1.ExternalModel, 0, len(models.Items))
	for i := range models.Items {
		if ServedByTenantGateway(&models.Items[i], gatewayName, gatewayNamespace) {
			own = append(own, models.Items[i])
		}
	}
	return own, nil
}

func (r *Reconciler) hasActiveExternalModels(ctx context.Context, namespace, gatewayName, gatewayNamespace string) (bool, error) {
	models, err := r.ownExternalModels(ctx, namespace, gatewayName, gatewayNamespace)
	if err != nil {
		return false, err
	}
	for i := range models {
		if models[i].GetDeletionTimestamp().IsZero() {
			return true, nil
		}
	}
	return false, nil
}

func (r *Reconciler) cleanupExternalModelResources(ctx context.Context, tenantID, gatewayNamespace, tenantNamespace string) error {
	targets := []struct {
		gvk             schema.GroupVersionKind
		name, namespace string
	}{
		{gvkDeployment, PayloadProcessingExternalModelDeploymentName(tenantID), tenantNamespace},
		{gvkService, PayloadProcessingExternalModelServiceName(tenantID), tenantNamespace},
		{gvkConfigMap, PayloadProcessingExternalModelPluginsConfigMapForTenant(tenantID), tenantNamespace},
		{gvkServiceAccount, PayloadProcessingExternalModelServiceAccountName(tenantID), tenantNamespace},
		{gvkDestinationRule, PayloadProcessingExternalModelServiceName(tenantID), tenantNamespace},
		{gvkDestinationRule, PayloadProcessingExternalModelServiceName(tenantID), gatewayNamespace},
		{gvkEnvoyFilter, PayloadProcessingExternalModelFilterNameForTenant(tenantID), gatewayNamespace},
		{gvkEnvoyFilter, PayloadProcessingExternalModelEnvoyFilterName(tenantID), gatewayNamespace},
	}
	// The route filter also carries patches for attachments from other
	// namespaces, which can be written before this tenant observes them in
	// the published overlay. The ExternalModel reconciler owns that filter
	// while any attachment route targets this tenant.
	attachments := &unstructured.UnstructuredList{}
	attachments.SetGroupVersionKind(gvkHTTPRoute.GroupVersion().WithKind("HTTPRouteList"))
	if err := r.Client.List(ctx, attachments, client.MatchingLabels{LabelManagedBy: ManagedByAIGatewayController, LabelAttachmentTenant: tenantNamespace}); err != nil {
		return fmt.Errorf("list attachment HTTPRoutes for %s: %w", tenantNamespace, err)
	}
	for _, target := range targets {
		if len(attachments.Items) > 0 && target.gvk == gvkEnvoyFilter && target.name == PayloadProcessingExternalModelEnvoyFilterName(tenantID) {
			continue
		}
		if err := r.deleteResourceIfOwned(ctx, target.gvk, target.name, target.namespace); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reconciler) providersForTenant(ctx context.Context, namespace, gatewayName, gatewayNamespace string, apiTranslationEnabled bool) ([]v1alpha1.ExternalProvider, map[string]bool, error) {
	var providers v1alpha1.ExternalProviderList
	if err := r.Client.List(ctx, &providers, client.InNamespace(namespace)); err != nil {
		return nil, nil, fmt.Errorf("list tenant ExternalProviders: %w", err)
	}
	providerTypes := make(map[string]string, len(providers.Items))
	providerPtrs := make([]*v1alpha1.ExternalProvider, 0, len(providers.Items))
	for i := range providers.Items {
		providerTypes[providers.Items[i].Name] = providers.Items[i].Spec.Provider
		if providers.Items[i].DeletionTimestamp.IsZero() {
			providerPtrs = append(providerPtrs, &providers.Items[i])
		}
	}
	models, err := r.ownExternalModels(ctx, namespace, gatewayName, gatewayNamespace)
	if err != nil {
		return nil, nil, err
	}
	modelPtrs := make([]*v1alpha1.ExternalModel, 0, len(models))
	for i := range models {
		if models[i].DeletionTimestamp.IsZero() {
			modelPtrs = append(modelPtrs, &models[i])
		}
	}
	// The model controller publishes neither a model the resolver rejects for
	// its own provider references, nor a ref that needs disabled translation,
	// nor a provider whose name cannot name its transport, so the overlay never
	// contains their providers.
	rejected := map[string]bool{}
	if set, _ := resolver.ResolveWithAPITranslation(modelPtrs, providerPtrs, apiTranslationEnabled); set != nil {
		for _, model := range set.Models {
			rejected[model.ModelRef] = model.Rejected != nil
		}
	}
	referenced := map[string]bool{}
	required := map[string]bool{}
	for _, model := range modelPtrs {
		// The model controller also resolves the providers of other namespaces,
		// which this resolve does not: a rejection one of them causes is read
		// from the model's status.
		modelRejected := rejected[model.Namespace+"/"+model.Name] || reportedInvalidProviderRef(model, gatewayName, gatewayNamespace)
		for _, ref := range model.Spec.ExternalProviderRefs {
			name := ref.Ref.Name
			// A provider in another namespace is never a same-named local one.
			if name == "" || ref.Ref.Namespace != "" && ref.Ref.Namespace != namespace {
				continue
			}
			referenced[name] = true
			translationDisabled := !apiTranslationEnabled && resolver.APITranslationRequirement(model, ref, providerTypes[name]) != ""
			if (ref.Weight == nil || *ref.Weight > 0) && !translationDisabled && !modelRejected &&
				resolver.ValidateLocalProviderName(name) == nil {
				required[name] = true
			}
		}
	}
	result := make([]v1alpha1.ExternalProvider, 0, len(providers.Items))
	availableRequired := make(map[string]bool, len(required))
	for i := range providers.Items {
		if providers.Items[i].DeletionTimestamp.IsZero() && referenced[providers.Items[i].Name] {
			result = append(result, providers.Items[i])
			if required[providers.Items[i].Name] {
				availableRequired[providers.Items[i].Name] = true
			}
		}
	}
	// A stale reference to a deleted provider cannot appear in the serving
	// overlay. Do not let it prevent the remaining providers from loading.
	return result, availableRequired, nil
}

// reportedInvalidProviderRef reports a model whose current generation the
// model controller rejected for its own provider references at the tenant's
// Gateway: its result for that Gateway, otherwise its Ready condition.
func reportedInvalidProviderRef(model *v1alpha1.ExternalModel, gatewayName, gatewayNamespace string) bool {
	if model.Status.ObservedGeneration != model.Generation {
		return false
	}
	conditions := model.Status.Conditions
	gateway := v1alpha1.NamespacedObjectReference{Name: gatewayName, Namespace: gatewayNamespace}
	if i := slices.IndexFunc(model.Status.Gateways, func(g v1alpha1.ExternalModelGatewayStatus) bool {
		return g.NamespacedObjectReference == gateway
	}); i >= 0 {
		conditions = model.Status.Gateways[i].Conditions
	}
	ready := meta.FindStatusCondition(conditions, "Ready")
	return ready != nil && ready.Status == metav1.ConditionFalse && ready.Reason == resolver.ReasonInvalidProviderRef
}

func (r *Reconciler) runtimeCandidates(ctx context.Context, namespace, gatewayName, gatewayNamespace string, apiTranslationEnabled bool) ([]envelope.Candidate, bool, error) {
	models, err := r.ownExternalModels(ctx, namespace, gatewayName, gatewayNamespace)
	if err != nil {
		return nil, false, err
	}
	var providers v1alpha1.ExternalProviderList
	if err := r.Client.List(ctx, &providers, client.InNamespace(namespace)); err != nil {
		return nil, false, fmt.Errorf("list ExternalProviders for ExtProc runtime configuration: %w", err)
	}
	modelPtrs := make([]*v1alpha1.ExternalModel, 0, len(models))
	rejected, foreignOnly := false, false
	for i := range models {
		if !models[i].DeletionTimestamp.IsZero() {
			continue
		}
		// The model controller publishes nothing for a model it rejected,
		// also for providers of other namespaces, which only its status shows.
		if reportedInvalidProviderRef(&models[i], gatewayName, gatewayNamespace) {
			rejected = true
			continue
		}
		// Providers in other namespaces are loaded from the published overlay
		// (attachedOverlayCandidates), so a model referencing only those has
		// no local runtime candidates.
		if slices.ContainsFunc(models[i].Spec.ExternalProviderRefs, func(ref v1alpha1.ExternalProviderRef) bool {
			return ref.Ref.Namespace == "" || ref.Ref.Namespace == namespace
		}) {
			modelPtrs = append(modelPtrs, &models[i])
		} else {
			foreignOnly = true
		}
	}

	providerPtrs := make([]*v1alpha1.ExternalProvider, 0, len(providers.Items))
	for i := range providers.Items {
		if providers.Items[i].DeletionTimestamp.IsZero() {
			providerPtrs = append(providerPtrs, &providers.Items[i])
		}
	}
	runtimeSet, err := resolver.ResolveAllWithAPITranslation(modelPtrs, providerPtrs, apiTranslationEnabled)
	// With every model rejected, the model controller withdraws the overlay;
	// a model on other namespaces' providers alone may still be published.
	policyExcludedOnly := runtimeSet.ExcludedByPolicy() || (rejected && len(modelPtrs) == 0 && !foreignOnly)
	if err != nil && !errors.Is(err, resolver.ErrNoRoutes) {
		return nil, policyExcludedOnly, fmt.Errorf("resolve ExtProc runtime provider set: %w", err)
	}
	candidates, candidateErr := ExternalModelRuntimeCandidates(runtimeSet, apiTranslationEnabled)
	if candidateErr != nil {
		return nil, false, candidateErr
	}
	candidates, candidateErr = RetainHomeRuntimeCandidates(ctx, r.Client, namespace, candidates, apiTranslationEnabled)
	if candidateErr != nil {
		return nil, false, candidateErr
	}
	if errors.Is(err, resolver.ErrNoRoutes) && len(candidates) == 0 && len(modelPtrs) > 0 {
		return nil, policyExcludedOnly, fmt.Errorf("resolve ExtProc runtime provider set: %w", err)
	}
	return candidates, policyExcludedOnly, nil
}

// combineRuntimeCandidates allows an intentional policy exclusion to leave
// only attached candidates. Other ErrNoRoutes causes preserve the last
// applied runtime configuration by returning the error.
func combineRuntimeCandidates(home, attached []envelope.Candidate, homeErr error, policyExcludedOnly bool) ([]envelope.Candidate, error) {
	if errors.Is(homeErr, resolver.ErrNoRoutes) && policyExcludedOnly {
		home = nil
		homeErr = nil
	}
	if homeErr != nil {
		return nil, homeErr
	}
	return append(home, attached...), nil
}

// attachedOverlayCandidates returns the published overlay candidates that
// ExternalModels or ExternalProviders from other namespaces contribute to this
// tenant. They carry scoped stable IDs and reference credential Secrets in the
// tenant namespace, mostly copies.
// A candidate whose copy no longer exists is skipped: its attachment was
// removed and the entry is inert until the next overlay publish drops it,
// so mounting the missing Secret would only block the ExtProc rollout.
// Absence is confirmed against the API server, because the metadata cache can
// lag the copy written alongside the overlay that triggered this reconcile.
// The bool reports a controller-owned overlay that cannot be parsed.
func (r *Reconciler) attachedOverlayCandidates(ctx context.Context, namespace string) ([]envelope.Candidate, bool, error) {
	var configMap corev1.ConfigMap
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: praxisOverlayName}, &configMap); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get routing overlay %s/%s: %w", namespace, praxisOverlayName, err)
	}
	if configMap.GetLabels()[managedByLabel] != render.FieldOwner {
		return nil, false, nil
	}
	var env envelope.Envelope
	if json.Unmarshal([]byte(configMap.Data[praxisOverlayDataKey]), &env) != nil {
		// routingOverlayReady reports the invalid overlay as not ready.
		return nil, true, nil //nolint:nilerr // readiness, not an error
	}
	var attached []envelope.Candidate
	for _, candidate := range env.Overlay.Candidates {
		if !envelope.IsScopedStableID(candidate.StableID) {
			continue
		}
		if candidate.Credential != nil {
			copySecret := &metav1.PartialObjectMetadata{}
			copySecret.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
			key := client.ObjectKey{Namespace: candidate.Credential.SecretRef.Namespace, Name: candidate.Credential.SecretRef.Name}
			if err := r.Client.Get(ctx, key, copySecret); err != nil {
				if !apierrors.IsNotFound(err) {
					return nil, false, fmt.Errorf("get credential copy %s: %w", key, err)
				}
				// The cache can lag the write that published this overlay
				// entry: the overlay ConfigMap event that triggered this
				// reconcile can arrive before the Secret informer observed
				// the copy written alongside it. Read the API server before
				// concluding the copy is gone — answering the lag as absence
				// silently drops the candidate from the rendered ExtProc
				// mount until the next event. Mirrors the live-read fallback
				// in the attachment reconciler's credentialCopyOwned.
				if r.APIReader == nil {
					continue
				}
				if err := r.APIReader.Get(ctx, key, copySecret); err != nil {
					if apierrors.IsNotFound(err) {
						continue
					}
					return nil, false, fmt.Errorf("live get credential copy %s: %w", key, err)
				}
			}
			// Credential.Header is json:"-" and is lost on the overlay round-trip;
			// restore it from the copy Secret stamped at attach time — but only from
			// a Secret marked as a credential copy, and only when the stamped value is
			// a header the controller qualifies. A header annotation on an untrusted
			// or unexpected Secret in the tenant namespace must never drive
			// credential_inject; an unrecognized value leaves the header unset
			// (bearer_token semantics), failing closed rather than injecting it.
			if copySecret.GetLabels()[LabelCredentialCopy] == "true" {
				if header := copySecret.GetAnnotations()[AnnotationCredentialHeader]; envelope.IsQualifiedAuthHeader(header) {
					candidate.Credential.Header = header
				}
			}
		}
		attached = append(attached, candidate)
	}
	return attached, false, nil
}

func (r *Reconciler) routingOverlayReady(ctx context.Context, namespace string, requiredProviders map[string]bool) (bool, string, error) {
	var configMap corev1.ConfigMap
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: praxisOverlayName}, &configMap); err != nil {
		if apierrors.IsNotFound(err) {
			return false, "routing overlay is absent", nil
		}
		return false, "", fmt.Errorf("get routing overlay %s/%s: %w", namespace, praxisOverlayName, err)
	}
	if configMap.GetLabels()[managedByLabel] != render.FieldOwner {
		return false, "routing overlay is not owned by ai-gateway-controller", nil
	}
	raw := configMap.Data[praxisOverlayDataKey]
	if raw == "" {
		return false, "routing overlay has no envelope data", nil
	}
	var env envelope.Envelope
	if err := json.Unmarshal([]byte(raw), &env); err != nil {
		return overlayNotReady("routing overlay is not valid JSON")
	}
	if env.SchemaVersion != envelope.SchemaVersion || env.Revision.Value == "" || env.ContentDigest.Value != env.Revision.Value || env.Scope.Namespace != namespace {
		return false, "routing overlay envelope metadata is invalid", nil
	}
	digest, err := envelope.ComputeDigestFromWire([]byte(raw))
	if err != nil || digest != env.Revision.Value {
		return overlayNotReady("routing overlay digest does not match its declared revision")
	}
	available := make(map[string]bool, len(env.Overlay.Candidates))
	for _, candidate := range env.Overlay.Candidates {
		available[candidate.Cluster] = true
	}
	for provider := range requiredProviders {
		if !available["provider-"+provider] {
			return false, fmt.Sprintf("routing overlay does not contain provider %s", provider), nil
		}
	}
	return true, "routing overlay is controller-owned and digest-valid", nil
}

func overlayNotReady(reason string) (bool, string, error) {
	return false, reason, nil
}

const managedByLabel = "app.kubernetes.io/managed-by"

// waitForForeignOwnership refuses to apply over an object another controller
// manages. takenOver names the one EnvoyFilter a handover replaces in place,
// and only while it is maas-controller's: render.Apply forces ownership, so
// any other owner of that name is refused like the rest. Empty exempts nothing.
func (r *Reconciler) waitForForeignOwnership(ctx context.Context, resources []unstructured.Unstructured, takenOver string) error {
	for i := range resources {
		desired := &resources[i]
		current := &unstructured.Unstructured{}
		current.SetGroupVersionKind(desired.GroupVersionKind())
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(desired), current); err != nil {
			// NotFound: nothing to hand off from. NoMatch: CRD absent (optional
			// kinds should already have been omitted; treat as absent anyway).
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				continue
			}
			return fmt.Errorf("inspect %s %s/%s: %w", desired.GetKind(), desired.GetNamespace(), desired.GetName(), err)
		}
		if isReleasedPluginConfigMap(desired) && isManagedFalse(current) {
			continue
		}
		owner := current.GetLabels()[managedByLabel]
		if owner == render.FieldOwner {
			continue
		}
		// A managed-by label that names anyone else outranks maas-controller's field
		// manager: managed fields say who applied a field, not who owns the object.
		if takenOver != "" && desired.GetKind() == gvkEnvoyFilter.Kind && desired.GetName() == takenOver &&
			(owner == "" || owner == maasControllerFieldOwner) && ownedByMaaSController(current) {
			continue
		}
		return fmt.Errorf("%s %s/%s is managed by %q", desired.GetKind(), desired.GetNamespace(), desired.GetName(), owner)
	}
	return nil
}

func isReleasedPluginConfigMap(obj client.Object) bool {
	name := obj.GetName()
	return name == PayloadProcessingPluginsConfigMapName || strings.HasPrefix(name, PayloadProcessingPluginsConfigMapName+"-")
}

// omitUnmanagedReleasedPluginConfigMaps drops a released plugins ConfigMap
// from the apply set when the live object carries
// opendatahub.io/managed=false. Removing the annotation restores the rendered
// content on the next reconcile. Missing ConfigMaps and other resources stay.
//
// Exception: when forceMigration is set and the live ConfigMap is still
// IPP-shaped, keep it in the apply set so
// AnnotationForcePayloadProcessingMigration can ForceOwnership-overwrite the
// leftover (RHOAIENG-98846). Without this, the migration gate would pass and
// Apply would silently skip the ConfigMap.
func (r *Reconciler) omitUnmanagedReleasedPluginConfigMaps(
	ctx context.Context,
	log logr.Logger,
	reader client.Reader,
	forceMigration bool,
	resources []unstructured.Unstructured,
) ([]unstructured.Unstructured, error) {
	kept := make([]unstructured.Unstructured, 0, len(resources))
	for i := range resources {
		desired := &resources[i]
		if !isReleasedPluginConfigMap(desired) {
			kept = append(kept, resources[i])
			continue
		}
		current := &unstructured.Unstructured{}
		current.SetGroupVersionKind(desired.GroupVersionKind())
		if err := reader.Get(ctx, client.ObjectKeyFromObject(desired), current); err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				kept = append(kept, resources[i])
				continue
			}
			return nil, fmt.Errorf("inspect %s %s/%s: %w", desired.GetKind(), desired.GetNamespace(), desired.GetName(), err)
		}
		if !isManagedFalse(current) {
			kept = append(kept, resources[i])
			continue
		}
		if forceMigration {
			data, _, err := unstructured.NestedStringMap(current.Object, "data")
			if err != nil {
				return nil, fmt.Errorf("read data for %s %s/%s: %w", desired.GetKind(), desired.GetNamespace(), desired.GetName(), err)
			}
			if isIPPPluginsConfigMapData(data) {
				log.Info("force-migrating managed=false IPP plugins ConfigMap",
					"namespace", desired.GetNamespace(), "name", desired.GetName(),
					"annotation", AnnotationForcePayloadProcessingMigration)
				kept = append(kept, resources[i])
				continue
			}
		}
		log.Info("leaving plugins ConfigMap untouched",
			"namespace", desired.GetNamespace(), "name", desired.GetName(), "annotation", AnnotationManaged)
	}
	return kept, nil
}

// reconcileNotPraxis handles a tenant that currently does not opt into
// praxis. If our finalizer is present, this tenant previously opted in and
// has since switched away (or dropped the annotation): clean up whatever
// was applied, signal maas-controller that it may now (re)deploy legacy IPP
// (see MarkPayloadProcessingCleanupComplete), then release the finalizer.
// A tenant that switched away before praxis took it over gets no signal: IPP
// never stopped serving it. Otherwise this tenant never used praxis and there
// is nothing to do.
func (r *Reconciler) reconcileNotPraxis(ctx context.Context, log logr.Logger, mtc *unstructured.Unstructured, tenantID string) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(mtc, PraxisCleanupFinalizer) {
		log.V(1).Info("MaasTenantConfig does not use the praxis payload processing backend; nothing to do")
		return ctrl.Result{}, nil
	}

	aitenant, err := r.resolveOwnedAITenant(ctx, mtc)
	if err != nil {
		return ctrl.Result{}, err
	}
	if aitenant == nil {
		log.Info("waiting for owning AITenant before praxis-extproc cleanup after switch-away")
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}
	_, gatewayNamespace, gwReady := GatewayRef(aitenant)
	if !gwReady {
		log.Info("waiting for status.gatewayRef before praxis-extproc cleanup after switch-away")
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}

	if err := r.cleanup(ctx, tenantID, gatewayNamespace, mtc.GetNamespace()); err != nil {
		log.Error(err, "praxis-extproc cleanup failed after switching away from praxis; will retry", "namespace", gatewayNamespace)
		return ctrl.Result{}, fmt.Errorf("cleanup: %w", err)
	}
	if tenantNamespace, ok := ConfigNamespace(aitenant); ok {
		if err := r.deleteStandalonePraxis(ctx, tenantID, tenantNamespace); err != nil {
			return ctrl.Result{}, fmt.Errorf("cleanup standalone praxis: %w", err)
		}
	}
	if PayloadProcessingStatus(mtc) == "" {
		// The legacy IPP still serves the tenant: praxis ran at most a standby
		// next to it. cleanup-complete would report a takeover that never
		// happened, and a switch back to praxis could claim it as
		// maas-controller's word that IPP is gone.
		if err := r.markPraxisStandby(ctx, mtc, ""); err != nil {
			return ctrl.Result{}, err
		}
	} else if err := MarkPayloadProcessingCleanupComplete(ctx, r.Client, mtc); err != nil {
		return ctrl.Result{}, fmt.Errorf("mark payload-processing cleanup complete: %w", err)
	}
	log.Info("praxis-extproc resources cleaned up after switching away from praxis", "tenantID", tenantID, "namespace", gatewayNamespace)

	if err := r.removeFinalizer(ctx, mtc); err != nil {
		return ctrl.Result{}, fmt.Errorf("remove finalizer: %w", err)
	}
	return ctrl.Result{}, nil
}

// reconcileDelete handles a tenant whose MaasTenantConfig is being deleted.
func (r *Reconciler) reconcileDelete(ctx context.Context, log logr.Logger, mtc *unstructured.Unstructured, tenantID string) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(mtc, PraxisCleanupFinalizer) {
		// We never opted this tenant in (or already finished cleanup):
		// nothing for us to do, and no finalizer of ours blocking deletion.
		return ctrl.Result{}, nil
	}

	if r.DeletionTimeout > 0 && time.Since(mtc.GetDeletionTimestamp().Time) >= r.DeletionTimeout {
		log.Error(nil, "praxis-extproc cleanup exceeded deletion timeout; force-removing finalizer without confirming cleanup succeeded",
			"tenantID", tenantID, "timeout", r.DeletionTimeout)
		return ctrl.Result{}, r.removeFinalizer(ctx, mtc)
	}

	aitenant, err := r.resolveOwnedAITenant(ctx, mtc)
	if err != nil {
		return ctrl.Result{}, err
	}
	if aitenant == nil {
		log.Info("MaasTenantConfig deleting but owning AITenant is not resolvable yet; will retry cleanup")
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}

	_, gatewayNamespace, gwReady := GatewayRef(aitenant)
	if !gwReady {
		log.Info("MaasTenantConfig deleting but status.gatewayRef is not populated; will retry cleanup")
		return ctrl.Result{RequeueAfter: constants.NotReadyRequeueInterval}, nil
	}

	if err := r.cleanup(ctx, tenantID, gatewayNamespace, mtc.GetNamespace()); err != nil {
		log.Error(err, "praxis-extproc cleanup failed for deleted tenant; will retry", "namespace", gatewayNamespace)
		return ctrl.Result{}, fmt.Errorf("cleanup: %w", err)
	}
	if tenantNamespace, ok := ConfigNamespace(aitenant); ok {
		if err := r.deleteStandalonePraxis(ctx, tenantID, tenantNamespace); err != nil {
			return ctrl.Result{}, fmt.Errorf("cleanup standalone praxis: %w", err)
		}
	}

	log.Info("praxis-extproc resources cleaned up for deleted tenant", "tenantID", tenantID, "namespace", gatewayNamespace)
	return ctrl.Result{}, r.removeFinalizer(ctx, mtc)
}

// ensureFinalizer adds PraxisCleanupFinalizer if not already present.
func (r *Reconciler) ensureFinalizer(ctx context.Context, mtc *unstructured.Unstructured) error {
	if controllerutil.ContainsFinalizer(mtc, PraxisCleanupFinalizer) {
		return nil
	}
	base := mtc.DeepCopy()
	controllerutil.AddFinalizer(mtc, PraxisCleanupFinalizer)
	if err := r.Client.Patch(ctx, mtc, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	return nil
}

// removeFinalizer removes PraxisCleanupFinalizer if present.
func (r *Reconciler) removeFinalizer(ctx context.Context, mtc *unstructured.Unstructured) error {
	if !controllerutil.ContainsFinalizer(mtc, PraxisCleanupFinalizer) {
		return nil
	}
	base := mtc.DeepCopy()
	controllerutil.RemoveFinalizer(mtc, PraxisCleanupFinalizer)
	if err := r.Client.Patch(ctx, mtc, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	return nil
}

// cleanup deletes (ignoring not-found) every resource this controller
// would have applied for tenantID in namespace, mirroring
// tenantreconcile.cleanupTenantResources / cleanupPayloadProcessingHPA in
// maas-controller: SSA only ever upserts the current render set, it never
// deletes what falls out of it. Leftover payload-processing-reader
// ClusterRoleBindings from older installs are deleted per tenant; the
// shared ClusterRole itself is left for the platform owner to remove
// once no other consumer (legacy IPP) still references it.
func (r *Reconciler) cleanup(ctx context.Context, tenantID, gatewayNamespace, tenantNamespace string) error {
	for _, t := range cleanupTargets(tenantID, gatewayNamespace, tenantNamespace) {
		if err := r.deleteResourceIfOwned(ctx, t.gvk, t.name, t.namespace); err != nil {
			return err
		}
	}
	// A tenant in or after a handover from the legacy IPP may also have a standby.
	if err := r.deleteStandbyResources(ctx, tenantID, gatewayNamespace, tenantNamespace); err != nil {
		return err
	}
	if err := r.pruneNemoCallerRBAC(ctx, tenantNamespace, nil); err != nil {
		return err
	}
	r.nemoOutsideInfra.Delete(tenantNamespace)
	return r.cleanupAttachmentState(ctx, tenantNamespace)
}

// cleanupTarget is one object cleanup deletes when this controller owns it.
type cleanupTarget struct {
	gvk       schema.GroupVersionKind
	name      string
	namespace string
}

// cleanupTargets lists every object this controller may have applied for a
// tenant under tenantID, which is the tenant identifier or its StandbyID.
func cleanupTargets(tenantID, gatewayNamespace, tenantNamespace string) []cleanupTarget {
	return []cleanupTarget{
		{gvkDeployment, PayloadProcessingDeploymentName(tenantID), gatewayNamespace},
		{gvkDeployment, PayloadPreProcessingDeploymentName(tenantID), gatewayNamespace},
		{gvkDeployment, PayloadProcessingDeploymentName(tenantID), tenantNamespace},
		{gvkDeployment, PayloadProcessingExternalModelDeploymentName(tenantID), tenantNamespace},
		{gvkService, PayloadProcessingServiceName(tenantID), gatewayNamespace},
		{gvkService, PayloadPreProcessingServiceName(tenantID), gatewayNamespace},
		{gvkService, PayloadProcessingServiceName(tenantID), tenantNamespace},
		{gvkService, PayloadProcessingExternalModelServiceName(tenantID), tenantNamespace},
		{gvkConfigMap, PayloadProcessingPluginsConfigMapForTenant(tenantID), gatewayNamespace},
		{gvkConfigMap, PayloadProcessingPluginsConfigMapForTenant(tenantID), tenantNamespace},
		{gvkConfigMap, PayloadProcessingExternalModelPluginsConfigMapForTenant(tenantID), tenantNamespace},
		{gvkServiceAccount, PayloadProcessingServiceAccountName(tenantID), gatewayNamespace},
		{gvkServiceAccount, PayloadProcessingServiceAccountName(tenantID), tenantNamespace},
		{gvkServiceAccount, PayloadProcessingPostServiceAccountName(tenantID), gatewayNamespace},
		{gvkServiceAccount, PayloadProcessingPostServiceAccountName(tenantID), tenantNamespace},
		{gvkServiceAccount, PayloadProcessingExternalModelServiceAccountName(tenantID), tenantNamespace},
		{gvkNetworkPolicy, PayloadProcessingNetworkPolicyName(tenantID), gatewayNamespace},
		{gvkNetworkPolicy, PayloadProcessingNetworkPolicyName(tenantID), tenantNamespace},
		{gvkEnvoyFilter, PayloadProcessingEnvoyFilterName(tenantID), gatewayNamespace},
		{gvkEnvoyFilter, PayloadProcessingExternalModelFilterNameForTenant(tenantID), gatewayNamespace},
		{gvkEnvoyFilter, PayloadProcessingExternalModelEnvoyFilterName(tenantID), gatewayNamespace},
		{gvkEnvoyFilter, BatchExtProcBypassEnvoyFilterName(tenantID), gatewayNamespace},
		{gvkDestinationRule, PayloadProcessingServiceName(tenantID), gatewayNamespace},
		{gvkDestinationRule, PayloadPreProcessingServiceName(tenantID), gatewayNamespace},
		{gvkDestinationRule, PayloadProcessingServiceName(tenantID), tenantNamespace},
		{gvkDestinationRule, PayloadProcessingExternalModelServiceName(tenantID), gatewayNamespace},
		{gvkDestinationRule, PayloadProcessingExternalModelServiceName(tenantID), tenantNamespace},
		{gvkClusterRoleBinding, PayloadProcessingReaderClusterRoleBindingNameForTenant(tenantID), ""},
		{gvkClusterRoleBinding, PayloadProcessingReaderClusterRoleBindingPostNameForTenant(tenantID), ""},
		{gvkClusterRoleBinding, PayloadProcessingMetricsAuthClusterRoleBindingNameForTenant(tenantID), ""},
		{gvkService, PayloadProcessingMetricsServiceNameForTenant(tenantID), gatewayNamespace},
		{gvkServiceMonitor, PayloadProcessingMetricsMonitorNameForTenant(tenantID), gatewayNamespace},
		{gvkHPA, PayloadProcessingHPAName(tenantID), gatewayNamespace},
		{gvkHPA, PayloadPreProcessingHPAName(tenantID), gatewayNamespace},
	}
}

// cleanupAttachmentState removes what ExternalModels from other namespaces
// contributed to this tenant: credential copies in the tenant namespace and
// their Gateway-namespace DestinationRules. Their HTTPRoutes live in the model
// namespaces and stay owned by the ExternalModel reconciler.
func (r *Reconciler) cleanupAttachmentState(ctx context.Context, tenantNamespace string) error {
	copies := &metav1.PartialObjectMetadataList{}
	copies.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("SecretList"))
	if err := r.Client.List(ctx, copies, client.InNamespace(tenantNamespace),
		client.MatchingLabels{LabelManagedBy: ManagedByAIGatewayController, LabelCredentialCopy: "true"}); err != nil {
		return fmt.Errorf("list credential copies in %s: %w", tenantNamespace, err)
	}
	for i := range copies.Items {
		if err := client.IgnoreNotFound(r.deleteWithUIDPrecondition(ctx, &copies.Items[i])); err != nil {
			return fmt.Errorf("delete credential copy %s/%s: %w", tenantNamespace, copies.Items[i].GetName(), err)
		}
	}
	rules := &unstructured.UnstructuredList{}
	rules.SetGroupVersionKind(gvkDestinationRule.GroupVersion().WithKind("DestinationRuleList"))
	if err := r.Client.List(ctx, rules,
		client.MatchingLabels{LabelManagedBy: ManagedByAIGatewayController, LabelAttachmentTenant: tenantNamespace}); err != nil {
		return fmt.Errorf("list attachment DestinationRules for %s: %w", tenantNamespace, err)
	}
	for i := range rules.Items {
		if err := client.IgnoreNotFound(r.deleteWithUIDPrecondition(ctx, &rules.Items[i])); err != nil {
			return fmt.Errorf("delete attachment DestinationRule %s/%s: %w", rules.Items[i].GetNamespace(), rules.Items[i].GetName(), err)
		}
	}
	return nil
}

func (r *Reconciler) deleteResourceIfOwned(ctx context.Context, gvk schema.GroupVersionKind, name, namespace string) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	obj.SetName(name)
	obj.SetNamespace(namespace)
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		// NoMatch: optional CRD was never installed (or was removed); nothing to delete.
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("get %s %s/%s: %w", gvk.Kind, namespace, name, err)
	}
	if !shouldDeletePraxisResource(obj) {
		return nil
	}
	if err := client.IgnoreNotFound(r.deleteWithUIDPrecondition(ctx, obj)); err != nil {
		return fmt.Errorf("delete %s %s/%s: %w", gvk.Kind, namespace, name, err)
	}
	return nil
}

func (r *Reconciler) deleteWithUIDPrecondition(ctx context.Context, obj client.Object) error {
	uid := obj.GetUID()
	if uid == "" {
		return r.Client.Delete(ctx, obj)
	}
	return r.Client.Delete(ctx, obj, &client.DeleteOptions{
		Preconditions: metav1.NewUIDPreconditions(string(uid)),
	})
}
