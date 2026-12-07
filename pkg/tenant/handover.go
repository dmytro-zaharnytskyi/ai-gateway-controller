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
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The IPP to Praxis handover keeps the legacy IPP serving until this
// controller has moved the gateway to a Praxis ExtProc that is already
// running. AnnotationPayloadProcessingHandover and AnnotationPraxisStandby
// describe the protocol with maas-controller.

const (
	// defaultHandoverDrain and maxHandoverDrain mirror maas-controller's
	// bounds for AnnotationPayloadProcessingHandoverDrain.
	defaultHandoverDrain = 2 * time.Minute
	maxHandoverDrain     = 30 * time.Minute
)

// handoverNow is the handover clock; tests replace it.
var handoverNow = time.Now

// praxisPhase is what a praxis reconcile does with the rendered resources.
type praxisPhase int

const (
	// phaseServe applies everything in one pass, EnvoyFilters included, as a
	// tenant without a handover always has: it has no other backend to keep
	// serving from while the ExtProc starts.
	phaseServe praxisPhase = iota
	// phaseStage applies the standby ExtProc next to the legacy IPP:
	// no EnvoyFilters, and no ExternalModel resources, which IPP still serves.
	phaseStage
	// phaseTakeOver replaces the legacy EnvoyFilter with one that points at
	// the standby, once the standby is available.
	phaseTakeOver
	// phaseSettle moves the gateway from the standby to the ExtProc under the
	// tenant's own names, once that one is available.
	phaseSettle
)

// praxisPlan is how a praxis reconcile names and applies the tenant's ExtProc.
type praxisPlan struct {
	phase praxisPhase
	// namingID names the pre- and post-auth ExtProc: the tenant identifier, or
	// its StandbyID.
	namingID string
}

// PraxisStandby returns AnnotationPraxisStandby.
func PraxisStandby(mtc *unstructured.Unstructured) string {
	return mtc.GetAnnotations()[AnnotationPraxisStandby]
}

func handoverRequested(mtc *unstructured.Unstructured) bool {
	return mtc.GetAnnotations()[AnnotationPayloadProcessingHandover] == PayloadProcessingHandoverRequested
}

// planPraxis reads the handover state of a tenant that may apply praxis: its
// status is steady, or it is absent with a standby requested.
func planPraxis(mtc *unstructured.Unstructured, tenantID string) praxisPlan {
	standby := PraxisStandby(mtc)
	switch {
	case PayloadProcessingStatus(mtc) != PayloadProcessingStatusSteady:
		return praxisPlan{phase: phaseStage, namingID: StandbyID(tenantID)}
	case handoverRequested(mtc):
		// The legacy IPP holds the tenant's names until maas-controller sees the
		// takeover, whatever the marker says: a standby deleted for a request
		// that was withdrawn and made again is applied again here.
		return praxisPlan{phase: phaseTakeOver, namingID: StandbyID(tenantID)}
	case standby == "" || standby == PraxisStandbyRetiring:
		return praxisPlan{phase: phaseServe, namingID: tenantID}
	case mtc.GetAnnotations()[AnnotationPayloadProcessingHandover] != "":
		// The legacy IPP drains under the tenant's names.
		return praxisPlan{phase: phaseServe, namingID: StandbyID(tenantID)}
	default:
		return praxisPlan{phase: phaseSettle, namingID: tenantID}
	}
}

// holdBackEnvoyFilters takes the EnvoyFilters out of what a handover pass
// applies first: they wait for the ExtProc they point at, and a standby gets
// none, because the legacy filter keeps sending to IPP. takenOver names
// maas-controller's EnvoyFilter when this pass replaces it in place, the one
// object that is expected to be foreign. Without a handover everything is
// applied together.
func (p praxisPlan) holdBackEnvoyFilters(
	resources []unstructured.Unstructured,
	tenantID string,
) (first, envoyFilters []unstructured.Unstructured, takenOver string) {
	if p.phase == phaseServe {
		return resources, nil, ""
	}
	envoyFilters, first = splitEnvoyFilters(resources)
	if p.phase == phaseStage {
		envoyFilters = nil
	}
	if p.phase == phaseTakeOver {
		takenOver = PayloadProcessingEnvoyFilterName(tenantID)
	}
	return first, envoyFilters, takenOver
}

// standbyClusterSuffix sets a standby's ExtProc clusters in the shared
// EnvoyFilter apart from the tenant's own. Envoy resets every stream on a
// cluster whose definition changes, so the gateway must not move by sending
// a cluster elsewhere. Its filters name other clusters instead: connections
// already open keep the filters and clusters they had while the listener
// drains them, and the standby's clusters stay until the standby is deleted.
const standbyClusterSuffix = "-standby"

// sharedExtProcClusters maps the ExtProc clusters of the shared EnvoyFilter to
// the Services they send to under the identifier id.
func sharedExtProcClusters(id, gatewayNamespace string) map[string]string {
	return map[string]string{
		"payload-pre-processing-extproc": serviceFQDN(PayloadPreProcessingServiceName(id), gatewayNamespace),
		"payload-processing-extproc":     serviceFQDN(PayloadProcessingServiceName(id), gatewayNamespace),
	}
}

// separateStandbyClusters gives the standby's ExtProc clusters their own names
// in every EnvoyFilter that defines or calls them, the ExternalModel filters
// included, and keeps them next to the tenant's own clusters while a standby
// the gateway may have used still runs. A tenant with no standby keeps its
// EnvoyFilters as rendered.
func (p praxisPlan) separateStandbyClusters(resources []unstructured.Unstructured, mtc *unstructured.Unstructured, tenantID, gatewayNamespace string) {
	standby := p.namingID != tenantID
	// Any marker: one that a failed write left behind can still name a
	// standby the gateway moved to.
	if !standby && PraxisStandby(mtc) == "" {
		return
	}
	own := sharedExtProcClusters(tenantID, gatewayNamespace)
	standbyServices := sharedExtProcClusters(StandbyID(tenantID), gatewayNamespace)
	renames := make(map[string]string, len(own))
	for cluster := range own {
		renames[cluster] = cluster + standbyClusterSuffix
	}
	for i := range resources {
		filter := &resources[i]
		if filter.GetKind() != gvkEnvoyFilter.Kind {
			continue
		}
		spec, _ := filter.Object["spec"].(map[string]any)
		patches, _ := spec["configPatches"].([]any)
		if len(patches) == 0 {
			continue
		}
		if standby {
			spec["configPatches"] = renameStrings(patches, renames)
			continue
		}
		for _, raw := range patches {
			patch, _ := raw.(map[string]any)
			body, _ := patch["patch"].(map[string]any)
			value, _ := body["value"].(map[string]any)
			cluster, _ := value["name"].(string)
			service, shared := own[cluster]
			if patch["applyTo"] != "CLUSTER" || !shared {
				continue
			}
			patches = append(patches, renameStrings(patch, map[string]string{
				cluster: cluster + standbyClusterSuffix,
				service: standbyServices[cluster],
			}))
		}
		spec["configPatches"] = patches
	}
}

// renameStrings returns a deep copy of v, a JSON value, in which every string
// that renames has a key for is replaced by its value.
func renameStrings(v any, renames map[string]string) any {
	switch typed := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, value := range typed {
			out[key] = renameStrings(value, renames)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, value := range typed {
			out[i] = renameStrings(value, renames)
		}
		return out
	case string:
		if renamed, ok := renames[typed]; ok {
			return renamed
		}
	}
	return v
}

// setPraxisStandby sets AnnotationPraxisStandby on mtc, or removes it for an
// empty value. since is recorded for PraxisStandbyRetiring only.
func setPraxisStandby(mtc *unstructured.Unstructured, value string, since time.Time) {
	annotations := mtc.GetAnnotations()
	if annotations == nil {
		annotations = make(map[string]string)
	}
	delete(annotations, AnnotationPraxisStandbyTime)
	if value == "" {
		delete(annotations, AnnotationPraxisStandby)
	} else {
		annotations[AnnotationPraxisStandby] = value
		if value == PraxisStandbyRetiring {
			// To the nanosecond: a drain can be shorter than a second.
			annotations[AnnotationPraxisStandbyTime] = since.UTC().Format(time.RFC3339Nano)
		}
	}
	mtc.SetAnnotations(annotations)
}

// markPraxisStandby writes AnnotationPraxisStandby unless mtc already has value.
func (r *Reconciler) markPraxisStandby(ctx context.Context, mtc *unstructured.Unstructured, value string) error {
	if PraxisStandby(mtc) == value {
		return nil
	}
	base := mtc.DeepCopy()
	setPraxisStandby(mtc, value, handoverNow())
	if err := r.Client.Patch(ctx, mtc, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("set %s=%q: %w", AnnotationPraxisStandby, value, err)
	}
	return nil
}

// prepareStandby decides what an absent status means for a praxis tenant.
// stage reports that maas-controller asked for a standby next to the legacy
// IPP. A standby whose request was withdrawn is deleted: IPP stays, or
// maas-controller deletes it before praxis starts.
func (r *Reconciler) prepareStandby(ctx context.Context, log logr.Logger, mtc *unstructured.Unstructured, gatewayNamespace string) (stage bool, err error) {
	if PayloadProcessingStatus(mtc) != "" {
		return false, nil
	}
	if !handoverRequested(mtc) {
		if PraxisStandby(mtc) == "" {
			return false, nil
		}
		// Nothing of praxis serves this tenant, so no caller needs a NeMo grant.
		// The marker goes last: it is what brings a failed pass back here.
		if err := r.pruneNemoCallerRBAC(ctx, mtc.GetNamespace(), nil); err != nil {
			return false, err
		}
		return false, r.retireStandby(ctx, log, mtc, IdentifierFor(mtc), gatewayNamespace)
	}
	if PraxisStandby(mtc) != "" {
		return true, nil
	}
	// Answer before the first standby object exists, so maas-controller stops
	// counting towards its fallback and a failed pass still leaves the marker
	// cleanup looks for.
	return true, r.answerStandbyRequest(ctx, mtc)
}

// answerStandbyRequest writes PraxisStandbyStaging, which tells maas-controller
// that a standby is on its way. maas-controller deletes IPP first when no
// answer comes in time, and both controllers decide on what they last read.
// So each write names the version of the MaasTenantConfig it read: the one
// that lands second is refused, and its controller reads the other's decision
// before it tries again.
func (r *Reconciler) answerStandbyRequest(ctx context.Context, mtc *unstructured.Unstructured) error {
	base := mtc.DeepCopy()
	setPraxisStandby(mtc, PraxisStandbyStaging, handoverNow())
	if err := r.Client.Patch(ctx, mtc, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("answer the standby request with %s=%q: %w", AnnotationPraxisStandby, PraxisStandbyStaging, err)
	}
	return nil
}

// handoverDrain is how long a standby keeps running after the gateway left it,
// so that the requests it already took can finish. A value maas-controller
// rejects falls back to the default here too.
func handoverDrain(mtc *unstructured.Unstructured) time.Duration {
	drain, err := time.ParseDuration(mtc.GetAnnotations()[AnnotationPayloadProcessingHandoverDrain])
	if err != nil || drain < 0 || drain > maxHandoverDrain {
		return defaultHandoverDrain
	}
	return drain
}

// standbyRetiresIn is how long a retiring standby still has to drain. A
// standby with no readable start has drained.
func standbyRetiresIn(mtc *unstructured.Unstructured) time.Duration {
	since, err := time.Parse(time.RFC3339Nano, mtc.GetAnnotations()[AnnotationPraxisStandbyTime])
	if err != nil {
		return 0
	}
	return handoverDrain(mtc) - handoverNow().Sub(since)
}

// finishStandbyDrain deletes a retiring standby whose drain is over. It
// returns when to reconcile next: no later than the end of a drain that is
// still running.
func (r *Reconciler) finishStandbyDrain(ctx context.Context, log logr.Logger, mtc *unstructured.Unstructured, tenantID, gatewayNamespace string) (time.Duration, error) {
	if PraxisStandby(mtc) != PraxisStandbyRetiring {
		return r.ResyncInterval, nil
	}
	remaining := standbyRetiresIn(mtc)
	if remaining <= 0 {
		return r.ResyncInterval, r.retireStandby(ctx, log, mtc, tenantID, gatewayNamespace)
	}
	return noLaterThan(r.ResyncInterval, remaining), nil
}

// noLaterThan returns the requeue delay that comes first. A delay of zero or
// less asks for no requeue, so limit applies.
func noLaterThan(delay, limit time.Duration) time.Duration {
	if delay <= 0 || delay > limit {
		return limit
	}
	return delay
}

// pruneNemoCallerRBACAfterApply prunes the NeMo caller grants that resources
// no longer need. A retiring standby still finishes requests that call NeMo
// with its own ServiceAccount, so its grants stay until it is deleted.
func (r *Reconciler) pruneNemoCallerRBACAfterApply(ctx context.Context, mtc *unstructured.Unstructured, tenantNamespace string, resources []unstructured.Unstructured) error {
	if PraxisStandby(mtc) == PraxisStandbyRetiring {
		return nil
	}
	return r.pruneNemoCallerRBAC(ctx, tenantNamespace, resources)
}

// splitEnvoyFilters separates the EnvoyFilters from the resources they send
// traffic to.
func splitEnvoyFilters(resources []unstructured.Unstructured) (filters, rest []unstructured.Unstructured) {
	for i := range resources {
		if resources[i].GetKind() == gvkEnvoyFilter.Kind {
			filters = append(filters, resources[i])
		} else {
			rest = append(rest, resources[i])
		}
	}
	return filters, rest
}

// extProcAvailable reports whether the pre- and post-auth ExtProc Deployments
// named with id have rolled out their current spec, with no pod of an earlier
// one left, and have every replica available, so the gateway can send them
// ext_proc calls. It asks for the replicas the Deployment has now: an
// autoscaled Deployment starts with fewer than the load may need.
func (r *Reconciler) extProcAvailable(ctx context.Context, id, gatewayNamespace string) (bool, error) {
	for _, name := range []string{PayloadPreProcessingDeploymentName(id), PayloadProcessingDeploymentName(id)} {
		deployment := &unstructured.Unstructured{}
		deployment.SetGroupVersionKind(gvkDeployment)
		if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: gatewayNamespace, Name: name}, deployment); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, fmt.Errorf("get Deployment %s/%s: %w", gatewayNamespace, name, err)
		}
		desired, found, _ := unstructured.NestedInt64(deployment.Object, "spec", "replicas")
		if !found {
			desired = 1
		}
		observed, _, _ := unstructured.NestedInt64(deployment.Object, "status", "observedGeneration")
		updated, _, _ := unstructured.NestedInt64(deployment.Object, "status", "updatedReplicas")
		replicas, _, _ := unstructured.NestedInt64(deployment.Object, "status", "replicas")
		available, _, _ := unstructured.NestedInt64(deployment.Object, "status", "availableReplicas")
		if desired < 1 || observed < deployment.GetGeneration() || updated < desired || replicas > updated || available < desired {
			return false, nil
		}
	}
	return true, nil
}

// retireStandby deletes the tenant's standby and its marker: the gateway
// drained from it, or the handover that asked for it was withdrawn.
func (r *Reconciler) retireStandby(ctx context.Context, log logr.Logger, mtc *unstructured.Unstructured, tenantID, gatewayNamespace string) error {
	if err := r.deleteStandbyResources(ctx, tenantID, gatewayNamespace, mtc.GetNamespace()); err != nil {
		return fmt.Errorf("delete praxis standby: %w", err)
	}
	log.Info("praxis standby removed", "tenantID", tenantID, "namespace", gatewayNamespace)
	return r.markPraxisStandby(ctx, mtc, "")
}

// deleteStandbyResources deletes what the tenant has under its standby names
// and nothing it has under its own: the EnvoyFilters and the ExternalModel
// ExtProc are the same objects under either identifier.
func (r *Reconciler) deleteStandbyResources(ctx context.Context, tenantID, gatewayNamespace, tenantNamespace string) error {
	own := make(map[cleanupTarget]struct{})
	for _, target := range cleanupTargets(tenantID, gatewayNamespace, tenantNamespace) {
		own[target] = struct{}{}
	}
	for _, target := range cleanupTargets(StandbyID(tenantID), gatewayNamespace, tenantNamespace) {
		if _, shared := own[target]; shared {
			continue
		}
		if err := r.deleteResourceIfOwned(ctx, target.gvk, target.name, target.namespace); err != nil {
			return err
		}
	}
	return nil
}
