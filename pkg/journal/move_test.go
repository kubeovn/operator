package journal

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const moveTestUID = types.UID("installation-move-uid")

func moveTestMember(name, uid string, generation int64) *unstructured.Unstructured {
	member := model.Member()
	member.SetName(name)
	member.SetUID(types.UID(uid))
	member.SetGeneration(generation)
	member.Object["spec"] = map[string]any{
		"installationRef": map[string]any{"name": model.Name, "uid": string(moveTestUID)},
		"nodeName":        "node-a",
	}
	return member
}

func moveTestClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithStatusSubresource(model.Member()).WithObjects(objects...).Build()
}

func moveTestPass(c client.Client) *model.Pass {
	return &model.Pass{
		RenderInput: model.RenderInput{UID: moveTestUID, Namespace: "kube-ovn"},
		Client:      c,
		State:       model.NewState(moveTestUID),
		Members:     map[string]*unstructured.Unstructured{},
	}
}

func moveTestMove(slot, memberUID string, generation int64, stage string) map[string]any {
	return map[string]any{
		"slot":                slot,
		"targetAddress":       "fd00::9",
		"joinNorthboundIndex": int64(7),
		"large":               int64(9007199254740993),
		"retiredNorthboundSids": []string{
			"00000000-0000-4000-8000-000000000001",
		},
		"replacement": map[string]any{
			"memberUid":        memberUID,
			"sourceNode":       "node-a",
			"targetNode":       "node-b",
			"targetGeneration": generation,
			"stage":            stage,
			"northbound":       map[string]any{"phase": "Pending"},
			"southbound":       map[string]any{"phase": "Pending"},
		},
	}
}

func moveTestLiveMember(t *testing.T, c client.Client, name string) *unstructured.Unstructured {
	t.Helper()
	member := model.Member()
	if err := c.Get(context.Background(), client.ObjectKey{Name: name}, member); err != nil {
		t.Fatalf("read member %s: %v", name, err)
	}
	return member
}

func moveTestStatus(t *testing.T, member *unstructured.Unstructured) map[string]any {
	t.Helper()
	status, found, err := unstructured.NestedMap(member.Object, "status")
	if err != nil || !found {
		t.Fatalf("read member %s status: found=%v err=%v", member.GetName(), found, err)
	}
	return status
}

func moveTestCheckpoint(t *testing.T, status map[string]any) map[string]any {
	t.Helper()
	checkpoint, ok := status["replacementCheckpoint"].(map[string]any)
	if !ok {
		t.Fatalf("replacementCheckpoint missing from %#v", status)
	}
	return checkpoint
}

func moveTestEntry(t *testing.T, checkpoint map[string]any, field string) (string, map[string]any) {
	t.Helper()
	entry, ok := checkpoint[field].(map[string]any)
	if !ok {
		t.Fatalf("%s missing from checkpoint %#v", field, checkpoint)
	}
	digest, _ := entry["digest"].(string)
	move, _ := entry["move"].(map[string]any)
	return digest, move
}

func moveTestPutStatus(t *testing.T, c client.Client, name string, status map[string]any) {
	t.Helper()
	live := moveTestLiveMember(t, c, name)
	live.Object["status"] = status
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatalf("update member %s status: %v", name, err)
	}
}

func TestMoveCheckpointRoundTripPreservesInt64AndStatus(t *testing.T) {
	ctx := context.Background()
	member := moveTestMember(model.SlotName(0), "member-uid-0", 2)
	c := moveTestClient(t, member)
	moveTestPutStatus(t, c, model.SlotName(0), map[string]any{
		"phase":  "Replacing",
		"custom": "preserve-me",
	})
	p := moveTestPass(c)
	cached := moveTestLiveMember(t, c, model.SlotName(0))
	p.Members[model.SlotName(0)] = cached
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 2, "Preparing")

	ref, err := saveMoveCheckpoint(ctx, p, nil)
	if err != nil {
		t.Fatalf("saveMoveCheckpoint() error = %v", err)
	}
	if ref["name"] != model.SlotName(0) || ref["uid"] != "member-uid-0" || ref["digest"] == "" {
		t.Fatalf("reference = %#v", ref)
	}
	if p.Members[model.SlotName(0)] != cached {
		t.Fatal("pass member entry pointer was replaced")
	}
	if cached.GetResourceVersion() != moveTestLiveMember(t, c, model.SlotName(0)).GetResourceVersion() {
		t.Fatal("cached member was not synchronized with the update")
	}

	status := moveTestStatus(t, moveTestLiveMember(t, c, model.SlotName(0)))
	if status["phase"] != "Replacing" || status["custom"] != "preserve-me" {
		t.Fatalf("member status fields were lost: %#v", status)
	}
	checkpoint := moveTestCheckpoint(t, status)
	digest, stored := moveTestEntry(t, checkpoint, "current")
	if digest != ref["digest"] {
		t.Fatalf("checkpoint digest = %#v, reference = %#v", digest, ref)
	}
	if stored["joinNorthboundIndex"] != int64(7) {
		t.Fatalf("stored int64 = %#v (%T)", stored["joinNorthboundIndex"], stored["joinNorthboundIndex"])
	}
	if stored["large"] != int64(9007199254740993) {
		t.Fatalf("stored large int64 = %#v (%T)", stored["large"], stored["large"])
	}
	retired, ok := stored["retiredNorthboundSids"].([]any)
	if !ok || len(retired) != 1 || retired[0] != "00000000-0000-4000-8000-000000000001" {
		t.Fatalf("stored retired IDs = %#v", stored["retiredNorthboundSids"])
	}
	if _, hasPrevious := checkpoint["previous"]; hasPrevious {
		t.Fatalf("first checkpoint has previous: %#v", checkpoint)
	}

	restarted := moveTestPass(c)
	restarted.Members = nil
	loaded, err := loadMoveCheckpoint(ctx, restarted, map[string]any{
		"name": ref["name"], "uid": ref["uid"], "digest": ref["digest"],
	})
	if err != nil {
		t.Fatalf("loadMoveCheckpoint() error = %v", err)
	}
	if loaded["joinNorthboundIndex"] != int64(7) {
		t.Fatalf("loaded int64 = %#v (%T)", loaded["joinNorthboundIndex"], loaded["joinNorthboundIndex"])
	}
	if loaded["large"] != int64(9007199254740993) {
		t.Fatalf("loaded large int64 = %#v (%T)", loaded["large"], loaded["large"])
	}
	if !reflect.DeepEqual(loaded, stored) {
		t.Fatalf("loaded move = %#v, want %#v", loaded, stored)
	}
}

func TestMoveCheckpointStepAdvancePreservesReferencedPrevious(t *testing.T) {
	ctx := context.Background()
	member := moveTestMember(model.SlotName(0), "member-uid-0", 1)
	c := moveTestClient(t, member)
	p := moveTestPass(c)

	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "Preparing")
	ref1, err := saveMoveCheckpoint(ctx, p, nil)
	if err != nil {
		t.Fatalf("save first checkpoint: %v", err)
	}
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "StoppingSource")
	ref2, err := saveMoveCheckpoint(ctx, p, ref1)
	if err != nil {
		t.Fatalf("save second checkpoint: %v", err)
	}
	if ref2["digest"] == ref1["digest"] {
		t.Fatal("step advance did not change the digest")
	}
	checkpoint := moveTestCheckpoint(t, moveTestStatus(t, moveTestLiveMember(t, c, model.SlotName(0))))
	currentDigest, _ := moveTestEntry(t, checkpoint, "current")
	previousDigest, _ := moveTestEntry(t, checkpoint, "previous")
	if currentDigest != ref2["digest"] || previousDigest != ref1["digest"] {
		t.Fatalf("checkpoint current/previous = %s/%s, want %s/%s",
			currentDigest, previousDigest, ref2["digest"], ref1["digest"])
	}

	// Installation status may still reference the previous digest after a
	// failed cross-resource CAS. Loading it must return the matching version.
	loaded, err := loadMoveCheckpoint(ctx, moveTestPass(c), ref1)
	if err != nil {
		t.Fatalf("load previous referenced digest: %v", err)
	}
	if stage := loaded["replacement"].(map[string]any)["stage"]; stage != "Preparing" {
		t.Fatalf("previous move stage = %#v", stage)
	}
	loaded, err = loadMoveCheckpoint(ctx, moveTestPass(c), ref2)
	if err != nil {
		t.Fatalf("load current digest: %v", err)
	}
	if stage := loaded["replacement"].(map[string]any)["stage"]; stage != "StoppingSource" {
		t.Fatalf("current move stage = %#v", stage)
	}

	// Retrying the same digest is a no-op and preserves the prior entry.
	liveBefore := moveTestLiveMember(t, c, model.SlotName(0))
	ref2Again, err := saveMoveCheckpoint(ctx, p, ref1)
	if err != nil {
		t.Fatalf("retry save: %v", err)
	}
	if !reflect.DeepEqual(ref2Again, ref2) {
		t.Fatalf("retry reference = %#v, want %#v", ref2Again, ref2)
	}
	liveAfter := moveTestLiveMember(t, c, model.SlotName(0))
	if liveAfter.GetResourceVersion() != liveBefore.GetResourceVersion() {
		t.Fatal("same-digest retry rewrote the member status")
	}
	checkpoint = moveTestCheckpoint(t, moveTestStatus(t, liveAfter))
	if _, ok := checkpoint["previous"]; !ok {
		t.Fatalf("same-digest retry dropped previous: %#v", checkpoint)
	}

	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "RemovingOldMember")
	ref3, err := saveMoveCheckpoint(ctx, p, ref2)
	if err != nil {
		t.Fatalf("save third checkpoint: %v", err)
	}
	checkpoint = moveTestCheckpoint(t, moveTestStatus(t, moveTestLiveMember(t, c, model.SlotName(0))))
	currentDigest, _ = moveTestEntry(t, checkpoint, "current")
	previousDigest, _ = moveTestEntry(t, checkpoint, "previous")
	if currentDigest != ref3["digest"] || previousDigest != ref2["digest"] {
		t.Fatalf("advanced checkpoint current/previous = %s/%s", currentDigest, previousDigest)
	}
	if _, err := loadMoveCheckpoint(ctx, moveTestPass(c), ref1); err == nil {
		t.Fatal("dropped digest remained loadable")
	}
}

func TestMoveCheckpointEmptyMoveKeepsMemberCheckpoint(t *testing.T) {
	ctx := context.Background()
	member := moveTestMember(model.SlotName(0), "member-uid-0", 1)
	c := moveTestClient(t, member)
	p := moveTestPass(c)
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "Preparing")
	ref, err := saveMoveCheckpoint(ctx, p, nil)
	if err != nil {
		t.Fatalf("save checkpoint: %v", err)
	}
	p.State.Move = map[string]any{}
	next, err := saveMoveCheckpoint(ctx, p, ref)
	if err != nil || next != nil {
		t.Fatalf("empty move save = %#v, %v; want nil, nil", next, err)
	}
	if _, err := loadMoveCheckpoint(ctx, moveTestPass(c), ref); err != nil {
		t.Fatalf("old checkpoint was erased before Installation commit: %v", err)
	}
}

func TestMoveCheckpointNilReferenceIgnoresOrphan(t *testing.T) {
	ctx := context.Background()
	member := moveTestMember(model.SlotName(0), "member-uid-0", 1)
	c := moveTestClient(t, member)
	p := moveTestPass(c)
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "Preparing")
	orphan, err := saveMoveCheckpoint(ctx, p, nil)
	if err != nil {
		t.Fatalf("save orphan checkpoint: %v", err)
	}
	loaded, err := loadMoveCheckpoint(ctx, moveTestPass(c), nil)
	if err != nil || loaded == nil || len(loaded) != 0 {
		t.Fatalf("nil reference load = %#v, %v; want empty non-nil map", loaded, err)
	}
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "StoppingSource")
	ref, err := saveMoveCheckpoint(ctx, p, nil)
	if err != nil {
		t.Fatalf("replace orphan checkpoint: %v", err)
	}
	checkpoint := moveTestCheckpoint(t, moveTestStatus(t, moveTestLiveMember(t, c, model.SlotName(0))))
	if _, ok := checkpoint["previous"]; ok {
		t.Fatalf("orphan checkpoint became previous: %#v", checkpoint)
	}
	if _, err := loadMoveCheckpoint(ctx, moveTestPass(c), orphan); err == nil {
		t.Fatal("overwritten orphan digest remained loadable")
	}
	if _, err := loadMoveCheckpoint(ctx, moveTestPass(c), ref); err != nil {
		t.Fatalf("new checkpoint not loadable: %v", err)
	}
}

func TestMoveCheckpointMissingPreviousReferenceStops(t *testing.T) {
	ctx := context.Background()
	member := moveTestMember(model.SlotName(0), "member-uid-0", 1)
	c := moveTestClient(t, member)
	p := moveTestPass(c)
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "Preparing")
	ref, err := saveMoveCheckpoint(ctx, p, nil)
	if err != nil {
		t.Fatalf("save first checkpoint: %v", err)
	}
	missing := map[string]any{
		"name": ref["name"], "uid": ref["uid"], "digest": strings.Repeat("0", 64),
	}
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "StoppingSource")
	if _, err := saveMoveCheckpoint(ctx, p, missing); err == nil {
		t.Fatal("save accepted a missing previous referenced digest")
	}
	live := moveTestLiveMember(t, c, model.SlotName(0))
	checkpoint := moveTestCheckpoint(t, moveTestStatus(t, live))
	current, _ := moveTestEntry(t, checkpoint, "current")
	if current != ref["digest"] {
		t.Fatalf("failed save changed checkpoint current to %s", current)
	}
}

type moveTestConflictStatus struct {
	client.SubResourceWriter
	cause error
}

func (w moveTestConflictStatus) Update(context.Context, client.Object, ...client.SubResourceUpdateOption) error {
	return w.cause
}

type moveTestConflictClient struct {
	client.Client
	cause error
}

func (c moveTestConflictClient) Status() client.SubResourceWriter {
	return moveTestConflictStatus{SubResourceWriter: c.Client.Status(), cause: c.cause}
}

func TestMoveCheckpointConflictPropagatesAndUsesLatestResourceVersion(t *testing.T) {
	ctx := context.Background()
	member := moveTestMember(model.SlotName(0), "member-uid-0", 1)
	c := moveTestClient(t, member)
	p := moveTestPass(c)
	cached := moveTestLiveMember(t, c, model.SlotName(0))
	p.Members[model.SlotName(0)] = cached
	initialResourceVersion := cached.GetResourceVersion()

	// A concurrent status writer advances the Member resourceVersion and adds
	// an unrelated status field that the checkpoint write must preserve.
	live := moveTestLiveMember(t, c, model.SlotName(0))
	live.Object["status"] = map[string]any{"external": "kept"}
	if err := c.Status().Update(ctx, live); err != nil {
		t.Fatalf("seed concurrent status update: %v", err)
	}
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "Preparing")
	ref, err := saveMoveCheckpoint(ctx, p, nil)
	if err != nil {
		t.Fatalf("save with stale cache: %v", err)
	}
	updated := moveTestLiveMember(t, c, model.SlotName(0))
	if updated.GetResourceVersion() == initialResourceVersion {
		t.Fatal("save did not use the latest member resourceVersion")
	}
	if moveTestStatus(t, updated)["external"] != "kept" {
		t.Fatalf("latest status field was lost: %#v", moveTestStatus(t, updated))
	}
	if cached.GetResourceVersion() != updated.GetResourceVersion() {
		t.Fatal("cached member resourceVersion was not synchronized in place")
	}

	conflict := apierrors.NewConflict(schema.GroupResource{Group: model.Group, Resource: "ovncentralmembers"}, model.SlotName(0), errors.New("changed"))
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "StoppingSource")
	conflictPass := moveTestPass(moveTestConflictClient{Client: c, cause: conflict})
	conflictPass.State.Move = p.State.Move
	if _, err := saveMoveCheckpoint(ctx, conflictPass, ref); !apierrors.IsConflict(err) {
		t.Fatalf("conflict save error = %v, want wrapped conflict", err)
	}
	after := moveTestLiveMember(t, c, model.SlotName(0))
	checkpoint := moveTestCheckpoint(t, moveTestStatus(t, after))
	if current, _ := moveTestEntry(t, checkpoint, "current"); current != ref["digest"] {
		t.Fatalf("failed conflict save changed current digest to %s", current)
	}
}

func TestMoveCheckpointRejectsStaleOrInvalidMember(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		mutate func(*unstructured.Unstructured)
	}{
		{name: "deleting", mutate: func(m *unstructured.Unstructured) {
			now := metav1.Now()
			m.SetDeletionTimestamp(&now)
			m.SetFinalizers([]string{"test"})
		}},
		{name: "wrong_installation_name", mutate: func(m *unstructured.Unstructured) {
			m.Object["spec"].(map[string]any)["installationRef"] = map[string]any{"name": "other", "uid": string(moveTestUID)}
		}},
		{name: "wrong_installation_uid", mutate: func(m *unstructured.Unstructured) {
			m.Object["spec"].(map[string]any)["installationRef"] = map[string]any{"name": model.Name, "uid": "other-uid"}
		}},
		{name: "missing_installation_ref", mutate: func(m *unstructured.Unstructured) {
			delete(m.Object["spec"].(map[string]any), "installationRef")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member := moveTestMember(model.SlotName(0), "member-uid-0", 1)
			if tc.mutate != nil {
				tc.mutate(member)
			}
			c := moveTestClient(t, member)
			p := moveTestPass(c)
			p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 1, "Preparing")
			if _, err := saveMoveCheckpoint(ctx, p, nil); err == nil {
				t.Fatal("save accepted invalid or deleting member")
			}
			ref := map[string]any{"name": model.SlotName(0), "uid": "member-uid-0", "digest": strings.Repeat("a", 64)}
			if _, err := loadMoveCheckpoint(ctx, p, ref); err == nil {
				t.Fatal("load accepted invalid or stale member")
			}
		})
	}
	validMember := moveTestMember(model.SlotName(0), "member-uid-0", 1)
	validClient := moveTestClient(t, validMember)
	validPass := moveTestPass(validClient)
	if _, err := loadMoveCheckpoint(ctx, validPass, map[string]any{
		"name": model.SlotName(0), "uid": "other-member", "digest": strings.Repeat("a", 64),
	}); err == nil {
		t.Fatal("load accepted a stale member UID reference")
	}
}

func TestMoveCheckpointRejectsStaleCachedMemberGeneration(t *testing.T) {
	ctx := context.Background()
	member := moveTestMember(model.SlotName(0), "member-uid-0", 1)
	c := moveTestClient(t, member)
	p := moveTestPass(c)
	cached := moveTestLiveMember(t, c, model.SlotName(0))
	p.Members[model.SlotName(0)] = cached

	live := moveTestLiveMember(t, c, model.SlotName(0))
	live.SetGeneration(2)
	if err := c.Update(ctx, live); err != nil {
		t.Fatalf("update member generation: %v", err)
	}
	p.State.Move = moveTestMove(model.SlotName(0), "member-uid-0", 2, "Preparing")
	if _, err := saveMoveCheckpoint(ctx, p, nil); err == nil {
		t.Fatal("save accepted a stale cached member generation")
	}
}

func TestMoveCheckpointRejectsCorruptOrMissingCheckpoint(t *testing.T) {
	ctx := context.Background()
	slot := model.SlotName(0)
	member := moveTestMember(slot, "member-uid-0", 1)
	c := moveTestClient(t, member)
	p := moveTestPass(c)
	p.State.Move = moveTestMove(slot, "member-uid-0", 1, "Preparing")
	ref, err := saveMoveCheckpoint(ctx, p, nil)
	if err != nil {
		t.Fatalf("seed checkpoint: %v", err)
	}
	live := moveTestLiveMember(t, c, slot)
	status := moveTestStatus(t, live)
	checkpoint := moveTestCheckpoint(t, status)
	goodCurrent := checkpoint["current"]

	corruptCases := []struct {
		name   string
		status map[string]any
	}{
		{name: "missing_checkpoint", status: map[string]any{"phase": "Replacing"}},
		{name: "checkpoint_not_object", status: map[string]any{"replacementCheckpoint": "bad"}},
		{name: "missing_current", status: map[string]any{"replacementCheckpoint": map[string]any{}}},
		{name: "current_not_object", status: map[string]any{"replacementCheckpoint": map[string]any{"current": "bad"}}},
		{name: "missing_digest", status: map[string]any{"replacementCheckpoint": map[string]any{
			"current": map[string]any{"move": map[string]any{"slot": slot}},
		}}},
		{name: "missing_move", status: map[string]any{"replacementCheckpoint": map[string]any{
			"current": map[string]any{"digest": ref["digest"]},
		}}},
		{name: "digest_mismatch", status: map[string]any{"replacementCheckpoint": map[string]any{
			"current": map[string]any{
				"digest": strings.Repeat("f", 64),
				"move":   map[string]any{"slot": slot},
			},
		}}},
		{name: "tampered_move", status: map[string]any{"replacementCheckpoint": map[string]any{
			"current": map[string]any{
				"digest": ref["digest"],
				"move":   map[string]any{"slot": slot, "tampered": true},
			},
		}}},
		{name: "slot_mismatch", status: map[string]any{"replacementCheckpoint": map[string]any{
			"current": goodCurrent,
			"previous": map[string]any{
				"digest": mustDigest(t, map[string]any{"slot": model.SlotName(1)}),
				"move":   map[string]any{"slot": model.SlotName(1)},
			},
		}}},
		{name: "corrupt_previous", status: map[string]any{"replacementCheckpoint": map[string]any{
			"current":  goodCurrent,
			"previous": map[string]any{"digest": ref["digest"], "move": "bad"},
		}}},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			memberObj := moveTestMember(slot, "member-uid-0", 1)
			caseClient := moveTestClient(t, memberObj)
			moveTestPutStatus(t, caseClient, slot, tc.status)
			if _, err := loadMoveCheckpoint(ctx, moveTestPass(caseClient), ref); err == nil {
				t.Fatal("load accepted corrupt checkpoint")
			}
		})
	}

	// A missing referenced digest is not treated as an empty move.
	other := map[string]any{"name": ref["name"], "uid": ref["uid"], "digest": strings.Repeat("e", 64)}
	if _, err := loadMoveCheckpoint(ctx, p, other); err == nil {
		t.Fatal("load accepted a missing referenced digest")
	}
	// Save also stops when the previous reference is absent on the member.
	corruptClient := moveTestClient(t, moveTestMember(slot, "member-uid-0", 1))
	corruptPass := moveTestPass(corruptClient)
	corruptPass.State.Move = moveTestMove(slot, "member-uid-0", 1, "StoppingSource")
	if _, err := saveMoveCheckpoint(ctx, corruptPass, ref); err == nil {
		t.Fatal("save accepted a missing previous checkpoint")
	}
	corruptStatus, found, err := unstructured.NestedMap(moveTestLiveMember(t, corruptClient, slot).Object, "status")
	if err != nil {
		t.Fatalf("read corrupt member status: %v", err)
	}
	if found {
		if _, exists := corruptStatus["replacementCheckpoint"]; exists {
			t.Fatalf("failed save created a checkpoint: %#v", corruptStatus)
		}
	}
	sameDigestClient := moveTestClient(t, moveTestMember(slot, "member-uid-0", 1))
	sameDigestPass := moveTestPass(sameDigestClient)
	sameDigestPass.State.Move = moveTestMove(slot, "member-uid-0", 1, "Preparing")
	if _, err := saveMoveCheckpoint(ctx, sameDigestPass, ref); err == nil {
		t.Fatal("save recreated a missing previously referenced checkpoint")
	}
}

func TestMoveCheckpointRejectsInvalidMoveIdentity(t *testing.T) {
	ctx := context.Background()
	slot := model.SlotName(0)
	member := moveTestMember(slot, "member-uid-0", 1)
	c := moveTestClient(t, member)
	status := map[string]any{}
	move := map[string]any{"slot": slot, "replacement": map[string]any{"memberUid": "other-member", "targetGeneration": int64(1)}}
	entry := map[string]any{"digest": mustDigest(t, move), "move": move}
	status["replacementCheckpoint"] = map[string]any{"current": entry}
	moveTestPutStatus(t, c, slot, status)
	ref := map[string]any{"name": slot, "uid": "member-uid-0", "digest": entry["digest"]}
	if _, err := loadMoveCheckpoint(ctx, moveTestPass(c), ref); err == nil {
		t.Fatal("load accepted checkpoint from another member")
	}

	ahead := map[string]any{"slot": slot, "replacement": map[string]any{"targetGeneration": int64(2)}}
	entry = map[string]any{"digest": mustDigest(t, ahead), "move": ahead}
	status["replacementCheckpoint"] = map[string]any{"current": entry}
	moveTestPutStatus(t, c, slot, status)
	ref = map[string]any{"name": slot, "uid": "member-uid-0", "digest": entry["digest"]}
	if _, err := loadMoveCheckpoint(ctx, moveTestPass(c), ref); err == nil {
		t.Fatal("load accepted a member generation ahead of its live object")
	}
}

func TestLoadMoveCheckpointInvalidReferences(t *testing.T) {
	ctx := context.Background()
	member := moveTestMember(model.SlotName(0), "member-uid-0", 1)
	c := moveTestClient(t, member)
	p := moveTestPass(c)
	for _, ref := range []map[string]any{
		{},
		{"name": "central-3", "uid": "member-uid-0", "digest": "d"},
		{"name": model.SlotName(0), "uid": "", "digest": "d"},
		{"name": model.SlotName(0), "uid": "member-uid-0"},
		{"name": model.SlotName(0), "uid": "member-uid-0", "digest": 7},
	} {
		if _, err := loadMoveCheckpoint(ctx, p, ref); err == nil {
			t.Fatalf("load accepted invalid reference %#v", ref)
		}
	}
	if _, err := loadMoveCheckpoint(ctx, p, map[string]any{
		"name": model.SlotName(1), "uid": "member-uid-0", "digest": "d",
	}); !apierrors.IsNotFound(err) {
		t.Fatalf("missing member error = %v, want NotFound", err)
	}
}

func mustDigest(t *testing.T, move map[string]any) string {
	t.Helper()
	normalized, err := normalizeMoveCheckpoint(move)
	if err != nil {
		t.Fatalf("normalize move: %v", err)
	}
	digest, err := moveCheckpointDigest(normalized)
	if err != nil {
		t.Fatalf("digest move: %v", err)
	}
	return digest
}
