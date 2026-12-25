package central

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

var identityReader = rand.Reader

func ensureBootstrapIdentities(p *model.Pass) (bool, error) {
	bindings := cloneBindings(p.State.Bindings)
	if len(bindings) == 0 {
		return false, errors.New("central bindings are not selected")
	}
	complete := 0
	for _, binding := range bindings {
		fields := []string{binding.NBCID, binding.NBSID, binding.SBCID, binding.SBSID}
		present := 0
		for _, value := range fields {
			if strings.TrimSpace(value) != "" {
				present++
			}
		}
		if present == len(fields) {
			complete++
			continue
		}
		if present != 0 {
			return false, errors.New("central bootstrap identities are incomplete; verify the recorded journal before continuing")
		}
	}
	if complete == len(bindings) {
		if err := validateBindingIdentities(bindings); err != nil {
			return false, err
		}
		return false, nil
	}
	if complete != 0 {
		return false, errors.New("central bootstrap identities are incomplete across slots; verify the recorded journal before continuing")
	}

	used := make(map[string]bool, len(bindings)*4)
	nbCID, err := newIdentity(used)
	if err != nil {
		return false, err
	}
	sbCID, err := newIdentity(used)
	if err != nil {
		return false, err
	}
	for i := range bindings {
		nbSID, err := newIdentity(used)
		if err != nil {
			return false, err
		}
		sbSID, err := newIdentity(used)
		if err != nil {
			return false, err
		}
		bindings[i].NBCID = nbCID
		bindings[i].SBCID = sbCID
		bindings[i].NBSID = nbSID
		bindings[i].SBSID = sbSID
	}
	setBindings(p, bindings)
	return true, nil
}

func validateBindingIdentities(bindings []model.Binding) error {
	if len(bindings) == 0 {
		return errors.New("central bindings are not selected")
	}
	nbCID, sbCID := "", ""
	nbSIDs := make(map[string]bool, len(bindings))
	sbSIDs := make(map[string]bool, len(bindings))
	allSIDs := make(map[string]bool, len(bindings)*2)
	for slot, binding := range bindings {
		fields := map[string]string{
			"Northbound cluster ID": binding.NBCID,
			"Northbound server ID":  binding.NBSID,
			"Southbound cluster ID": binding.SBCID,
			"Southbound server ID":  binding.SBSID,
		}
		for label, value := range fields {
			if !validIdentity(value) {
				return fmt.Errorf("central slot %d %s must be a non-zero UUID, got %q", slot, label, value)
			}
		}
		if nbCID == "" {
			nbCID = binding.NBCID
			sbCID = binding.SBCID
		}
		if !sameUUID(nbCID, binding.NBCID) {
			return fmt.Errorf("central slot %d Northbound cluster ID differs from slot 0", slot)
		}
		if !sameUUID(sbCID, binding.SBCID) {
			return fmt.Errorf("central slot %d Southbound cluster ID differs from slot 0", slot)
		}
		if sameUUID(binding.NBCID, binding.SBCID) {
			return errors.New("central Northbound and Southbound cluster IDs must be distinct")
		}
		if sameUUID(binding.NBSID, binding.SBSID) {
			return fmt.Errorf("central slot %d Northbound and Southbound server IDs must be distinct", slot)
		}
		nbKey := strings.ToLower(binding.NBSID)
		sbKey := strings.ToLower(binding.SBSID)
		if nbSIDs[nbKey] || sbSIDs[sbKey] || allSIDs[nbKey] || allSIDs[sbKey] {
			return fmt.Errorf("central slot %d reuses a server ID", slot)
		}
		nbSIDs[nbKey] = true
		sbSIDs[sbKey] = true
		allSIDs[nbKey] = true
		allSIDs[sbKey] = true
	}
	return nil
}

func allocateReplacementSID(used map[string]bool, extra ...string) (string, error) {
	for _, value := range extra {
		if value = strings.TrimSpace(value); value != "" {
			used[strings.ToLower(value)] = true
		}
	}
	return newIdentity(used)
}

func identityUniverse(bindings []model.Binding, move moveState) map[string]bool {
	used := make(map[string]bool, len(bindings)*4+len(move.RetiredNBSIDs)+len(move.RetiredSBSIDs)+2)
	for _, binding := range bindings {
		for _, value := range []string{binding.NBCID, binding.NBSID, binding.SBCID, binding.SBSID} {
			if value != "" {
				used[strings.ToLower(value)] = true
			}
		}
	}
	for _, value := range move.RetiredNBSIDs {
		used[strings.ToLower(value)] = true
	}
	for _, value := range move.RetiredSBSIDs {
		used[strings.ToLower(value)] = true
	}
	if move.Northbound.OldServerID != "" {
		used[strings.ToLower(move.Northbound.OldServerID)] = true
	}
	if move.Southbound.OldServerID != "" {
		used[strings.ToLower(move.Southbound.OldServerID)] = true
	}
	return used
}

func newIdentity(used map[string]bool) (string, error) {
	for range 32 {
		value, err := newUUID()
		if err != nil {
			return "", err
		}
		key := strings.ToLower(value)
		if !used[key] {
			used[key] = true
			return value, nil
		}
	}
	return "", errors.New("could not allocate a unique central database identity")
}

func newUUID() (string, error) {
	data := make([]byte, 16)
	if _, err := io.ReadFull(identityReader, data); err != nil {
		return "", fmt.Errorf("generate central database identity: %w", err)
	}
	data[6] = data[6]&0x0f | 0x40
	data[8] = data[8]&0x3f | 0x80
	encoded := make([]byte, 32)
	hex.Encode(encoded, data)
	return fmt.Sprintf("%s-%s-%s-%s-%s", encoded[0:8], encoded[8:12], encoded[12:16], encoded[16:20], encoded[20:32]), nil
}

func validIdentity(value string) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	if len(value) != 36 || value == "00000000-0000-0000-0000-000000000000" {
		return false
	}
	for i, char := range value {
		switch i {
		case 8, 13, 18, 23:
			if char != '-' {
				return false
			}
		default:
			if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
				return false
			}
		}
	}
	return true
}
