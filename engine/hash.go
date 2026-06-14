package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// InputHash is a stable fingerprint of everything that determines a step's
// output: its handler (`uses`), its params (`with`), and the outputs of its
// upstream dependencies. If this differs from the hash stored on the step's last
// success, its effective inputs changed and it must re-run.
//
// Including upstream outputs makes invalidation content-addressed: a downstream
// step re-runs when an upstream's actual output changes, but stays cached if the
// upstream re-ran and produced an identical output.
//
// It marshals to JSON, which sorts map keys, so the hash is independent of the
// order params or dependencies were written.
func (s StepSpec) InputHash(upstream map[string]string) string {
	payload, _ := json.Marshal(struct {
		Uses     string            `json:"uses"`
		With     Params            `json:"with"`
		Upstream map[string]string `json:"upstream"`
	}{Uses: s.Uses, With: s.With, Upstream: upstream})
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
