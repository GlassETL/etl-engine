package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
)

// NodeHashes returns a stable SHA-256 of each node's type, version and config.
func NodeHashes(wf *Workflow) (map[string]string, string, error) {
	if wf == nil {
		return nil, "", fmt.Errorf("工作流为空")
	}
	out := map[string]string{}
	ids := make([]string, 0, len(wf.Nodes))
	for _, n := range wf.Nodes {
		ids = append(ids, n.ID)
		payload, err := json.Marshal(struct {
			Type    string          `json:"type"`
			Version int             `json:"version"`
			Config  json.RawMessage `json:"config"`
		}{Type: n.Type, Version: n.Version, Config: n.Config})
		if err != nil {
			return nil, "", err
		}
		sum := sha256.Sum256(payload)
		out[n.ID] = hex.EncodeToString(sum[:])
	}
	sort.Strings(ids)
	h := sha256.New()
	for _, id := range ids {
		fmt.Fprintf(h, "%s:%s\n", id, out[id])
	}
	return out, hex.EncodeToString(h.Sum(nil)), nil
}
