package files

import (
	"encoding/json"
	"errors"
	"sort"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

type directPlanInline directPlan

type packedDataGrant struct {
	Node       clusterdata.Node     `json:"node"`
	Transfer   clusterdata.Transfer `json:"transfer"`
	Credential int                  `json:"credential"`
}

// MarshalJSON keeps an explicitly negotiated batched token on the wire once,
// instead of copying its full object list into every leaf of the same plan.
func (p directPlan) MarshalJSON() ([]byte, error) {
	if p.GrantFormat != directGrantFormat {
		if p.GrantFormat != 0 && p.GrantFormat != 1 {
			return nil, errors.New("unknown direct grant format")
		}
		return json.Marshal(directPlanInline(p))
	}
	inline := directPlanInline(p)
	inline.Leaves = nil
	packed := make(map[string][]packedDataGrant, len(p.Leaves))
	indices := make(map[cluster.Credentials]int)
	var credentials []cluster.Credentials
	hashes := make([]string, 0, len(p.Leaves))
	for hash := range p.Leaves {
		hashes = append(hashes, hash)
	}
	sort.Strings(hashes)
	for _, hash := range hashes {
		for _, grant := range p.Leaves[hash] {
			if grant.Credentials.AccessKeyID == "" || grant.Credentials.SecretAccessKey == "" || grant.Credentials.SecurityToken == "" || grant.Credentials.Expiration.IsZero() {
				return nil, errors.New("missing direct grant credentials")
			}
			i, ok := indices[grant.Credentials]
			if !ok {
				i = len(credentials)
				indices[grant.Credentials] = i
				credentials = append(credentials, grant.Credentials)
			}
			packed[hash] = append(packed[hash], packedDataGrant{grant.Node, grant.Transfer, i})
		}
	}
	return json.Marshal(struct {
		directPlanInline
		Leaves      map[string][]packedDataGrant `json:"leaves,omitempty"`
		Credentials []cluster.Credentials        `json:"credentials,omitempty"`
	}{inline, packed, credentials})
}

func (p *directPlan) UnmarshalJSON(body []byte) error {
	var wire struct {
		directPlanInline
		Leaves      json.RawMessage       `json:"leaves"`
		Credentials []cluster.Credentials `json:"credentials"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return err
	}
	result := directPlan(wire.directPlanInline)
	switch result.GrantFormat {
	case 0, 1:
		if len(wire.Credentials) != 0 {
			return errors.New("credential dictionary requires negotiated direct grant format")
		}
		if len(wire.Leaves) != 0 {
			if err := json.Unmarshal(wire.Leaves, &result.Leaves); err != nil {
				return err
			}
		}
	case directGrantFormat:
		var packed map[string][]packedDataGrant
		if len(wire.Leaves) != 0 {
			if err := json.Unmarshal(wire.Leaves, &packed); err != nil {
				return err
			}
		}
		result.Leaves = make(map[string][]dataGrant, len(packed))
		for hash, grants := range packed {
			for _, grant := range grants {
				if grant.Credential < 0 || grant.Credential >= len(wire.Credentials) {
					return errors.New("invalid direct credential reference")
				}
				credentials := wire.Credentials[grant.Credential]
				if credentials.AccessKeyID == "" || credentials.SecretAccessKey == "" || credentials.SecurityToken == "" || credentials.Expiration.IsZero() {
					return errors.New("missing direct grant credentials")
				}
				result.Leaves[hash] = append(result.Leaves[hash], dataGrant{Node: grant.Node, Transfer: grant.Transfer, Credentials: credentials})
			}
		}
	default:
		return errors.New("unknown direct grant format")
	}
	*p = result
	return nil
}
