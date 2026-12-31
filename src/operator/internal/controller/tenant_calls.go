package controller

import (
	"crypto/sha1"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
)

// What happens to a call of a client today, and what would happen if only the list of
// tenants counted. The nodes compare the calls that they get in the same way
// (kvcache_identity_check_requests); testdata/calls.json keeps the two together.

// callRule is IdentityCheck::kRule of the nodes that have the same rules as this.
const callRule = 1

// tenantCall is what a node looks at. There is no difference between two clients that
// have this in common.
type tenantCall struct {
	API string `json:"api"` // "session" or "kv"

	// Of the certificate. SpiffeIDs are in its order.
	CN        string   `json:"cn,omitempty"`
	SpiffeIDs []string `json:"spiffe_ids,omitempty"`

	// What the request names: the ID of a tenant, the name of data, or nothing. For
	// cached KV also one of insteadOf.
	Tenant string `json:"tenant,omitempty"`
}

const (
	callSame         = "same"          // the same data
	callOtherData    = "other_data"    // other data, without an error
	callRefused      = "refused"       // served today
	callCNOnly       = "cn_only"       // refused: the CN is listed, but the SPIFFE ID of the certificate is not
	callNewAccess    = "new_access"    // refused today
	callStillRefused = "still_refused" // refused today as well
)

// callVerdict has the names of the data, or nil where the call is refused.
type callVerdict struct {
	Result string  `json:"result"`
	Today  *string `json:"today"`
	ByList *string `json:"by_list"`
}

func (l tenantList) judge(c tenantCall) callVerdict {
	data, cnListed := l.dataOf(c)
	v := callVerdict{Today: c.dataToday(), ByList: data}
	switch {
	case v.Today == nil && v.ByList == nil:
		v.Result = callStillRefused
	case v.Today == nil:
		v.Result = callNewAccess
	case v.ByList == nil && cnListed:
		v.Result = callCNOnly
	case v.ByList == nil:
		v.Result = callRefused
	case *v.Today != *v.ByList && !(c.API == "kv" && c.names(*v.ByList)):
		v.Result = callOtherData
	default:
		v.Result = callSame
	}
	return v
}

// dataToday: the session API takes the tenant from the certificate, and the request may
// only repeat it. For cached KV the request decides alone.
func (c tenantCall) dataToday() *string {
	if c.API == "kv" {
		return &c.Tenant
	}
	who := c.CN
	if len(c.SpiffeIDs) > 0 {
		if t := tenantInSpiffeID(c.SpiffeIDs[0]); t != "" {
			who = t
		}
	}
	if who == "" || (c.Tenant != "" && c.Tenant != who) {
		return nil
	}
	return &who
}

// dataOf also says whether the CN is listed but does not count, because the certificate
// has a SPIFFE ID that is not.
func (l tenantList) dataOf(c tenantCall) (data *string, cnListed bool) {
	listedFor := func(i listedIdentity) (who []listedTenant) {
		for _, t := range l.Tenants {
			if slices.ContainsFunc(t.Identities, func(x listedIdentity) bool {
				return slices.ContainsFunc(i.keys(), func(k string) bool { return slices.Contains(x.keys(), k) })
			}) {
				who = append(who, t)
			}
		}
		return who
	}
	byCN := listedFor(listedIdentity{CN: c.CN})
	who := byCN
	if len(c.SpiffeIDs) > 0 {
		who = nil
		if len(c.SpiffeIDs) == 1 {
			who = listedFor(listedIdentity{SpiffeID: c.SpiffeIDs[0]})
		}
		if len(who) == 0 {
			return nil, len(byCN) > 0
		}
	}
	if len(who) != 1 || (c.Tenant != "" && !c.names(who[0].TenantID) && !c.names(who[0].Data)) {
		return nil, false
	}
	return &who[0].Data, false
}

func (c tenantCall) names(tenant string) bool {
	return c.Tenant == tenant || (c.API == "kv" && slices.Contains(insteadOf(tenant), c.Tenant))
}

// insteadOf returns what a node reports if a request for cached KV has a hash and not
// the name of the tenant: tenant_id_hash of Lookup, and tenant_id of a Locator.
func insteadOf(tenant string) []string {
	sum := sha1.Sum([]byte(tenant))
	h := fnv.New64a()
	h.Write(sum[:16])
	return []string{fmt.Sprintf("hash %016x", h.Sum64()), fmt.Sprintf("locator %x", sum[:16])}
}

// tenantInSpiffeID returns acme for spiffe://domain/any/tenant/acme/any.
func tenantInSpiffeID(id string) string {
	rest, ok := strings.CutPrefix(id, "spiffe://")
	at := strings.Index(rest, "/")
	if !ok || at <= 0 {
		return ""
	}
	_, after, _ := strings.Cut(rest[at:], "/tenant/")
	name, _, _ := strings.Cut(after, "/")
	return name
}
