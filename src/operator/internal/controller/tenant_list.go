// Which tenant owns which data, and which identities may act for it.
//
// Three names are kept apart. A certificate says who calls. The list says for
// which tenant that identity may act. The data name says under which name the
// data of that tenant is stored.
//
// There is one list for a whole cluster, with a version. It is worked out from
// the version before and from all KVCacheTenants at once:
//
//   - A tenant ID, a name of data and an identity each belong to one tenant. Who
//     has one keeps it for as long as the spec asks for it. When several ask for
//     the same free one, nobody gets it: nothing says who is right.
//   - One that is given up is free in the next version, not in the same one. So no
//     version of the list moves an identity from one tenant to another.
//   - The data of a deleted tenant stays reserved. A KVCacheTenant is known by its
//     UID: a new one with the same name is somebody else until spec.takeoverDataFrom
//     says otherwise.
package controller

import (
	"fmt"
	"reflect"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/types"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

const (
	// 1 was a list with one entry in etcd per identity.
	tenantListSchemaVersion = 2

	// A new version, the one that gives away what it has set free, and one to spare.
	maxListSteps = 4

	maxIdentitiesInMessage = 20
)

// tenantList is what etcd holds for the nodes, as JSON. The node reads
// schema_version, version and tenants (IdentityWatcher::ParseList).
type tenantList struct {
	SchemaVersion int `json:"schema_version"`
	// Of the KVCacheCluster. Its name is in the key.
	Namespace string         `json:"namespace"`
	Version   int64          `json:"version"`
	Tenants   []listedTenant `json:"tenants"`
	Retired   []retiredData  `json:"retired"`
}

type listedTenant struct {
	TenantID   string           `json:"tenant"`
	Data       string           `json:"data"`
	UID        types.UID        `json:"uid"`
	Name       string           `json:"name"`
	Identities []listedIdentity `json:"identities"`
}

type listedIdentity struct {
	SpiffeID string `json:"spiffe_id,omitempty"`
	CN       string `json:"cn,omitempty"`
	Kind     string `json:"kind"`
}

// retiredData is a name under which a tenant stored data that it does not use now.
type retiredData struct {
	Data string    `json:"data"`
	UID  types.UID `json:"uid"`
	Name string    `json:"name"`
}

// keys are the names that a node looks the identity up by.
func (i listedIdentity) keys() []string {
	var out []string
	if i.SpiffeID != "" {
		out = append(out, "spiffe "+i.SpiffeID)
	}
	if i.CN != "" {
		out = append(out, "CN "+i.CN)
	}
	return out
}

func describeKey(key string) string {
	kind, name, _ := strings.Cut(key, " ")
	return fmt.Sprintf("%s %.200q", kind, name)
}

// tenantClaim is a KVCacheTenant of the cluster. One that is not valid claims
// what it has already, so that a typing error takes nothing from its clients.
type tenantClaim struct {
	tenant *kvcachev1alpha1.KVCacheTenant
	valid  bool
}

type tenantOutcome struct {
	data    string // "" if the tenant is not on the list
	reason  string // why it does not have the ID or the data that its spec names
	why     string
	listed  int
	refused []string // identities that are left out, each with the reason
}

func (o tenantOutcome) problems() string {
	return strings.TrimSpace(o.why + " " + strings.Join(o.refused, "; "))
}

type tenantRef struct {
	UID  types.UID
	Name string
}

func (r tenantRef) String() string { return fmt.Sprintf("KVCacheTenant %q", r.Name) }

// asked says who wants a name.
type asked map[string][]tenantRef

func (a asked) add(name string, who tenantRef) {
	for _, w := range a[name] {
		if w.UID == who.UID {
			return
		}
	}
	a[name] = append(a[name], who)
}

// others returns why `who` cannot have a free name, or "" if nobody else wants it.
func (a asked) others(name string, who tenantRef) string {
	for _, w := range a[name] {
		if w.UID != who.UID {
			return fmt.Sprintf("is also claimed by %s, and neither gets it", w)
		}
	}
	return ""
}

// refusal returns why `who` cannot have a name that `owner` may have, or "".
func (a asked) refusal(name string, who tenantRef, owner map[string]tenantRef) string {
	if o, ok := owner[name]; ok {
		if o.UID == who.UID {
			return ""
		}
		return fmt.Sprintf("belongs to %s", o)
	}
	return a.others(name, who)
}

// nextTenantList works out the list that follows `prev`, and what each tenant is
// to be told. Its version is that of `prev` if there is nothing new. The order of
// the claims does not matter.
func nextTenantList(prev tenantList, claims []tenantClaim) (tenantList, map[types.UID]tenantOutcome) {
	ownsID, ownsData, ownsKey := map[string]tenantRef{}, map[string]tenantRef{}, map[string]tenantRef{}
	retired, had := map[string]tenantRef{}, map[types.UID]*listedTenant{}
	for i := range prev.Tenants {
		t := &prev.Tenants[i]
		ref := tenantRef{t.UID, t.Name}
		had[t.UID], ownsID[t.TenantID], ownsData[t.Data] = t, ref, ref
		for _, id := range t.Identities {
			for _, k := range id.keys() {
				ownsKey[k] = ref
			}
		}
	}
	for _, r := range prev.Retired {
		retired[r.Data] = tenantRef{r.UID, r.Name}
	}

	type wish struct {
		who        tenantRef
		takeover   types.UID
		id, data   string
		identities []listedIdentity
	}
	var wishes []wish
	wantID, wantData, wantKey, takesOver := asked{}, asked{}, asked{}, asked{}
	for _, c := range sortedByName(claims) {
		spec, was := c.tenant.Spec, had[c.tenant.UID]
		w := wish{who: tenantRef{c.tenant.UID, c.tenant.Name}, takeover: spec.TakeoverDataFrom}
		switch {
		case c.valid:
			w.id, w.data = strings.ToLower(spec.TenantID), spec.DataName
			if w.data == "" && was != nil {
				w.data = was.Data
			} else if w.data == "" {
				w.data = w.id
			}
			if !spec.DeletionPending {
				w.identities = identitiesOf(spec)
			}
		case was != nil:
			w.id, w.data, w.identities = was.TenantID, was.Data, was.Identities
		default:
			continue
		}
		wishes = append(wishes, w)
		wantID.add(w.id, w.who)
		wantData.add(w.data, w.who)
		if r, ok := retired[w.data]; ok && (r.UID == w.who.UID || r.UID == w.takeover) {
			takesOver.add(w.data, w.who)
		}
		for _, i := range w.identities {
			for _, k := range i.keys() {
				wantKey.add(k, w.who)
			}
		}
	}

	next := tenantList{SchemaVersion: tenantListSchemaVersion, Namespace: prev.Namespace, Version: prev.Version,
		Tenants: []listedTenant{}, Retired: []retiredData{}}
	outcomes := map[types.UID]tenantOutcome{}
	for _, w := range wishes {
		out, was := tenantOutcome{}, had[w.who.UID]
		if why := wantID.refusal(w.id, w.who, ownsID); why != "" {
			out.reason, out.why = "TenantIDTaken", fmt.Sprintf("tenantID %s %s", w.id, why)
			w.id = ""
		}
		reason, why := "DataTaken", ""
		if old, ok := retired[w.data]; !ok {
			why = wantData.refusal(w.data, w.who, ownsData)
		} else if old.UID == w.who.UID {
			// back to a name that it had before
		} else if old.UID != w.takeover {
			reason = "NeedsTakeover"
			why = fmt.Sprintf("was stored by %s, which is gone or uses another name now. If this tenant may read it, "+
				"set spec.takeoverDataFrom: %s", old, old.UID)
		} else {
			why = takesOver.others(w.data, w.who)
		}
		if why != "" {
			if out.why != "" {
				out.why += "; "
			}
			out.reason, out.why = reason, out.why+fmt.Sprintf("the data %q %s", w.data, why)
			w.data = ""
		}
		if was == nil && out.why != "" {
			outcomes[w.who.UID] = out
			continue
		}
		if w.id == "" {
			w.id = was.TenantID
		}
		if w.data == "" {
			w.data = was.Data
		}
		if out.why != "" {
			out.why += fmt.Sprintf(". It still uses %q as tenant %s", w.data, w.id)
		}
		t := listedTenant{TenantID: w.id, Data: w.data, UID: w.who.UID, Name: w.who.Name, Identities: []listedIdentity{}}
		for _, i := range w.identities {
			why := ""
			for _, k := range i.keys() {
				if r := wantKey.refusal(k, w.who, ownsKey); r != "" && why == "" {
					why = describeKey(k) + " " + r
				}
			}
			if why != "" {
				out.refused = append(out.refused, why)
				continue
			}
			t.Identities = append(t.Identities, i)
		}
		out.data, out.listed = t.Data, len(t.Identities)
		outcomes[w.who.UID] = out
		next.Tenants = append(next.Tenants, t)
	}

	for _, t := range prev.Tenants {
		retired[t.Data] = tenantRef{t.UID, t.Name}
	}
	for _, t := range next.Tenants {
		delete(retired, t.Data)
	}
	for data, who := range retired {
		next.Retired = append(next.Retired, retiredData{data, who.UID, who.Name})
	}
	sort.Slice(next.Retired, func(i, j int) bool { return next.Retired[i].Data < next.Retired[j].Data })
	// What is retired changes only together with the tenants.
	if prev.Version == 0 || !reflect.DeepEqual(prev.Tenants, next.Tenants) {
		next.Version++
	}
	return next, outcomes
}

// sortedByName makes the list and the messages the same each time.
func sortedByName(claims []tenantClaim) []tenantClaim {
	out := append([]tenantClaim{}, claims...)
	sort.Slice(out, func(i, j int) bool { return out[i].tenant.Name < out[j].tenant.Name })
	return out
}

// identitiesOf returns the identities of a spec without repetitions, in an order
// that does not depend on that of the spec.
func identitiesOf(spec kvcachev1alpha1.KVCacheTenantSpec) []listedIdentity {
	seen, out := map[listedIdentity]bool{}, []listedIdentity{}
	for _, id := range spec.AllowedIdentities {
		i := listedIdentity{SpiffeID: id.SpiffeID, CN: id.CN, Kind: id.Kind}
		if i.Kind == "" {
			i.Kind = "tenant"
		}
		if len(i.keys()) > 0 && !seen[i] {
			seen[i] = true
			out = append(out, i)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.SpiffeID != b.SpiffeID {
			return a.SpiffeID != "" && (b.SpiffeID == "" || a.SpiffeID < b.SpiffeID)
		}
		if a.CN != b.CN {
			return a.CN < b.CN
		}
		return a.Kind < b.Kind
	})
	return out
}
