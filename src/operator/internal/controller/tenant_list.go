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
//     version of the list moves an identity from one tenant to another. Where only the
//     list counts, somebody else gets it when the nodes are ready for that (nodeLists).
//   - A tenant can only ask for data. Whoever manages the KVCacheCluster approves
//     it there, also for data that is called like the tenant ID: the nodes take data
//     under any name, so there may be some already. The same goes for identities, or
//     a tenant could list one of somebody else. What is not approved has no effect
//     on other tenants.
//   - An approval of data from before a takeover of volumes does not count: they can have
//     data with that name. Going back to a name from before needs one then, too.
//   - An approval of data is used up when the tenant gets it. One of an identity
//     counts for as long as it is there, also if the spec of the tenant is not valid.
//   - The data of a deleted tenant stays reserved. A KVCacheTenant is known by its
//     UID: a new one with the same name is somebody else and needs an approval.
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
	// Identities that a node may still take for one of who had it.
	Freed []freedIdentity `json:"freed,omitempty"`
}

// publishedList is what the nodes get. The round is not in the record: it says nothing
// about who owns what.
type publishedList struct {
	tenantList
	// Of the comparison with the expected calls (reportedRound.ID). A node that gets
	// another one starts its numbers again.
	Round int64 `json:"round,omitempty"`
}

type listedTenant struct {
	TenantID   string           `json:"tenant"`
	Data       string           `json:"data"`
	UID        types.UID        `json:"uid"`
	Name       string           `json:"name"`
	Identities []listedIdentity `json:"identities"`
	// It got the data because nobody could have stored anything under that name yet.
	Unapproved bool `json:"unapproved,omitempty"`
}

type listedIdentity struct {
	SpiffeID string `json:"spiffe_id,omitempty"`
	CN       string `json:"cn,omitempty"`
	Kind     string `json:"kind"`
}

// retiredData is a name under which a tenant stored data that it does not use now.
type retiredData struct {
	Data  string    `json:"data"`
	UID   types.UID `json:"uid"`
	Name  string    `json:"name"`
	Since int64     `json:"since"` // the version of the list

	Unapproved bool `json:"unapproved,omitempty"` // as in listedTenant
	// tenantRules.volumes when it was given up.
	Volumes int64 `json:"volumes,omitempty"`
}

type freedIdentity struct {
	Identity string    `json:"identity"` // as in listedIdentity.keys
	UID      types.UID `json:"uid"`
	Name     string    `json:"name"`
	Since    int64     `json:"since"` // the version of the list
}

func listed(id kvcachev1alpha1.TenantIdentity) listedIdentity {
	if id.Kind == "" {
		id.Kind = "tenant"
	}
	return listedIdentity{SpiffeID: id.SpiffeID, CN: id.CN, Kind: id.Kind}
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

// tenantRules is what the KVCacheCluster approves.
type tenantRules struct {
	record     string // its ID; approvals for another record of owners do not count
	approvals  []kvcachev1alpha1.TenantDataApproval
	identities []kvcachev1alpha1.TenantIdentityApproval

	nodes *nodeLists // nil if they do not go by the list

	fromStart bool  // no node has ever let in anybody else (tenant_record.go)
	volumes   int64 // goes up with each takeover of volumes from other clusters
	takenOver []string
}

// approvedIdentity is false for an entry with two names. A node lets in a certificate
// that has either of them, so withdrawing one would leave the other one behind.
func (r tenantRules) approvedIdentity(i listedIdentity, who types.UID) bool {
	if len(i.keys()) != 1 {
		return false
	}
	for _, a := range r.identities {
		if a.TenantUID == who && listed(a.TenantIdentity) == i {
			return true
		}
	}
	return false
}

// free is true for data that nobody can have stored anything in.
func (r tenantRules) free(data, tenantID string, old retiredData) bool {
	return r.fromStart && data == tenantID && old == retiredData{}
}

// approved takes the zero value for `old` if nobody had the data yet. That, and a
// version of the list, come only once. So no approval counts twice.
func (r tenantRules) approved(data string, who types.UID, old retiredData) bool {
	for _, a := range r.approvals {
		if a.DataName == data && a.TenantUID == who && a.FromTenantUID == old.UID && a.FreeSince == old.Since &&
			a.RecordID == r.record && r.record != "" && a.VolumesVersion == r.volumes {
			return true
		}
	}
	return false
}

type tenantOutcome struct {
	data    string // "" if the tenant is not on the list
	reason  string // why it does not have the ID or the data that its spec names
	why     string
	listed  int
	refused []string // identities that are left out, each with the reason

	unapproved, waits bool // is one of the reasons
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
func nextTenantList(prev tenantList, claims []tenantClaim, rules tenantRules) (tenantList, map[types.UID]tenantOutcome) {
	ownsID, ownsData, ownsKey := map[string]tenantRef{}, map[string]tenantRef{}, map[string]tenantRef{}
	retired, had := map[string]retiredData{}, map[types.UID]*listedTenant{}
	freed := map[string]freedIdentity{}
	for _, f := range prev.Freed {
		freed[f.Identity] = f
	}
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
		retired[r.Data] = r
	}

	type wish struct {
		who        tenantRef
		id, data   string
		mayHave    bool // the data, if nobody has it
		identities []listedIdentity
	}
	var wishes []wish
	wantID, wantData, wantKey := asked{}, asked{}, asked{}
	for _, c := range sortedByName(claims) {
		spec, was := c.tenant.Spec, had[c.tenant.UID]
		w := wish{who: tenantRef{c.tenant.UID, c.tenant.Name}}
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
		old := retired[w.data]
		w.mayHave = old.UID == w.who.UID && old.Volumes == rules.volumes && (rules.fromStart || !old.Unapproved) || // back to a name that it had
			rules.approved(w.data, w.who.UID, old) || rules.free(w.data, w.id, old)
		wishes = append(wishes, w)

		_, idTaken := ownsID[w.id]
		_, dataTaken := ownsData[w.data]
		if was == nil && (idTaken || dataTaken || !w.mayHave) {
			continue // it cannot get on the list, so it does not stand in anybody's way
		}
		wantID.add(w.id, w.who)
		if w.mayHave {
			wantData.add(w.data, w.who)
		}
		for _, i := range w.identities {
			if !rules.approvedIdentity(i, w.who.UID) {
				continue
			}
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
		reason, why := "DataTaken", wantData.refusal(w.data, w.who, ownsData)
		if _, owned := ownsData[w.data]; !owned && !w.mayHave {
			reason, why = "NeedsApproval", rules.needsApproval(w.data, w.who, retired[w.data])
		}
		if old := retired[w.data]; why == "" && old.UID != "" && old.UID != w.who.UID {
			if r := rules.nodes.notRestarted(old.Since); r != "" {
				reason, why = "WaitsForNodes", fmt.Sprintf("was stored by %s: waits until %s", tenantRef{old.UID, old.Name}, r)
			}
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
		old := retired[t.Data]
		if was != nil && was.Data == t.Data {
			t.Unapproved = was.Unapproved
		} else {
			t.Unapproved = old.Unapproved || rules.free(t.Data, t.TenantID, old)
		}
		if t.Unapproved = t.Unapproved && !rules.approved(t.Data, t.UID, old); t.Unapproved && !rules.fromStart {
			if out.why != "" {
				out.why += ". "
			}
			out.reason = "NeedsApproval"
			out.why += fmt.Sprintf("the data %q was free when the cluster was new, so it got it without an approval. "+
				"Now it %s", t.Data, rules.needsApproval(t.Data, w.who, old))
		}
		for _, i := range w.identities {
			why, keys := "", i.keys()
			if len(keys) == 0 {
				continue
			}
			if len(keys) > 1 {
				why, out.unapproved = describeKey(keys[0])+" and "+describeKey(keys[1])+" are in one entry: write one for each", true
			} else if r := wantKey.refusal(keys[0], w.who, ownsKey); r != "" {
				why = describeKey(keys[0]) + " " + r
			} else if !rules.approvedIdentity(i, w.who.UID) {
				why, out.unapproved = describeKey(keys[0])+" is not approved", true
			} else if f, ok := freed[keys[0]]; ok && f.UID != w.who.UID {
				if r := rules.nodes.notAt(f.Since); r != "" {
					why = fmt.Sprintf("%s was one of %s: waits until %s", describeKey(keys[0]), tenantRef{f.UID, f.Name}, r)
					out.waits = true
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

	// What is retired or free changes only together with the tenants.
	if prev.Version == 0 || !reflect.DeepEqual(prev.Tenants, next.Tenants) {
		next.Version++
		for k, f := range freed {
			if rules.nodes.notAt(f.Since) == "" { // nobody has to wait for that any more
				delete(freed, k)
			}
		}
		for k, who := range ownsKey {
			freed[k] = freedIdentity{k, who.UID, who.Name, next.Version}
		}
		for _, t := range next.Tenants {
			for _, i := range t.Identities {
				for _, k := range i.keys() {
					delete(freed, k)
				}
			}
		}
	}
	for _, f := range freed {
		next.Freed = append(next.Freed, f)
	}
	sort.Slice(next.Freed, func(i, j int) bool { return next.Freed[i].Identity < next.Freed[j].Identity })
	for _, t := range prev.Tenants {
		retired[t.Data] = retiredData{t.Data, t.UID, t.Name, next.Version, t.Unapproved, rules.volumes}
	}
	for _, t := range next.Tenants {
		delete(retired, t.Data)
	}
	for _, r := range retired {
		next.Retired = append(next.Retired, r)
	}
	sort.Slice(next.Retired, func(i, j int) bool { return next.Retired[i].Data < next.Retired[j].Data })
	return next, outcomes
}

// needsApproval tells what to write into the KVCacheCluster.
func (r tenantRules) needsApproval(data string, who tenantRef, old retiredData) string {
	from, note, volumes := "", "", ""
	if old.UID != "" {
		from = fmt.Sprintf("fromTenantUID: %s, freeSince: %d, ", old.UID, old.Since)
		note = fmt.Sprintf(". It was stored by %s, which is gone or uses another name now", tenantRef{old.UID, old.Name})
	}
	if r.volumes != 0 {
		volumes = fmt.Sprintf(", volumesVersion: %d", r.volumes)
		note += ". See whose data has this name on the volumes of another cluster"
		if len(r.takenOver) > 0 {
			note += ": " + strings.Join(shorten(r.takenOver), ", ")
		}
	}
	return fmt.Sprintf("needs an approval in spec.tenantData.approvals of the KVCacheCluster: "+
		"{dataName: %q, tenantUID: %s, %srecordID: %s%s}%s", data, who.UID, from, r.record, volumes, note)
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
		i := listed(id)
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
