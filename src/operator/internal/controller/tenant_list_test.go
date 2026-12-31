// The rules by which a tenant gets its data and its identities.
package controller

import (
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// wants is a KVCacheTenant that is called like its uid. Its identities are CNs,
// or SPIFFE IDs if they have a slash, or both with a plus.
func wants(uid, id, data string, identities ...string) tenantClaim {
	t := &kvcachev1alpha1.KVCacheTenant{
		ObjectMeta: metav1.ObjectMeta{Name: uid, UID: types.UID(uid)},
		Spec:       kvcachev1alpha1.KVCacheTenantSpec{TenantID: id, DataName: data},
	}
	for _, s := range identities {
		t.Spec.AllowedIdentities = append(t.Spec.AllowedIdentities, identity(s))
	}
	return tenantClaim{tenant: t, valid: true}
}

func identity(s string) (i kvcachev1alpha1.TenantIdentity) {
	for _, part := range strings.Split(s, "+") {
		if strings.Contains(part, "/") {
			i.SpiffeID = part
		} else {
			i.CN = part
		}
	}
	return i
}

// letting reads approvals of identities like "x@A s://d/y+y@B".
func (r tenantRules) letting(s string) tenantRules {
	r.identities = append([]kvcachev1alpha1.TenantIdentityApproval{}, r.identities...)
	for _, a := range strings.Fields(s) {
		name, uid, _ := strings.Cut(a, "@")
		r.identities = append(r.identities, kvcachev1alpha1.TenantIdentityApproval{
			TenantUID: types.UID(uid), TenantIdentity: identity(name)})
	}
	return r
}

// lettingAll approves every identity that the claims ask for.
func (r tenantRules) lettingAll(claims ...tenantClaim) tenantRules {
	for _, c := range claims {
		for _, i := range c.tenant.Spec.AllowedIdentities {
			r.identities = append(r.identities, kvcachev1alpha1.TenantIdentityApproval{TenantUID: c.tenant.UID, TenantIdentity: i})
		}
	}
	return r
}

func (c tenantClaim) with(change func(*tenantClaim)) tenantClaim {
	c.tenant = c.tenant.DeepCopy()
	change(&c)
	return c
}

// approving reads approvals like "acme:B<A/3 beta:C": B may have acme, which A had
// until version 3, and C may have beta. They are for the record "R".
func approving(s string) tenantRules {
	rules := tenantRules{record: "R"}
	for _, a := range strings.Fields(s) {
		data, to, _ := strings.Cut(a, ":")
		to, from, _ := strings.Cut(to, "<")
		from, since, _ := strings.Cut(from, "/")
		version, _ := strconv.ParseInt(since, 10, 64)
		rules.approvals = append(rules.approvals, kvcachev1alpha1.TenantDataApproval{DataName: data,
			TenantUID: types.UID(to), FromTenantUID: types.UID(from), FreeSince: version, RecordID: "R"})
	}
	return rules
}

// show writes a list as "ID=data[identities] ... | data<uid of the old owner/version ...".
func show(l tenantList) string {
	var out []string
	for _, t := range l.Tenants {
		var ids []string
		for _, i := range t.Identities {
			ids = append(ids, strings.Trim(i.SpiffeID+"+"+i.CN, "+"))
		}
		out = append(out, fmt.Sprintf("%s=%s%v", t.TenantID, t.Data, ids))
	}
	if len(l.Retired) > 0 {
		out = append(out, "|")
	}
	for _, r := range l.Retired {
		out = append(out, fmt.Sprintf("%s<%s/%d", r.Data, r.UID, r.Since))
	}
	return strings.Join(out, " ")
}

// settle goes on until the list stays as it is, and returns every version of it.
func settle(t *testing.T, list tenantList, rules tenantRules, claims ...tenantClaim) ([]tenantList, map[types.UID]tenantOutcome) {
	t.Helper()
	all := []tenantList{list}
	for range [maxListSteps]int{} {
		next, outcome := nextTenantList(all[len(all)-1], claims, rules)
		if next.Version == all[len(all)-1].Version {
			return all[1:], outcome
		}
		all = append(all, next)
	}
	t.Fatalf("does not settle: %v", all)
	return nil, nil
}

type listStep struct {
	approvals string // of data
	claims    []tenantClaim
	want      string            // the last list
	says      map[string]string // by uid: a part of what its conditions say; "" for no problem
}

// checkListSteps approves the data `always` in every step, and all identities.
func checkListSteps(t *testing.T, always string, cases map[string][]listStep) {
	for name, steps := range cases {
		t.Run(name, func(t *testing.T) {
			var list tenantList
			var had []tenantClaim // an identity stays approved
			for i, s := range steps {
				versions, outcome := settle(t, list, approving(always+" "+s.approvals).lettingAll(append(s.claims, had...)...), s.claims...)
				had = append(had, s.claims...)
				if list = last(list, versions); show(list) != s.want {
					t.Errorf("step %d: %q, want %q", i, show(list), s.want)
				}
				for uid, says := range s.says {
					got := outcome[types.UID(uid)].problems()
					if (says == "") != (got == "") || !strings.Contains(got, says) {
						t.Errorf("step %d: %s is told %q, want %q", i, uid, got, says)
					}
				}
			}
			if list.Version == 0 || list.Tenants == nil || list.Retired == nil {
				t.Errorf("an empty list is not written as one: %+v", list)
			}
		})
	}
}

func TestTenantListIdentities(t *testing.T) {
	A := wants("A", "1", "", "x")
	checkListSteps(t, "1:A 2:B", map[string][]listStep{
		"two new tenants name one": {
			{"", []tenantClaim{wants("A", "1", "", "x", "a"), wants("B", "2", "", "x", "b")},
				"1=1[a] 2=2[b]", map[string]string{"A": `CN "x" is also claimed by KVCacheTenant "B"`, "B": `"A"`}},
			{"", []tenantClaim{wants("A", "1", "", "a"), wants("B", "2", "", "x", "b")},
				"1=1[a] 2=2[b x]", map[string]string{"A": "", "B": ""}},
		},
		"a later claim takes nothing away": {
			{"", []tenantClaim{A}, "1=1[x]", nil},
			{"", []tenantClaim{wants("B", "2", "", "y", "x"), A},
				"1=1[x] 2=2[y]", map[string]string{"A": "", "B": `CN "x" belongs to KVCacheTenant "A"`}},
		},
		"SPIFFE IDs come first": {
			{"", []tenantClaim{wants("B", "2", "", "y", "s://d/y", "a", "s://d/z")}, "2=2[s://d/y s://d/z a y]", nil},
		},
		"named twice by one tenant is no conflict": {
			{"", []tenantClaim{wants("A", "1", "", "x", "x", "s://d/x")}, "1=1[s://d/x x]", map[string]string{"A": ""}},
		},
		"a spec that is not valid leaves everything as it was": {
			{"", []tenantClaim{A}, "1=1[x]", nil},
			{"beta:A", []tenantClaim{wants("A", "no", "beta").with(func(c *tenantClaim) { c.valid = false }),
				wants("B", "2", "", "x")}, "1=1[x] 2=2[]", map[string]string{"B": `"A"`}},
		},
		"a new tenant that is not valid claims nothing": {
			{"1:B", []tenantClaim{A.with(func(c *tenantClaim) { c.valid = false }), wants("B", "1", "", "x")},
				"1=1[x]", map[string]string{"B": ""}},
		},
		"a tenant that is to be erased keeps its data and loses its identities": {
			{"", []tenantClaim{A}, "1=1[x]", nil},
			{"", []tenantClaim{A.with(func(c *tenantClaim) { c.tenant.Spec.DeletionPending = true })},
				"1=1[]", map[string]string{"A": ""}},
		},
		"no tenants": {{"", nil, "", nil}},
	})
}

func TestTenantListIdentityApprovals(t *testing.T) {
	A, B := wants("A", "1", "", "x"), wants("B", "2", "", "x")
	broken := func(c *tenantClaim) { c.valid = false }
	admin := func(c *tenantClaim) { c.tenant.Spec.AllowedIdentities[0].Kind = "admin" }
	type step struct {
		approved string
		claims   []tenantClaim
		want     string
		says     map[string]string
	}
	for name, steps := range map[string][]step{
		"none is listed without one": {
			{"x@A", []tenantClaim{wants("A", "1", "", "x", "y")}, "1=1[x]", map[string]string{"A": `CN "y" is not approved`}},
			{"x@A y@A", []tenantClaim{wants("A", "1", "", "x", "y")}, "1=1[x y]", map[string]string{"A": ""}},
		},
		"one that nobody asks for gives nothing": {
			{"y@A x@B x@C", []tenantClaim{A}, "1=1[]", map[string]string{"A": `CN "x" is not approved`}},
		},
		"who has none does not stand in the way": {
			{"x@B", []tenantClaim{A, B}, "1=1[] 2=2[x]", map[string]string{"A": `CN "x" belongs to KVCacheTenant "B"`, "B": ""}},
		},
		"one that is withdrawn ends, and the data stays": {
			{"x@A", []tenantClaim{A}, "1=1[x]", nil},
			{"", []tenantClaim{A}, "1=1[]", map[string]string{"A": `CN "x" is not approved`}},
		},
		// Or a tenant could keep an identity by breaking its own spec.
		"also from a tenant whose spec is not valid": {
			{"x@A", []tenantClaim{A}, "1=1[x]", nil},
			{"x@A", []tenantClaim{A.with(broken)}, "1=1[x]", nil},
			{"", []tenantClaim{A.with(broken)}, "1=1[]", nil},
		},
		"the owner keeps it when another one is approved as well": {
			{"x@A", []tenantClaim{A, B}, "1=1[x] 2=2[]", nil},
			{"x@A x@B", []tenantClaim{A, B}, "1=1[x] 2=2[]", map[string]string{"A": "", "B": `belongs to KVCacheTenant "A"`}},
			{"x@B", []tenantClaim{A, B}, "1=1[] 2=2[x]", map[string]string{"A": `belongs to KVCacheTenant "B"`, "B": ""}},
		},
		"two at once": {
			{"x@A x@B", []tenantClaim{A, B}, "1=1[] 2=2[]", map[string]string{"A": `is also claimed by KVCacheTenant "B"`, "B": `"A"`}},
		},
		"it is for all of the entry": {
			{"x@A", []tenantClaim{A.with(admin)}, "1=1[]", map[string]string{"A": "is not approved"}},
			{"x@A", []tenantClaim{wants("A", "1", "", "s://d/x")}, "1=1[]", map[string]string{"A": "is not approved"}},
		},
		// A node lets in a certificate that has either name. Who withdraws one of them
		// must see that the other one is still there.
		"an entry with two names is not approved, whatever the cluster says": {
			{"s://d/x@A x@A s://d/x+x@A", []tenantClaim{wants("A", "1", "", "s://d/x+x")}, "1=1[]",
				map[string]string{"A": `spiffe "s://d/x" and CN "x" are in one entry: write one for each`}},
			{"s://d/x@A x@A", []tenantClaim{wants("A", "1", "", "s://d/x", "x")}, "1=1[s://d/x x]", map[string]string{"A": ""}},
			{"x@A", []tenantClaim{wants("A", "1", "", "s://d/x", "x")}, "1=1[x]", map[string]string{"A": `spiffe "s://d/x" is not approved`}},
			{"s://d/x+x@A x@B", []tenantClaim{wants("A", "1", "", "s://d/x+x"), B}, "1=1[] 2=2[x]", map[string]string{"B": ""}},
		},
		"a new tenant of the same name is another one": {
			{"x@A", []tenantClaim{A}, "1=1[x]", nil},
			{"x@A", []tenantClaim{wants("A2", "4", "", "x")}, "4=4[] | 1<A/2", map[string]string{"A2": "is not approved"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var list tenantList
			for i, s := range steps {
				versions, outcome := settle(t, list, approving("1:A 2:B 4:A2").letting(s.approved), s.claims...)
				if list = last(list, versions); show(list) != s.want {
					t.Errorf("step %d: %q, want %q", i, show(list), s.want)
				}
				for uid, says := range s.says {
					got := outcome[types.UID(uid)].problems()
					if (says == "") != (got == "") || !strings.Contains(got, says) {
						t.Errorf("step %d: %s is told %q, want %q", i, uid, got, says)
					}
				}
			}
		})
	}
	// Somebody has edited the record, and the spec does not replace what is in it.
	odd := tenantList{Version: 1, Tenants: []listedTenant{{TenantID: "1", Data: "1", UID: "A", Name: "A", Identities: []listedIdentity{{Kind: "tenant"}, {CN: "x", Kind: "tenant"}}}}}
	if versions, _ := settle(t, odd, approving("").letting("x@A"), A.with(broken)); show(last(odd, versions)) != "1=1[x]" {
		t.Errorf("an entry without a name: %v", versions)
	}
	// "tenant" is what an entry without a kind means.
	rules := approving("1:A").letting("x@A")
	rules.identities[0].Kind = "tenant"
	if versions, _ := settle(t, tenantList{}, rules, A); show(last(tenantList{}, versions)) != "1=1[x]" {
		t.Errorf("%v", versions)
	}
}

func TestTenantListData(t *testing.T) {
	A := wants("A", "1", "acme", "x")
	checkListSteps(t, "", map[string][]listStep{
		"every name has to be approved": {
			{"", []tenantClaim{A, wants("B", "0AF", "")}, "", map[string]string{
				"A": `the data "acme" needs an approval in spec.tenantData.approvals of the KVCacheCluster: ` +
					`{dataName: "acme", tenantUID: A, recordID: R}`,
				"B": `{dataName: "0af", tenantUID: B, recordID: R}`}},
			{"acme:A 0af:B", []tenantClaim{A, wants("B", "0AF", "")}, "1=acme[x] 0af=0af[]", map[string]string{"A": "", "B": ""}},
			// The approvals can go.
			{"", []tenantClaim{A, wants("B", "0AF", "")}, "1=acme[x] 0af=0af[]", map[string]string{"A": "", "B": ""}},
		},
		"an approval is for one name and one tenant": {
			{"acme:B beta:A Acme:A acme:A<B acme:A</1", []tenantClaim{A}, "", map[string]string{"A": "needs an approval"}},
		},
		"two approvals for one name": {
			{"acme:A acme:B", []tenantClaim{A, wants("B", "2", "acme", "y")},
				"", map[string]string{"A": `"acme" is also claimed by KVCacheTenant "B"`, "B": `"A"`}},
		},
		// Whoever may create a KVCacheTenant could otherwise keep others from being served.
		"who has no approval does not stand in the way": {
			{"acme:A", []tenantClaim{A, wants("B", "1", "acme", "x"), wants("C", "3", "acme", "x")},
				"1=acme[x]", map[string]string{"A": "", "B": `tenantID 1 belongs to KVCacheTenant "A"; the data "acme" belongs to`,
					"C": `the data "acme" belongs to KVCacheTenant "A"`}},
			{"beta:D", []tenantClaim{wants("A", "1", "beta", "x"), wants("D", "4", "beta")},
				"1=acme[x] 4=beta[]", map[string]string{"A": `still uses "acme"`, "D": ""}},
		},
		"nor who can get no ID, or no data": {
			{"acme:A", []tenantClaim{wants("A", "1", "acme")}, "1=acme[]", nil},
			{"beta:B acme:C 4:D", []tenantClaim{wants("A", "1", "acme"), wants("B", "1", "beta", "x"),
				wants("C", "4", "acme", "x"), wants("D", "4", "", "x")}, "1=acme[] 4=4[x]", map[string]string{"D": ""}},
		},
		"an approval takes nothing from the tenant that has the data": {
			{"acme:A", []tenantClaim{A}, "1=acme[x]", nil},
			{"acme:B acme:B<A acme:B<A/1 acme:B<A/2", []tenantClaim{A, wants("B", "2", "acme", "y")},
				"1=acme[x]", map[string]string{"A": "", "B": `"acme" belongs to KVCacheTenant "A"`}},
		},
		"data can be called like the ID of another tenant": {
			{"acme:A 1:B", []tenantClaim{A, wants("B", "2", "1", "y")}, "1=acme[x] 2=1[y]", map[string]string{"A": "", "B": ""}},
		},
		"a tenant ID belongs to one tenant": {
			{"acme:A", []tenantClaim{A}, "1=acme[x]", nil},
			{"beta:B", []tenantClaim{A, wants("B", "1", "beta", "y")},
				"1=acme[x]", map[string]string{"A": "", "B": `tenantID 1 belongs to KVCacheTenant "A"`}},
		},
		"two new tenants name one tenant ID": {
			{"acme:A beta:B", []tenantClaim{A, wants("B", "1", "beta", "y")},
				"", map[string]string{"A": `tenantID 1 is also claimed by KVCacheTenant "B"`, "B": `"A"`}},
		},
		"a new tenant of the same name does not get the data of the deleted one": {
			{"acme:A", []tenantClaim{A}, "1=acme[x]", nil},
			{"acme:A", nil, "| acme<A/2", nil},
			{"acme:A acme:A2 acme:A2<A acme:A2<A/1 acme:A2<B/2", []tenantClaim{wants("A2", "1", "acme", "x")}, "| acme<A/2",
				map[string]string{"A2": `{dataName: "acme", tenantUID: A2, fromTenantUID: A, freeSince: 2, recordID: R}. ` +
					`It was stored by KVCacheTenant "A"`}},
			{"acme:A2<A/2", []tenantClaim{wants("A2", "1", "acme", "x")}, "1=acme[x]", map[string]string{"A2": ""}},
		},
		// A has it, then B, then A again. What was approved first does not count again.
		"an approval is used once": {
			{"acme:A", []tenantClaim{wants("A", "1", "acme")}, "1=acme[]", nil},
			{"o:A", []tenantClaim{wants("A", "1", "o")}, "1=o[] | acme<A/2", nil},
			{"acme:B<A/2", []tenantClaim{wants("A", "1", "o"), wants("B", "2", "acme")}, "1=o[] 2=acme[]", nil},
			{"p:B", []tenantClaim{wants("A", "1", "o"), wants("B", "2", "p")}, "1=o[] 2=p[] | acme<B/4", nil},
			{"acme:A<B/4", []tenantClaim{wants("A", "1", "acme"), wants("B", "2", "p")}, "1=acme[] 2=p[] | o<A/5", nil},
			{"", []tenantClaim{wants("A", "1", "o"), wants("B", "2", "p")}, "1=o[] 2=p[] | acme<A/6", nil},
			{"acme:A acme:B<A/2 acme:A<B/4", []tenantClaim{wants("A", "1", "o"), wants("B", "2", "acme")},
				"1=o[] 2=p[] | acme<A/6", map[string]string{"B": "freeSince: 6"}},
		},
		"two tenants that may take over the same data get nothing": {
			{"acme:A", []tenantClaim{A}, "1=acme[x]", nil},
			{"", nil, "| acme<A/2", nil},
			{"acme:B<A/2 acme:C<A/2", []tenantClaim{wants("B", "2", "acme"), wants("C", "3", "acme")},
				"| acme<A/2", map[string]string{"B": `"C"`, "C": `"B"`}},
			{"acme:B<A/2", []tenantClaim{wants("B", "2", "acme"), wants("C", "3", "acme")},
				"2=acme[]", map[string]string{"B": "", "C": `"B"`}},
		},
		"another name for the data": {
			{"1:A", []tenantClaim{wants("A", "1", "", "x")}, "1=1[x]", nil},
			{"acme:A", []tenantClaim{A}, "1=acme[x] | 1<A/2", map[string]string{"A": ""}},
			// A field that gets lost must not change what clients see.
			{"", []tenantClaim{wants("A", "1", "", "x")}, "1=acme[x] | 1<A/2", map[string]string{"A": ""}},
			{"", []tenantClaim{wants("A", "1", "1", "x")}, "1=1[x] | acme<A/3", map[string]string{"A": ""}},
			{"", []tenantClaim{wants("A", "7", "", "x")}, "7=1[x] | acme<A/3", map[string]string{"A": ""}},
		},
		// Also what the tenant asks for besides that is not held up.
		"a refused change of the name leaves the rest in force": {
			{"acme:A beta:B", []tenantClaim{A, wants("B", "2", "beta", "y")}, "1=acme[x] 2=beta[y]", nil},
			{"", []tenantClaim{wants("A", "2", "beta", "z"), wants("B", "2", "beta", "y")},
				"1=acme[z] 2=beta[y]", map[string]string{"A": `still uses "acme"`, "B": ""}},
			{"", []tenantClaim{wants("A", "3", "gamma", "z"), wants("B", "2", "beta", "y")},
				"3=acme[z] 2=beta[y]", map[string]string{"A": `still uses "acme" as tenant 3`, "B": ""}},
		},
	})
}

func TestApprovalsAreForOneRecord(t *testing.T) {
	A := wants("A", "1", "acme", "x")
	for record, want := range map[string]string{"R": "1=acme[x]", "R2": "", "": ""} {
		rules := approving("acme:A").letting("x@A")
		rules.record = record
		versions, outcome := settle(t, tenantList{}, rules, A)
		if got := show(last(tenantList{}, versions)); got != want {
			t.Errorf("record %q: %q", record, got)
		}
		if got := outcome["A"].problems(); want == "" && !strings.Contains(got, "recordID: "+record+"}") {
			t.Errorf("record %q: %q", record, got)
		}
	}
	// Not even two empty ones.
	rules := tenantRules{approvals: []kvcachev1alpha1.TenantDataApproval{{DataName: "acme", TenantUID: "A"}}}
	if versions, _ := settle(t, tenantList{}, rules, A); show(last(tenantList{}, versions)) != "" {
		t.Errorf("%v", versions)
	}
}

func last(list tenantList, versions []tenantList) tenantList {
	if len(versions) > 0 {
		return versions[len(versions)-1]
	}
	return list
}

// Nodes learn of a list at different times. If an identity went from one tenant
// to another in a single step, it would stand for both.
func TestAnIdentityMovesThroughAListWithoutIt(t *testing.T) {
	A, B := wants("A", "1", "", "x"), wants("B", "2", "", "y", "x")
	first, _ := settle(t, tenantList{}, approving("1:A 2:B").letting("x@A y@B"), A, B)
	for name, then := range map[string]func() []tenantList{
		"given up": func() []tenantList {
			versions, _ := settle(t, first[0], approving("").letting("x@A x@B y@B"), wants("A", "1", ""), B)
			return versions
		},
		"withdrawn and approved for the other one at once": func() []tenantList {
			versions, _ := settle(t, first[0], approving("").letting("x@B y@B"), A, B)
			return versions
		},
	} {
		v := then()
		if show(first[0]) != "1=1[x] 2=2[y]" || len(v) != 2 || show(v[0]) != "1=1[] 2=2[y]" || show(v[1]) != "1=1[] 2=2[x y]" {
			t.Errorf("%s: %v, then %v", name, first, v)
		}
	}
}

// Whatever people write, in whatever order, and wherever the operator stops.
func TestTenantListAlwaysHolds(t *testing.T) {
	for seed := int64(0); seed < 3000; seed++ {
		rnd := rand.New(rand.NewSource(seed))
		pick := func(from ...string) string { return from[rnd.Intn(len(from))] }
		list, claims, born := tenantList{}, []tenantClaim{}, 0
		for step := 0; step < 12; step++ {
			switch n := len(claims); {
			case n == 0 || (n < 4 && rnd.Intn(3) == 0):
				born++
				claims = append(claims, wants(fmt.Sprint("u", born), pick("1", "2", "3"), pick("", "d", "e", "1"), pick("x", "y"), pick("y", "z")))
			case rnd.Intn(3) == 0:
				i := rnd.Intn(n)
				claims = append(claims[:i:i], claims[i+1:]...)
			default:
				i := rnd.Intn(n)
				old := claims[i].tenant
				claims[i] = wants(string(old.UID), pick(old.Spec.TenantID, "1", "2"), pick(old.Spec.DataName, "", "d"), pick("x", "y", "z"))
				claims[i].valid = rnd.Intn(5) > 0
			}
			var approvals []string
			for n := rnd.Intn(12); n > 0; n-- {
				approvals = append(approvals, fmt.Sprintf("%s:u%d", pick("1", "2", "3", "d", "e"), 1+rnd.Intn(born)))
				if k := len(list.Retired); k > 0 && rnd.Intn(2) == 0 {
					x := list.Retired[rnd.Intn(k)]
					approvals = append(approvals, fmt.Sprintf("%s:u%d<%s/%d", x.Data, 1+rnd.Intn(born), x.UID, x.Since-int64(rnd.Intn(4)/3)))
				}
			}
			var identities []string
			for n := rnd.Intn(20); n > 0; n-- {
				identities = append(identities, fmt.Sprintf("%s@u%d", pick("x", "y", "z"), 1+rnd.Intn(born)))
			}
			rules := approving(strings.Join(approvals, " ")).letting(strings.Join(identities, " "))
			for range [maxListSteps]int{} {
				shuffled := append([]tenantClaim{}, claims...)
				rnd.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
				next, outcomes := nextTenantList(list, shuffled, rules)
				if again, _ := nextTenantList(list, claims, rules); show(again) != show(next) {
					t.Fatalf("seed %d: the order decides: %q or %q", seed, show(again), show(next))
				}
				checkStep(t, seed, list, next, claims, rules)
				var others []tenantClaim // without what waits for an approval
				for _, c := range claims {
					if o := outcomes[c.tenant.UID]; o.data == "" && o.reason == "NeedsApproval" {
						continue
					}
					others = append(others, c.with(func(c *tenantClaim) {
						c.tenant.Spec.AllowedIdentities = slices.DeleteFunc(c.tenant.Spec.AllowedIdentities,
							func(i kvcachev1alpha1.TenantIdentity) bool { return !isApproved(rules, c.tenant.UID, i.CN) })
					}))
				}
				if without, _ := nextTenantList(list, others, rules); show(without) != show(next) {
					t.Fatalf("seed %d: without an approval, but not without effect: %q or %q", seed, show(without), show(next))
				}
				done := next.Version == list.Version
				list = next
				if done || rnd.Intn(4) == 0 { // the operator may stop between two versions
					break
				}
			}
		}
	}
}

func isApproved(rules tenantRules, uid types.UID, cn string) bool {
	return slices.ContainsFunc(rules.identities, func(a kvcachev1alpha1.TenantIdentityApproval) bool {
		return a.TenantUID == uid && a.CN == cn
	})
}

func checkStep(t *testing.T, seed int64, before, after tenantList, claims []tenantClaim, rules tenantRules) {
	t.Helper()
	type owners struct {
		ids, data, keys, retired map[string]types.UID
		since                    map[string]int64
	}
	read := func(l tenantList) owners {
		o := owners{map[string]types.UID{}, map[string]types.UID{}, map[string]types.UID{}, map[string]types.UID{}, map[string]int64{}}
		put := func(m map[string]types.UID, k string, uid types.UID) {
			if was, ok := m[k]; ok && was != uid {
				t.Fatalf("seed %d: %q has two owners in %q", seed, k, show(l))
			}
			m[k] = uid
		}
		for _, x := range l.Tenants {
			put(o.ids, x.TenantID, x.UID)
			put(o.data, x.Data, x.UID)
			for _, i := range x.Identities {
				for _, k := range i.keys() {
					put(o.keys, k, x.UID)
				}
			}
		}
		for _, r := range l.Retired {
			put(o.data, r.Data, r.UID) // neither listed twice, nor for a tenant and retired
			o.retired[r.Data], o.since[r.Data] = r.UID, r.Since
		}
		return o
	}
	b, a := read(before), read(after)
	asks := map[types.UID]tenantClaim{}
	for _, c := range claims {
		asks[c.tenant.UID] = c
	}
	fail := func(what string) {
		t.Fatalf("seed %d: %s\nbefore %q\nafter  %q\nclaims %+v\nrules %+v", seed, what, show(before), show(after),
			sortedClaims(claims), rules)
	}
	for k, uid := range a.keys {
		if !isApproved(rules, uid, strings.TrimPrefix(k, "CN ")) {
			fail(k + " is listed without an approval")
		}
		if was, ok := b.keys[k]; ok && was != uid {
			fail(k + " moved in one step")
		}
	}
	for d, uid := range a.data {
		was, known := b.data[d]
		if known && was == uid {
			continue
		}
		approved := false
		for _, p := range rules.approvals {
			approved = approved || (p.DataName == d && p.TenantUID == uid && p.FromTenantUID == was && p.FreeSince == b.since[d])
		}
		if !approved {
			fail("the data " + d + " got an owner without an approval")
		}
		if known && b.retired[d] != was {
			fail("the data " + d + " was taken from a tenant that had it")
		}
	}
	for d, uid := range a.retired {
		if want := map[bool]int64{true: b.since[d], false: after.Version}[b.retired[d] == uid]; a.since[d] != want || after.Version == before.Version && b.retired[d] != uid {
			fail(fmt.Sprint("the data ", d, " is said to be free since ", a.since[d]))
		}
	}
	for d := range b.data {
		if _, ok := a.data[d]; !ok {
			fail("nobody knows any more whose data " + d + " is")
		}
	}
	for _, x := range before.Tenants { // who had something, and still asks for it, keeps it
		c, ok := asks[x.UID]
		if !ok {
			continue
		}
		if c.valid && c.tenant.Spec.TenantID == x.TenantID && a.ids[x.TenantID] != x.UID {
			fail(string(x.UID) + " lost its ID")
		}
		if c.valid && (c.tenant.Spec.DataName == "" || c.tenant.Spec.DataName == x.Data) && a.data[x.Data] != x.UID {
			fail(string(x.UID) + " lost its data")
		}
		for _, i := range x.Identities {
			keep := !c.valid
			for _, w := range c.tenant.Spec.AllowedIdentities {
				keep = keep || w.CN == i.CN
			}
			keep = keep && isApproved(rules, x.UID, i.CN)
			if keep != (a.keys["CN "+i.CN] == x.UID) {
				fail(string(x.UID) + " and " + i.CN)
			}
		}
	}
}

func sortedClaims(claims []tenantClaim) []string {
	var out []string
	for _, c := range claims {
		out = append(out, fmt.Sprintf("%s valid=%t %+v", c.tenant.UID, c.valid, c.tenant.Spec))
	}
	sort.Strings(out)
	return out
}
