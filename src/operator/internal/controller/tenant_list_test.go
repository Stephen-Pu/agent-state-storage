// The rules by which a tenant gets its data and its identities.
package controller

import (
	"fmt"
	"math/rand"
	"sort"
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
		var i kvcachev1alpha1.TenantIdentity
		for _, part := range strings.Split(s, "+") {
			if strings.Contains(part, "/") {
				i.SpiffeID = part
			} else {
				i.CN = part
			}
		}
		t.Spec.AllowedIdentities = append(t.Spec.AllowedIdentities, i)
	}
	return tenantClaim{tenant: t, valid: true}
}

func (c tenantClaim) with(change func(*tenantClaim)) tenantClaim {
	c.tenant = c.tenant.DeepCopy()
	change(&c)
	return c
}

func takeover(from string) func(*tenantClaim) {
	return func(c *tenantClaim) { c.tenant.Spec.TakeoverDataFrom = types.UID(from) }
}

// show writes a list as "ID=data[identities] ... | data<-uid of the old owner ...".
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
		out = append(out, fmt.Sprintf("%s<-%s", r.Data, r.UID))
	}
	return strings.Join(out, " ")
}

// settle goes on until the list stays as it is, and returns every version of it.
func settle(t *testing.T, list tenantList, claims ...tenantClaim) ([]tenantList, map[types.UID]tenantOutcome) {
	t.Helper()
	all := []tenantList{list}
	for range [maxListSteps]int{} {
		next, outcome := nextTenantList(all[len(all)-1], claims)
		if next.Version == all[len(all)-1].Version {
			return all[1:], outcome
		}
		all = append(all, next)
	}
	t.Fatalf("does not settle: %v", all)
	return nil, nil
}

func TestTenantListRules(t *testing.T) {
	type step struct {
		claims []tenantClaim
		want   string            // the last list
		says   map[string]string // by uid: a part of what its conditions say; "" for no problem
	}
	A := wants("A", "1", "acme", "x")
	for name, steps := range map[string][]step{
		"data is called like the tenant ID unless the spec names it": {
			{[]tenantClaim{wants("A", "0AF", "", "x"), wants("B", "2", "beta", "y", "s://d/y", "s://d/z+z")},
				"0af=0af[x] 2=beta[s://d/y s://d/z+z y]", map[string]string{"A": "", "B": ""}},
		},
		"an identity that two new tenants name goes to neither": {
			{[]tenantClaim{wants("A", "1", "", "x", "a"), wants("B", "2", "", "x", "b")},
				"1=1[a] 2=2[b]", map[string]string{"A": `CN "x" is also claimed by KVCacheTenant "B"`, "B": `"A"`}},
			{[]tenantClaim{wants("A", "1", "", "a"), wants("B", "2", "", "x", "b")},
				"1=1[a] 2=2[b x]", map[string]string{"A": "", "B": ""}},
		},
		"a later claim does not take an identity away": {
			{[]tenantClaim{A}, "1=acme[x]", nil},
			{[]tenantClaim{wants("B", "2", "", "y", "x"), A},
				"1=acme[x] 2=2[y]", map[string]string{"A": "", "B": `CN "x" belongs to KVCacheTenant "A"`}},
		},
		"an identity with two names needs both": {
			{[]tenantClaim{wants("A", "1", "", "s://d/x+x")}, "1=1[s://d/x+x]", nil},
			{[]tenantClaim{wants("A", "1", "", "s://d/x+x"), wants("B", "2", "", "s://d/y+x", "s://d/x")},
				"1=1[s://d/x+x] 2=2[]", map[string]string{"A": "", "B": "spiffe"}},
		},
		"named twice by one tenant is no conflict": {
			{[]tenantClaim{wants("A", "1", "", "x", "x", "s://d/x+x")}, "1=1[s://d/x+x x]", map[string]string{"A": ""}},
		},
		"data that two new tenants name goes to neither": {
			{[]tenantClaim{A, wants("B", "2", "acme", "y")},
				"", map[string]string{"A": `"acme" is also claimed by KVCacheTenant "B"`, "B": `"A"`}},
		},
		"data of another tenant is refused": {
			{[]tenantClaim{A}, "1=acme[x]", nil},
			{[]tenantClaim{A, wants("B", "2", "acme", "y").with(takeover("A"))},
				"1=acme[x]", map[string]string{"A": "", "B": `"acme" belongs to KVCacheTenant "A"`}},
		},
		"data can be called like the ID of another tenant": {
			{[]tenantClaim{A, wants("B", "2", "1", "y")}, "1=acme[x] 2=1[y]", map[string]string{"A": "", "B": ""}},
		},
		"a tenant ID belongs to one tenant": {
			{[]tenantClaim{A}, "1=acme[x]", nil},
			{[]tenantClaim{A, wants("B", "1", "beta", "y")},
				"1=acme[x]", map[string]string{"A": "", "B": `tenantID 1 belongs to KVCacheTenant "A"`}},
		},
		"a new tenant of the same name does not get the data of the deleted one": {
			{[]tenantClaim{A}, "1=acme[x]", nil},
			{nil, "| acme<-A", nil},
			{[]tenantClaim{wants("A2", "1", "acme", "x")},
				"| acme<-A", map[string]string{"A2": "takeoverDataFrom: A"}},
			{[]tenantClaim{wants("A2", "1", "acme", "x").with(takeover("B"))},
				"| acme<-A", map[string]string{"A2": "takeoverDataFrom: A"}},
			{[]tenantClaim{wants("A2", "1", "acme", "x").with(takeover("A"))},
				"1=acme[x]", map[string]string{"A2": ""}},
			{nil, "| acme<-A2", nil},
		},
		"replaced at once": {
			{[]tenantClaim{A}, "1=acme[x]", nil},
			{[]tenantClaim{wants("A2", "1", "acme", "x")}, "| acme<-A", map[string]string{"A2": "takeoverDataFrom: A"}},
		},
		"two tenants that take over the same data get nothing": {
			{[]tenantClaim{A}, "1=acme[x]", nil},
			{[]tenantClaim{wants("B", "2", "acme").with(takeover("A")), wants("C", "3", "acme").with(takeover("A"))},
				"| acme<-A", map[string]string{"B": `"C"`, "C": `"B"`}},
		},
		"another name for the data": {
			{[]tenantClaim{wants("A", "1", "", "x")}, "1=1[x]", nil},
			{[]tenantClaim{A}, "1=acme[x] | 1<-A", map[string]string{"A": ""}},
			// A field that gets lost must not change what clients see.
			{[]tenantClaim{wants("A", "1", "", "x")}, "1=acme[x] | 1<-A", map[string]string{"A": ""}},
			{[]tenantClaim{wants("A", "1", "1", "x")}, "1=1[x] | acme<-A", map[string]string{"A": ""}},
			{[]tenantClaim{wants("A", "7", "", "x")}, "7=1[x] | acme<-A", map[string]string{"A": ""}},
		},
		"a refused change of the name leaves the rest in force": {
			{[]tenantClaim{A, wants("B", "2", "beta", "y")}, "1=acme[x] 2=beta[y]", nil},
			{[]tenantClaim{wants("A", "2", "beta", "z"), wants("B", "2", "beta", "y")},
				"1=acme[z] 2=beta[y]", map[string]string{"A": `still uses "acme"`, "B": ""}},
		},
		"a spec that is not valid leaves everything as it was": {
			{[]tenantClaim{A}, "1=acme[x]", nil},
			{[]tenantClaim{wants("A", "no", "beta").with(func(c *tenantClaim) { c.valid = false }),
				wants("B", "2", "", "x")}, "1=acme[x] 2=2[]", map[string]string{"B": `"A"`}},
		},
		"a new tenant that is not valid claims nothing": {
			{[]tenantClaim{A.with(func(c *tenantClaim) { c.valid = false }), wants("B", "2", "acme", "x")},
				"2=acme[x]", map[string]string{"B": ""}},
		},
		"a tenant that is to be erased keeps its data and loses its identities": {
			{[]tenantClaim{A}, "1=acme[x]", nil},
			{[]tenantClaim{A.with(func(c *tenantClaim) { c.tenant.Spec.DeletionPending = true })},
				"1=acme[]", map[string]string{"A": ""}},
		},
		"no tenants": {{nil, "", nil}},
	} {
		t.Run(name, func(t *testing.T) {
			var list tenantList
			for i, s := range steps {
				versions, outcome := settle(t, list, s.claims...)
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

func last(list tenantList, versions []tenantList) tenantList {
	if len(versions) > 0 {
		return versions[len(versions)-1]
	}
	return list
}

// Nodes learn of a list at different times. If an identity went from one tenant
// to another in a single step, it would stand for both.
func TestAnIdentityMovesThroughAListWithoutIt(t *testing.T) {
	versions, _ := settle(t, tenantList{}, wants("A", "1", "", "x"), wants("B", "2", "", "y"))
	versions, _ = settle(t, versions[0], wants("A", "1", ""), wants("B", "2", "", "y", "x"))
	if len(versions) != 2 || show(versions[0]) != "1=1[] 2=2[y]" || show(versions[1]) != "1=1[] 2=2[x y]" {
		t.Errorf("versions %v", versions)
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
				if born > 1 {
					takeover(fmt.Sprint("u", 1+rnd.Intn(born-1)))(&claims[i])
				}
			}
			for range [maxListSteps]int{} {
				shuffled := append([]tenantClaim{}, claims...)
				rnd.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
				next, _ := nextTenantList(list, shuffled)
				if again, _ := nextTenantList(list, claims); show(again) != show(next) {
					t.Fatalf("seed %d: the order decides: %q or %q", seed, show(again), show(next))
				}
				checkStep(t, seed, list, next, claims)
				done := next.Version == list.Version
				list = next
				if done || rnd.Intn(4) == 0 { // the operator may stop between two versions
					break
				}
			}
		}
	}
}

func checkStep(t *testing.T, seed int64, before, after tenantList, claims []tenantClaim) {
	t.Helper()
	type owners struct{ ids, data, keys, retired map[string]types.UID }
	read := func(l tenantList) owners {
		o := owners{map[string]types.UID{}, map[string]types.UID{}, map[string]types.UID{}, map[string]types.UID{}}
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
			o.retired[r.Data] = r.UID
		}
		return o
	}
	b, a := read(before), read(after)
	asks := map[types.UID]tenantClaim{}
	for _, c := range claims {
		asks[c.tenant.UID] = c
	}
	fail := func(what string) {
		t.Fatalf("seed %d: %s\nbefore %q\nafter  %q\nclaims %+v", seed, what, show(before), show(after), sortedClaims(claims))
	}
	for k, uid := range a.keys {
		if was, ok := b.keys[k]; ok && was != uid {
			fail(k + " moved in one step")
		}
	}
	for d, uid := range a.data {
		was, ok := b.data[d]
		if ok && was != uid && (b.retired[d] != was || asks[uid].tenant.Spec.TakeoverDataFrom != was) {
			fail("the data " + d + " changed its owner without a takeover")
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
