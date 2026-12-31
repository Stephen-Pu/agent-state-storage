package controller

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

type sampleCall struct {
	tenantCall
	Today  *string `json:"today"`
	ByList *string `json:"by_list"`
	Result string  `json:"result"`
}

func readCalls(t *testing.T) (tenantList, []sampleCall) {
	t.Helper()
	raw, err := os.ReadFile("testdata/calls.json")
	if err != nil {
		t.Fatal(err)
	}
	var sample struct {
		List  json.RawMessage `json:"list"`
		Calls []sampleCall    `json:"calls"`
	}
	if err := json.Unmarshal(raw, &sample); err != nil {
		t.Fatal(err)
	}
	list, err := parseTenantList(string(sample.List))
	if err != nil {
		t.Fatal(err)
	}
	return list, sample.Calls
}

// The tests of the node read the same file: with a real node and real certificates for
// the session API, and with the comparison itself for both.
func TestCallsGetWhatTheNodesDo(t *testing.T) {
	list, calls := readCalls(t)
	if len(calls) == 0 {
		t.Fatal("no calls")
	}
	for _, c := range calls {
		want := callVerdict{Result: c.Result, Today: c.Today, ByList: c.ByList}
		if got := list.judge(c.tenantCall); !reflect.DeepEqual(got, want) {
			g, _ := json.Marshal(got)
			w, _ := json.Marshal(want)
			t.Errorf("%+v: %s, want %s", c.tenantCall, g, w)
		}
	}
}

// Somebody has edited the record. A node refuses such an identity.
func TestAnIdentityOfTwoTenantsIsRefused(t *testing.T) {
	for _, id := range []listedIdentity{{CN: "x"}, {SpiffeID: "spiffe://d/x"}} {
		list := tenantList{Version: 1, Tenants: []listedTenant{
			{TenantID: "1", Data: "x", UID: "a", Identities: []listedIdentity{id}},
			{TenantID: "2", Data: "y", UID: "b", Identities: []listedIdentity{id}}}}
		c := tenantCall{API: "session", CN: "x"}
		if id.SpiffeID != "" {
			c.SpiffeIDs = []string{id.SpiffeID}
		}
		if got := list.judge(c); got.Result != callRefused || got.ByList != nil {
			t.Errorf("%+v: %+v", id, got)
		}
		list.Tenants[1].Identities = nil
		if got := list.judge(c); got.Result != callSame {
			t.Errorf("%+v, listed once: %+v", id, got)
		}
	}
}

func TestTenantInSpiffeID(t *testing.T) {
	raw, err := os.ReadFile("testdata/calls.json")
	var sample struct {
		Tenants map[string]string `json:"tenant_in_spiffe_id"`
	}
	if err != nil || json.Unmarshal(raw, &sample) != nil || len(sample.Tenants) == 0 {
		t.Fatal("no sample", err)
	}
	for id, want := range sample.Tenants {
		if got := tenantInSpiffeID(id); got != want {
			t.Errorf("%s: %q, want %q", id, got, want)
		}
	}
}
