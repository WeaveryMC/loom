package unitauthority

import (
	"testing"
	"time"
)

// T163 low: default W1 world behavior must remain FixtureWorld; custom WorldID is opt-in.
func TestWorldIDOptionDefaultAndCustom(t *testing.T) {
	for _, tc := range []struct{ name, world string }{{"default", ""}, {"custom", "w8-lab-overworld-test"}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			store, err := Open(dir, []byte("w1-world-regression"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second, WorldID: tc.world})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			if err := store.Recover(); err != nil {
				t.Fatal(err)
			}
			u1, u2 := FixedPlans(time.Now())
			want := tc.world
			if want == "" {
				want = FixtureWorld
			}
			u1.World = want
			u2.World = want
			if _, err := store.CreateUnit("authority", "world-c-u1", u1); err != nil {
				t.Fatal(err)
			}
			if _, err := store.BootstrapUnit("authority", "world-b-u1", "U1", u1.Owner); err != nil {
				t.Fatal(err)
			}
			u, err := store.GetUnit("U1")
			if err != nil {
				t.Fatal(err)
			}
			if u.World != want {
				t.Fatalf("unit world=%q want %q", u.World, want)
			}
			if u.HManifest == nil {
				t.Fatal("H manifest missing")
			}
			if err := u.HManifest.VerifyForUnit(u); err != nil {
				t.Fatalf("H manifest verify for world %q: %v", want, err)
			}
		})
	}
}
