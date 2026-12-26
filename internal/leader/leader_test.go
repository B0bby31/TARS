package leader

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// TestOneLeads: of two replicas one leads, and when it goes the other does.
func TestOneLeads(t *testing.T) {
	client := fake.NewSimpleClientset()
	// A Lease counts its duration in whole seconds.
	timing := Timing{Lease: 2 * time.Second, Renew: time.Second, Retry: 100 * time.Millisecond}
	ctxA, stopA := context.WithCancel(context.Background())
	defer stopA()
	ctxB, stopB := context.WithCancel(context.Background())
	defer stopB()
	a := ElectWith(ctxA, client, "ns", "a", nil, timing)
	wait(t, "a to lead", a)
	b := ElectWith(ctxB, client, "ns", "b", nil, timing)
	for i := 0; i < 60; i++ { // longer than a lease lasts unrenewed
		if b() {
			t.Fatal("two replicas lead")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !a() {
		t.Fatal("the leader lost its lease with nothing wrong")
	}
	stopA()
	wait(t, "b to lead", b)
	wait(t, "a to stand down", func() bool { return !a() })
}

func wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestReleasedOnceTheLeaseIsGivenUp: whoever waits for the election to end
// finds the lease free, for the next replica to take at once.
func TestReleasedOnceTheLeaseIsGivenUp(t *testing.T) {
	client := fake.NewSimpleClientset()
	timing := Timing{Lease: 2 * time.Second, Renew: time.Second, Retry: 100 * time.Millisecond}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	leads, released := Start(ctx, client, "ns", "a", nil, timing)
	wait(t, "a to lead", leads)
	select {
	case <-released:
		t.Fatal("the election ended while its context lived")
	default:
	}
	stop()
	select {
	case <-released:
	case <-time.After(10 * time.Second):
		t.Fatal("the election did not end")
	}
	lease, err := client.CoordinationV1().Leases("ns").Get(context.Background(), LeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if holder := lease.Spec.HolderIdentity; holder != nil && *holder != "" {
		t.Fatalf("the lease is still held by %q after the election ended", *holder)
	}
	if leads() {
		t.Fatal("the replica still says it leads")
	}
}
