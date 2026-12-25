// Package leader picks the one replica that does the work only one should:
// reaping, pruning and reconciling sandbox claims. Everything that work
// writes is re-checked under the session lock, so the short overlap a
// change of leader allows does no harm; the election only spares the
// replicas from doing it several times over.
package leader

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// LeaseName is the Lease the replicas contend for.
const LeaseName = "tars-orchestrator-leader"

// Timing is how long a lease lasts, how long its holder keeps trying to
// renew it and how often the others look.
type Timing struct {
	Lease, Renew, Retry time.Duration
}

// Default is the timing a deployment uses.
var Default = Timing{Lease: 15 * time.Second, Renew: 10 * time.Second, Retry: 2 * time.Second}

// Elect contends for the lease until ctx is done, when it gives the lease
// up. The function it returns says whether this replica holds it now.
func Elect(ctx context.Context, client kubernetes.Interface, namespace, identity string, logger *slog.Logger) func() bool {
	return ElectWith(ctx, client, namespace, identity, logger, Default)
}

// ElectWith is Elect with a timing of the caller's choosing.
func ElectWith(ctx context.Context, client kubernetes.Interface, namespace, identity string, logger *slog.Logger, timing Timing) func() bool {
	leading, _ := Start(ctx, client, namespace, identity, logger, timing)
	return leading
}

// Start is ElectWith for a caller that has to know when the election is
// over: released is closed once ctx is done and the lease, if this replica
// held it, has been given up. A process that exits before then leaves the
// lease to run out, and the others without a leader until it has.
func Start(ctx context.Context, client kubernetes.Interface, namespace, identity string, logger *slog.Logger, timing Timing) (leads func() bool, released <-chan struct{}) {
	if logger == nil {
		logger = slog.Default()
	}
	var leading atomic.Bool
	lock := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Name: LeaseName, Namespace: namespace},
		Client:     client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{Identity: identity},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
				Lock: lock, LeaseDuration: timing.Lease, RenewDeadline: timing.Renew, RetryPeriod: timing.Retry,
				ReleaseOnCancel: true,
				Callbacks: leaderelection.LeaderCallbacks{
					OnStartedLeading: func(context.Context) {
						leading.Store(true)
						logger.Info("this replica leads", "identity", identity)
					},
					OnStoppedLeading: func() {
						leading.Store(false)
						logger.Info("this replica no longer leads", "identity", identity)
					},
				},
			})
			if err != nil {
				logger.Error("leader election", "error", err)
				return
			}
			elector.Run(ctx) // returns when the lease is lost or ctx is done
			leading.Store(false)
			select {
			case <-ctx.Done():
			case <-time.After(timing.Retry):
			}
		}
	}()
	return leading.Load, done
}
