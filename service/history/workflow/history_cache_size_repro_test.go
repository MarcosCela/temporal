package workflow

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	runtimemetrics "runtime/metrics"
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/limiter"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// maxHeapPerChargedByte is how much more heap than charged an entry may retain before the test fails.
const maxHeapPerChargedByte = 2.0

// TestHistoryCacheSizeRepro shows that with history.cacheSizeBasedLimit=true the history cache
// charges an entry much less than the heap the entry retains.
//
// For each workflow shape it loads mutable states the way the cache does on a miss, then compares:
//   - charged: ContextImpl.ApproximateSize(), the size the cache stores for the entry
//   - retained: live heap growth per entry after GC
//
// It fails if retained is more than 2x charged, and is skipped unless HISTORY_CACHE_SIZE_REPRO=1:
//
//	HISTORY_CACHE_SIZE_REPRO=1 go test -tags test_dep ./service/history/workflow/ -run TestHistoryCacheSizeRepro -v -count=1
//
// It does not use the LRU or measure total process heap.
func TestHistoryCacheSizeRepro(t *testing.T) {
	if os.Getenv("HISTORY_CACHE_SIZE_REPRO") != "1" {
		t.Skip("expected to fail; set HISTORY_CACHE_SIZE_REPRO=1 to run")
	}
	controller := gomock.NewController(t)
	config := tests.NewDynamicConfig()
	config.HistoryCacheLimitSizeBased = true // what history.cacheSizeBasedLimit=true sets
	shardContext := shard.NewTestContext(controller, &persistencespb.ShardInfo{ShardId: 1, RangeId: 1}, config)
	registry := hsm.NewRegistry()
	if err := RegisterStateMachine(registry); err != nil {
		t.Fatal(err)
	}
	shardContext.SetStateMachineRegistry(registry)
	shardContext.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("active").AnyTimes()
	shardContext.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	shardContext.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(gomock.Any(), gomock.Any()).Return("active").AnyTimes()

	shapes := []struct {
		name          string
		n             int // states held while measuring
		activities    int
		timers        int
		heartbeatSize int // bytes of heartbeat details of each activity
	}{
		{name: "200 activities", n: 50, activities: 200},
		{name: "500 timers", n: 50, timers: 500},
		{name: "1 activity, 256 KiB heartbeat", n: 20, activities: 1, heartbeatSize: 256 << 10},
	}
	t.Logf("%-30s %12s %12s %8s", "shape", "charged B", "heap B", "heap/charged")
	// One limiter for all contexts, as the cache shares one across its entries.
	paginationLimiter := limiter.NewKeyedBytesLimiter()
	var failed []string
	for _, shape := range shapes {
		held := make([]*ContextImpl, 0, shape.n)
		before := liveHeap()
		for range shape.n {
			record := newWorkflowRecord(shape.activities, shape.timers, shape.heartbeatSize)
			ms, err := NewMutableStateFromDB(shardContext, nil, log.NewNoopLogger(), tests.GlobalNamespaceEntry, record, 1)
			if err != nil {
				t.Fatal(err)
			}
			wfContext := NewContext(config,
				definition.NewWorkflowKey(tests.NamespaceID.String(), record.ExecutionInfo.WorkflowId, record.ExecutionState.RunId),
				chasm.WorkflowArchetypeID, log.NewNoopLogger(), log.NewNoopLogger(), metrics.NoopMetricsHandler,
				paginationLimiter, testhooks.TestHooks{})
			wfContext.MutableState = ms
			held = append(held, wfContext)
		}
		heap := int(liveHeap()-before) / shape.n
		charged := 0
		for _, wfContext := range held {
			charged += wfContext.ApproximateSize() // what the cache charges, see cacheItem.updateSize
		}
		charged /= shape.n
		runtime.KeepAlive(held)

		ratio := float64(heap) / float64(charged)
		t.Logf("%-30s %12d %12d %7.2fx", shape.name, charged, heap, ratio)
		if ratio > maxHeapPerChargedByte {
			failed = append(failed, fmt.Sprintf("%s: %.2fx", shape.name, ratio))
		}
	}
	if len(failed) > 0 {
		t.Errorf("entries retain more than %.0fx the heap ContextImpl.ApproximateSize charges for them: %v",
			maxHeapPerChargedByte, failed)
	}
}

// liveHeap returns the live heap bytes after two GC cycles, so that garbage from earlier work is
// collected and the metric reflects a completed mark.
func liveHeap() uint64 {
	runtime.GC() //nolint:revive // the measurement needs completed GC cycles
	runtime.GC() //nolint:revive // the measurement needs completed GC cycles
	sample := []runtimemetrics.Sample{{Name: "/gc/heap/live:bytes"}}
	runtimemetrics.Read(sample)
	return sample[0].Value.Uint64()
}

func newWorkflowRecord(activities, timers, heartbeatSize int) *persistencespb.WorkflowMutableState {
	now := timestamppb.New(time.Now())
	runID := uuid.NewString()
	record := &persistencespb.WorkflowMutableState{
		ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
			NamespaceId:      tests.NamespaceID.String(),
			WorkflowId:       "repro-" + uuid.NewString(),
			WorkflowTypeName: "repro-type",
			TaskQueue:        "repro-tq",
			StartTime:        now,
			LastUpdateTime:   now,
			ExecutionStats:   &persistencespb.ExecutionStats{},
			VersionHistories: versionhistory.NewVersionHistories(&historyspb.VersionHistory{}),
		},
		ExecutionState: &persistencespb.WorkflowExecutionState{
			RunId:           runID,
			CreateRequestId: uuid.NewString(),
			State:           enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			Status:          enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime:       now,
		},
		ActivityInfos: map[int64]*persistencespb.ActivityInfo{},
		TimerInfos:    map[string]*persistencespb.TimerInfo{},
		NextEventId:   int64(activities + timers + 10),
	}
	for i := range activities {
		id := int64(i + 5)
		ai := &persistencespb.ActivityInfo{
			ScheduledEventId:       id,
			ScheduledTime:          timestamppb.New(time.Now()),
			StartedEventId:         id + 1,
			StartedTime:            timestamppb.New(time.Now()),
			ActivityId:             fmt.Sprintf("activity-%d", i),
			ActivityType:           &commonpb.ActivityType{Name: "repro-activity"},
			RequestId:              uuid.NewString(),
			TaskQueue:              "repro-tq",
			ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
			StartToCloseTimeout:    durationpb.New(time.Minute),
			HeartbeatTimeout:       durationpb.New(10 * time.Second),
			RetryInitialInterval:   durationpb.New(time.Second),
			RetryMaximumInterval:   durationpb.New(time.Minute),
			Attempt:                1,
		}
		if heartbeatSize > 0 {
			ai.LastHeartbeatDetails = &commonpb.Payloads{Payloads: []*commonpb.Payload{{
				Metadata: map[string][]byte{"encoding": []byte("binary/plain")},
				Data:     bytes.Repeat([]byte("x"), heartbeatSize),
			}}}
		}
		record.ActivityInfos[id] = ai
	}
	for i := range timers {
		timerID := fmt.Sprintf("timer-%d", i)
		record.TimerInfos[timerID] = &persistencespb.TimerInfo{
			TimerId:        timerID,
			StartedEventId: int64(i + 5),
			ExpiryTime:     timestamppb.New(time.Now().Add(time.Hour)),
		}
	}
	return record
}
