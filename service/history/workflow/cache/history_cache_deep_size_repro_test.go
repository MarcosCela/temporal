package cache

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// maxDeepSizePerChargedByte is how much larger than charged an entry's deep size may be before the test fails.
const maxDeepSizePerChargedByte = 2.0

// TestHistoryCacheDeepSizeRepro shows that with history.cacheSizeBasedLimit=true the history cache
// charges an entry much less than the memory the entry holds.
//
// It fills the real workflow cache with entries and compares, per entry:
//   - charged: the cache's own size (cacheImpl.Size()), which is what the byte limit is checked against
//   - deep size: the memory reachable from the entry, counted with reflection (see deepSizer)
//
// It fails if the deep size is more than 2x the charged size, and is skipped unless
// HISTORY_CACHE_SIZE_REPRO=1:
//
//	HISTORY_CACHE_SIZE_REPRO=1 go test -tags test_dep ./service/history/workflow/cache/ -run TestHistoryCacheDeepSizeRepro -v -count=1
func TestHistoryCacheDeepSizeRepro(t *testing.T) {
	if os.Getenv("HISTORY_CACHE_SIZE_REPRO") != "1" {
		t.Skip("expected to fail; set HISTORY_CACHE_SIZE_REPRO=1 to run")
	}
	controller := gomock.NewController(t)
	config := tests.NewDynamicConfig()
	config.HistoryCacheLimitSizeBased = true // what history.cacheSizeBasedLimit=true sets
	config.HistoryHostLevelCacheMaxSizeBytes = dynamicconfig.GetIntPropertyFn(1 << 30)
	mockShard := shard.NewTestContext(controller, &persistencespb.ShardInfo{ShardId: 1, RangeId: 1}, config)
	defer mockShard.StopForTest()
	registry := hsm.NewRegistry()
	require.NoError(t, workflow.RegisterStateMachine(registry))
	mockShard.SetStateMachineRegistry(registry)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("active").AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(gomock.Any(), gomock.Any()).Return("active").AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(true).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()

	shapes := []struct {
		name          string
		n             int // entries put in the cache
		activities    int
		timers        int
		heartbeatSize int // bytes of heartbeat details of each activity
	}{
		{name: "200 activities", n: 50, activities: 200},
		{name: "500 timers", n: 50, timers: 500},
		{name: "1 activity, 256 KiB heartbeat", n: 20, activities: 1, heartbeatSize: 256 << 10},
	}
	t.Logf("%-30s %12s %12s %8s", "shape", "charged B", "deep B", "deep/charged")
	var failed []string
	for _, shape := range shapes {
		mockShard.Resource.ExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, req *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
				state := newWorkflowRecord(req.WorkflowID, req.RunID, shape.activities, shape.timers, shape.heartbeatSize)
				return &persistence.GetWorkflowExecutionResponse{State: state, DBRecordVersion: 1}, nil
			}).Times(shape.n)

		// A fresh cache per shape, so Size() covers only this shape's entries.
		c := NewHostLevelCache(config, mockShard.GetLogger(), metrics.NoopMetricsHandler, testhooks.TestHooks{}).(*cacheImpl)
		var contexts []*workflow.ContextImpl
		for i := range shape.n {
			execution := &commonpb.WorkflowExecution{WorkflowId: fmt.Sprintf("repro-%d", i), RunId: uuid.NewString()}
			wfContext, release, err := c.GetOrCreateWorkflowExecution(
				context.Background(), mockShard, tests.NamespaceID, execution, locks.PriorityHigh)
			require.NoError(t, err)
			_, err = wfContext.LoadMutableState(context.Background(), mockShard)
			require.NoError(t, err)
			contexts = append(contexts, wfContext.(*workflow.ContextImpl))
			release(nil) // measures the entry and stores its size in the cache
		}
		charged := c.Size() / shape.n

		// Memory shared by all entries (shard, config, namespace, ...) is not part of an entry.
		sizer := newDeepSizer()
		for _, shared := range []any{mockShard, config, tests.GlobalNamespaceEntry, c.paginationLimiter, time.Local, time.UTC} {
			sizer.size(reflect.ValueOf(shared))
		}
		deep := 0
		for _, wfContext := range contexts {
			deep += int(sizer.size(reflect.ValueOf(wfContext)))
		}
		deep /= shape.n

		ratio := float64(deep) / float64(charged)
		t.Logf("%-30s %12d %12d %7.2fx", shape.name, charged, deep, ratio)
		if ratio > maxDeepSizePerChargedByte {
			failed = append(failed, fmt.Sprintf("%s: %.2fx", shape.name, ratio))
		}
		c.stop()
	}
	if len(failed) > 0 {
		t.Errorf("entries hold more than %.0fx the size the cache charges for them: %v", maxDeepSizePerChargedByte, failed)
	}
}

// deepSizer estimates the heap memory reachable from a value by walking it with reflection.
//
// It counts each allocation once (pointers, slice arrays, string data, map storage), rounded up to
// the Go allocator's size classes. Map storage is an estimate of the Go swiss map layout. Function
// values, channels and unsafe pointers are not followed. The unexported state that protobuf messages
// share between all messages of a type is skipped. Treat the result as a close estimate, not exact.
type deepSizer struct {
	seen map[seenKey]struct{}
}

type seenKey struct {
	addr uintptr
	typ  reflect.Type
}

func newDeepSizer() *deepSizer {
	return &deepSizer{seen: map[seenKey]struct{}{}}
}

// size returns the bytes reachable from v that were not counted by an earlier call.
// v itself must be a pointer, map, slice or string (its own inline size is not counted).
func (d *deepSizer) size(v reflect.Value) uintptr {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() || !d.first(v.Pointer(), v.Type()) {
			return 0
		}
		elem := v.Elem()
		return roundToSizeClass(elem.Type().Size()) + d.size(elem)
	case reflect.Interface:
		if v.IsNil() {
			return 0
		}
		elem := v.Elem()
		switch elem.Kind() {
		case reflect.Pointer, reflect.Map, reflect.Chan, reflect.Func, reflect.UnsafePointer:
			return d.size(elem) // stored directly in the interface
		}
		// Other values are boxed on the heap.
		return roundToSizeClass(elem.Type().Size()) + d.size(addressable(elem))
	case reflect.Struct:
		var total uintptr
		for i := range v.NumField() {
			if isSharedProtoState(v.Type().Field(i).Type) {
				continue
			}
			total += d.size(field(v, i))
		}
		return total
	case reflect.Array:
		var total uintptr
		for i := range v.Len() {
			total += d.size(v.Index(i))
		}
		return total
	case reflect.Slice:
		if v.IsNil() || v.Cap() == 0 || !d.first(v.Pointer(), v.Type()) {
			return 0
		}
		elemType := v.Type().Elem()
		total := roundToSizeClass(uintptr(v.Cap()) * elemType.Size())
		if !hasPointers(elemType) {
			return total
		}
		for i := range v.Len() {
			total += d.size(v.Index(i))
		}
		return total
	case reflect.String:
		data := unsafe.StringData(v.String())
		if v.Len() == 0 || !d.first(uintptr(unsafe.Pointer(data)), v.Type()) {
			return 0
		}
		return roundToSizeClass(uintptr(v.Len()))
	case reflect.Map:
		if v.IsNil() || !d.first(v.Pointer(), v.Type()) {
			return 0
		}
		total := estimateMapBytes(v.Len(), v.Type().Key().Size(), v.Type().Elem().Size())
		iter := v.MapRange()
		for iter.Next() {
			total += d.size(addressable(iter.Key())) + d.size(addressable(iter.Value()))
		}
		return total
	}
	return 0
}

func (d *deepSizer) first(addr uintptr, typ reflect.Type) bool {
	key := seenKey{addr, typ}
	if _, ok := d.seen[key]; ok {
		return false
	}
	d.seen[key] = struct{}{}
	return true
}

// field returns field i of v, including unexported fields. v must be addressable.
func field(v reflect.Value, i int) reflect.Value {
	f := v.Field(i)
	return reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem()
}

// addressable returns an addressable copy of v, which reflect needs to read unexported fields.
func addressable(v reflect.Value) reflect.Value {
	if v.CanAddr() {
		return v
	}
	c := reflect.New(v.Type()).Elem()
	c.Set(v)
	return c
}

// isSharedProtoState reports whether t is the per-message bookkeeping that protobuf-go embeds in each
// message and points at type-wide data shared by all messages.
func isSharedProtoState(t reflect.Type) bool {
	return t.Name() == "MessageState" && t.PkgPath() == "google.golang.org/protobuf/internal/impl"
}

func hasPointers(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128:
		return false
	case reflect.Array:
		return t.Len() > 0 && hasPointers(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if hasPointers(t.Field(i).Type) {
				return true
			}
		}
		return false
	}
	return true
}

// estimateMapBytes approximates the storage of a Go swiss map: groups of 8 slots plus an 8-byte
// control word each, at most 7/8 full, with a power-of-two number of groups.
func estimateMapBytes(entries int, keySize, elemSize uintptr) uintptr {
	const header = 48
	if entries == 0 {
		return header
	}
	slot := (keySize + elemSize + 7) &^ 7
	slots := 8
	for slots*7/8 < entries {
		slots *= 2
	}
	groups := uintptr(slots / 8)
	return header + roundToSizeClass(groups*(8+8*slot))
}

// goSizeClasses are the Go allocator's small-object size classes.
var goSizeClasses = []uintptr{
	8, 16, 24, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224, 240, 256, 288, 320, 352, 384, 416,
	448, 480, 512, 576, 640, 704, 768, 896, 1024, 1152, 1280, 1408, 1536, 1792, 2048, 2304, 2688, 3072, 3200,
	3456, 4096, 4864, 5376, 6144, 6528, 6784, 6912, 8192, 9472, 9728, 10240, 10880, 12288, 13568, 14336, 16384,
	18432, 19072, 20480, 21760, 24576, 27264, 28672, 32768,
}

func roundToSizeClass(n uintptr) uintptr {
	if n == 0 {
		return 0
	}
	for _, class := range goSizeClasses {
		if n <= class {
			return class
		}
	}
	const page = 8192
	return (n + page - 1) &^ (page - 1)
}

func newWorkflowRecord(workflowID, runID string, activities, timers, heartbeatSize int) *persistencespb.WorkflowMutableState {
	now := timestamppb.New(time.Now())
	record := &persistencespb.WorkflowMutableState{
		ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
			NamespaceId:      tests.NamespaceID.String(),
			WorkflowId:       workflowID,
			WorkflowTypeName: "repro-type",
			TaskQueue:        "repro-tq",
			StartTime:        now,
			LastUpdateTime:   now,
			ExecutionStats:   &persistencespb.ExecutionStats{},
			VersionHistories: versionhistory.NewVersionHistories(&historyspb.VersionHistory{
				Items: []*historyspb.VersionHistoryItem{{EventId: int64(activities + timers + 9), Version: tests.GlobalNamespaceEntry.FailoverVersion(workflowID)}},
			}),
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
