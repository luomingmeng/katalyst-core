package bulkhead

import (
	"errors"

	bulkheadutils "github.com/kubewharf/katalyst-core/pkg/agent/qrm-plugins/cpu/dynamicpolicy/bulkhead/utils"
)

// Allocate failure codes exposed at the bulkhead boundary. They are a bounded
// enum so a failure can be grouped and alerted on regardless of how long the
// wrapped error text is: the raw message is exported as "error_message", which
// the metrics layer truncates, so it cannot serve as a grouping key.
//
// The topology-engine classification itself lives in bulkhead/utils so this
// package never imports the topology internals directly.
const (
	AllocateFailureCodeNone             = bulkheadutils.TopologyFailureCodeNone
	AllocateFailureCodeDeadlineExceeded = bulkheadutils.TopologyFailureCodeDeadlineExceeded
	AllocateFailureCodeReplanExceeded   = bulkheadutils.TopologyFailureCodeReplanExceeded
	AllocateFailureCodeWriteExceeded    = bulkheadutils.TopologyFailureCodeWriteExceeded
	AllocateFailureCodePlanStale        = bulkheadutils.TopologyFailureCodePlanStale
	AllocateFailureCodeTopologyDeferred = "topology_deferred"
	AllocateFailureCodeOther            = bulkheadutils.TopologyFailureCodeOther
)

// ClassifyAllocateFailure maps a bulkhead-originated error to a stable code plus
// a bounded detail string holding only mechanism numbers.
func ClassifyAllocateFailure(err error) (string, string) {
	if err == nil {
		return AllocateFailureCodeNone, ""
	}
	if errors.Is(err, ErrTopologyDeferred) {
		return AllocateFailureCodeTopologyDeferred, ""
	}
	return bulkheadutils.ClassifyTopologyFailure(err)
}
