package executor

import (
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/mongo"

	utils "github.com/alibaba/MongoShake/v2/common"
)

// FatalReplayError marks deterministic, non-retryable replay failures such as
// unsupported target topology (mongos), target collection/type mismatches,
// cross-FCV recovery windows or unsupported oplog shapes.
//
// It deliberately does NOT implement mongo.ServerError so that legacy
// IgnoreError/errorIgnore code paths cannot swallow or downgrade it. Callers
// must check isFatalError before any ignore/defer/retry logic.
type FatalReplayError struct {
	msg string
}

func (e *FatalReplayError) Error() string { return e.msg }

func fatalReplayf(format string, args ...interface{}) error {
	return &FatalReplayError{msg: fmt.Sprintf(format, args...)}
}

func isFatalError(err error) bool {
	if err == nil {
		return false
	}
	var fe *FatalReplayError
	return errors.As(err, &fe)
}

// isWriteConcernError reports whether err carries a write-concern failure
// (WriteException/BulkWriteException WriteConcernError or a bare wc code).
// Such errors must never be swallowed by --skipFailure.
func isWriteConcernError(err error) bool {
	if err == nil {
		return false
	}
	if _, wcErr, ok := utils.InspectWriteError(err); ok && wcErr != nil {
		return true
	}
	var se mongo.ServerError
	if errors.As(err, &se) {
		// WriteConcernFailed(64), UnknownReplWriteConcern(79), WriteConcernTimeout(100)
		return se.HasErrorCode(64) || se.HasErrorCode(79) || se.HasErrorCode(100)
	}
	return false
}

// classifyTargetError converts deterministic permission/option/namespace errors
// from new write paths into FatalReplayError while leaving transient errors,
// duplicate keys and write-concern failures untouched for normal retry/classify.
func classifyTargetError(err error) error {
	if err == nil || isFatalError(err) {
		return err
	}
	// Structured write exceptions are not fatal as a whole (they may contain
	// duplicates or per-record validation failures), but an individual write
	// error with a deterministic permission/option/namespace code must still
	// fail loud even when the same response also carries a write-concern error.
	if writeErrors, _, ok := utils.InspectWriteError(err); ok {
		for _, we := range writeErrors {
			if isDeterministicMongoCode(we.Code) {
				return fatalReplayf("deterministic target error: %v", err)
			}
		}
		return err
	}
	if isWriteConcernError(err) {
		return err
	}
	if isDeterministicCommandError(err) {
		return fatalReplayf("deterministic target error: %v", err)
	}
	return err
}
