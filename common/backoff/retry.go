package backoff

import (
	"context"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/clock"
)

const (
	throttleRetryInitialInterval    = time.Second
	throttleRetryMaxInterval        = 10 * time.Second
	throttleRetryExpirationInterval = NoInterval
)

var (
	throttleRetryPolicy = NewExponentialRetryPolicy(throttleRetryInitialInterval).
		WithMaximumInterval(throttleRetryMaxInterval).
		WithExpirationInterval(throttleRetryExpirationInterval)
)

// Operation 定义了一个执行操作并可能返回错误的函数。
// 该接口用于重试机制中，操作失败时会根据指定的策略进行重试。
type (
	// Operation 需要重试的操作，返回 error。
	Operation func() error

	// OperationCtx 与 Operation 类似，但支持 context，用于可重试的函数。
	OperationCtx func(context.Context) error

	// IsRetryable 用于判断某个错误是否可重试的处理器。
	IsRetryable func(error) bool
)

// ThrottleRetry 是资源感知版本的 Retry。
// 当遇到资源耗尽错误时，将使用不同的限流重试策略进行重试，而不是指定的策略。
func ThrottleRetry(operation Operation, policy RetryPolicy, isRetryable IsRetryable) error {
	ctxOp := func(context.Context) error { return operation() }
	return ThrottleRetryContext(context.Background(), ctxOp, policy, isRetryable)
}

// ThrottleRetryContext 是支持 context 和资源感知的重试版本。
// 无论 IsRetryable 如何设置，context 的超时或取消错误都不会被重试。
// 资源耗尽错误将使用不同的限流重试策略进行重试，而不是指定的策略。
// TODO: 允许自定义限流重试策略以及哪些错误被归类为限流错误。
func ThrottleRetryContext(
	ctx context.Context,
	operation OperationCtx,
	policy RetryPolicy,
	isRetryable IsRetryable,
) error {
	var err error
	var next time.Duration

	if isRetryable == nil {
		isRetryable = func(error) bool { return true }
	}

	deadline, hasDeadline := ctx.Deadline()

	timeSrc := clock.NewRealTimeSource()
	r := NewRetrier(policy, timeSrc)
	t := NewRetrier(throttleRetryPolicy, timeSrc)
	for ctx.Err() == nil {
		if err = operation(ctx); err == nil {
			return nil
		}

		if next = r.NextBackOff(err); next == done {
			return err
		}

		if err == ctx.Err() || !isRetryable(err) {
			return err
		}

		if _, ok := err.(*serviceerror.ResourceExhausted); ok {
			next = max(next, t.NextBackOff(err))
		}

		if hasDeadline && timeSrc.Now().Add(next).After(deadline) {
			break
		}

		timer := time.NewTimer(next)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}
	// always return the last error we got from operation, even if it is not useful
	// this retry utility does not have enough information to do any filtering/mapping
	if err != nil {
		return err
	}
	return ctx.Err()
}

// IgnoreErrors 可用作 Retry 函数的 IsRetryable 处理器，用于将某些错误排除在重试列表之外
func IgnoreErrors(errorsToExclude []error) func(error) bool {
	return func(err error) bool {
		for _, errorToExclude := range errorsToExclude {
			if err == errorToExclude {
				return false
			}
		}

		return true
	}
}
