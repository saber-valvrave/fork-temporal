package backoff

import (
	"math/rand"
)

const fullCoefficient float64 = 1

// FullJitter return random number from 0 to input, inclusive, exclusive
func FullJitter[T ~int64 | ~int | ~int32 | ~float64 | ~float32](input T) T {
	return T(rand.Float64() * float64(input))
}

// Jitter 返回一个从 (1-coefficient)*input 到 (1+coefficient)*input 的随机数，左闭右开区间。
// Jitter 会根据给定的 coefficient 系数对输入值应用随机抖动。
// coefficient 应该在 0 到 1 之间，0 表示无抖动，1 表示最大可达 100% 的抖动。
// 该函数返回与输入类型相同的值，随机分布在 [input * (1 - coefficient), input * (1 + coefficient)] 区间内。
// 如果 coefficient 超出有效范围会 panic。
func Jitter[T ~int64 | ~int | ~int32 | ~float64 | ~float32](input T, coefficient float64) T {
	validateCoefficient(coefficient)

	if coefficient == 0 {
		return input
	}

	base := float64(input) * (1 - coefficient)
	addon := rand.Float64() * 2 * (float64(input) - base)
	return T(base + addon)
}

func validateCoefficient(coefficient float64) {
	if coefficient < 0 || coefficient > 1 {
		panic("coefficient cannot be < 0 or > 1")
	}
}
