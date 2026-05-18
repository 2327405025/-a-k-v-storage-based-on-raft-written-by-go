package config

import "time"

// 与 C++ 版 config.h 对齐的超时参数（单位：毫秒）
const (
	Debug                      = false
	DebugMul                   = 1
	HeartbeatTimeout           = 25 * DebugMul
	ApplyInterval              = 10 * DebugMul
	MinRandomizedElectionTime  = 300 * DebugMul
	MaxRandomizedElectionTime  = 500 * DebugMul
	ConsensusTimeout           = 500 * DebugMul
	StartupWaitSeconds         = 6
)

func HeartbeatDuration() time.Duration {
	return time.Duration(HeartbeatTimeout) * time.Millisecond
}

func ApplyDuration() time.Duration {
	return time.Duration(ApplyInterval) * time.Millisecond
}

func ConsensusDuration() time.Duration {
	return time.Duration(ConsensusTimeout) * time.Millisecond
}

func MinElectionDuration() time.Duration {
	return time.Duration(MinRandomizedElectionTime) * time.Millisecond
}

func MaxElectionDuration() time.Duration {
	return time.Duration(MaxRandomizedElectionTime) * time.Millisecond
}
