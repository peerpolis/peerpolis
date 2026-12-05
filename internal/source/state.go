package source

import pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"

func protoState(state string) pbv1.DebridSourceState {
	switch state {
	case stateQueued:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_QUEUED
	case stateFetching:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_FETCHING
	case stateVerified:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_VERIFIED
	case stateSeeding:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_SEEDING
	case stateExpired:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_EXPIRED
	case stateFailed:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_FAILED
	case stateCancelled:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_CANCELLED
	case stateRejected:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_REJECTED
	default:
		return pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED
	}
}

func isTerminalState(state string) bool {
	switch state {
	case stateExpired, stateFailed, stateCancelled, stateRejected:
		return true
	default:
		return false
	}
}

// sanitizeReason narrows client-supplied failure reasons to the public
// category vocabulary so a buggy/malicious local client cannot smuggle provider
// detail to a remote requester.
func sanitizeReason(reason string) string {
	switch reason {
	case errUnauthorized, errPolicyDenied, errQuotaExceeded, errBudgetExhausted,
		errInvalidHash, errInvalidMetainfo, errFileTooLarge, errQueueFull,
		errOwnerOffline, errProviderUnavail, errProviderRateLimit, errProviderNoCache,
		errTimeout, errCancelled, errInternal,
		errMetaInfoUnavailable, errUnverified, errInterrupted,
		errAlreadyTerminal, errNotCancellable, errUnsupported:
		return reason
	default:
		return errInternal
	}
}
