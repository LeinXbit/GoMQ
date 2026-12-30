package broker

import "errors"

var (
	// ErrInvalidState indicates an operation is not allowed in the current broker state.
	ErrInvalidState = errors.New("invalid broker state")
	// ErrBrokerNotRunning indicates an operation requires a running broker.
	ErrBrokerNotRunning = errors.New("broker is not running")
	// ErrTopicExists indicates a topic with the same name already exists.
	ErrTopicExists = errors.New("topic already exists")
	// ErrTopicNotFound indicates the requested topic does not exist.
	ErrTopicNotFound = errors.New("topic not found")
	// ErrPartitionNotFound indicates the requested partition does not exist.
	ErrPartitionNotFound = errors.New("partition not found")
	// ErrInvalidPartition indicates an out-of-range or otherwise invalid partition ID.
	ErrInvalidPartition = errors.New("invalid partition")
	// ErrInvalidAckOffset indicates an ACK offset that is not currently valid.
	ErrInvalidAckOffset = errors.New("invalid ack offset")
	// ErrPartitionOwnedByOther indicates FETCH was sent by a non-owner session
	// while another active session owns the consumer partition.
	ErrPartitionOwnedByOther = errors.New("partition owned by another consumer")
	// ErrNotPartitionOwner indicates ACK or NACK was sent by a session that
	// does not own the consumer partition.
	ErrNotPartitionOwner = errors.New("not partition owner")
	// ErrInvalidNackMessage indicates a NACK error message exceeds the protocol limit.
	ErrInvalidNackMessage = errors.New("invalid nack error message")
	// ErrMessageTooLarge indicates the encoded storage record payload exceeds max_message_size.
	ErrMessageTooLarge = errors.New("message too large")
	// ErrStorageFailure indicates a partition WAL write, sync, or read failure.
	ErrStorageFailure = errors.New("storage failure")
)
