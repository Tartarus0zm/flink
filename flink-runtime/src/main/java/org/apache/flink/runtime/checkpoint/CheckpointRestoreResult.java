package org.apache.flink.runtime.checkpoint;

/**
 * The result of restoring job from checkpoint.
 */
public enum CheckpointRestoreResult {
	RESTORE_SUCCESS,
	NO_CHECKPOINT_TO_RESTORE,
	NO_NEED_TO_RESTORE,
}
