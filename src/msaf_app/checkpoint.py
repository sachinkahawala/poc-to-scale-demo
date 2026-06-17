"""Checkpoint storage for the MSAF variant.

agent-framework-core ships in-memory and file-backed checkpoint storage; a
database-backed one is bring-your-own. This demo uses the file storage under
DEMO_DATA_DIR and leans on a property of the architecture: even if a worker's
checkpoints are lost (ephemeral disk on a scaled-to-zero container), a
redelivered task simply re-walks the graph from the start, and every node
with a recorded outcome short-circuits in the common execute loop. The
intent/outcome layer, not the checkpoint, is what guarantees effects fire
exactly once. See docs/LANGGRAPH_VS_MSAF.md.
"""

from __future__ import annotations

from agent_framework import FileCheckpointStorage

from common.config import data_dir


def make_checkpoint_storage() -> FileCheckpointStorage:
    path = data_dir() / "msaf-checkpoints"
    path.mkdir(parents=True, exist_ok=True)
    return FileCheckpointStorage(path)


async def latest_checkpoint_id(storage: FileCheckpointStorage, thread: str) -> str | None:
    checkpoints = await storage.list_checkpoints(workflow_name=thread)
    if not checkpoints:
        return None
    return max(checkpoints, key=lambda c: c.iteration_count).checkpoint_id
