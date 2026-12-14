"""Stage interrupted attempts with the real store and on-disk evidence."""

from uuid import uuid4

from agentmesh.runtimes.microvm import VM, MicroVMRuntime
from agentmesh.runtimes.vm_owner import Outcome


async def interrupted(
    runtime: MicroVMRuntime,
    *,
    launched: bool = True,
    evidence: str | Outcome | None = None,
    stopped: bool = False,
    released: bool = False,
    removed: bool = False,
) -> VM:
    vm = runtime.new(uuid4())
    row = vm.allocation.model_copy(
        update={
            "sandbox_id": vm.job.attempt if launched else None,
            "stopped": stopped,
            "released": released,
        }
    )
    await runtime.store.reserve(row)
    if not removed:
        vm.job.directory.mkdir()
    if isinstance(evidence, Outcome):
        evidence = evidence.receipt(vm.job.attempt)
    if evidence is not None:
        vm.job.receipt.write_text(evidence)
    [pending] = [item async for item in runtime.pending()]
    return pending
