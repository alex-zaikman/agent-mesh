"""The agent side of the link to its sidecar.

The client, the stdio MCP shim, and the transports under them (Unix socket,
vsock). This code runs inside the agent sandbox, so it is untrusted: it holds
no credentials and never reaches the bus directly.
"""

from tachles.contract.conversation import CustomKind as CustomKind
from tachles.contract.conversation import Kind as Kind
from tachles.contract.conversation import MessageKind as MessageKind
from tachles.contract.conversation import Status as Status
from tachles.contract.protocol import Reason as Reason
from tachles.contract.protocol import Refused as Refused
from tachles.contract.protocol import SendReceipt as SendReceipt
from tachles.contract.trace import MessageRef as MessageRef
from tachles.logs.context import current_delivery as current_delivery
from tachles.logs.context import current_trace_id as current_trace_id
