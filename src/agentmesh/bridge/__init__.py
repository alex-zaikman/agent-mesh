"""The agent side of the link to its sidecar.

The client, the stdio MCP shim, and the transports under them (Unix socket,
vsock). This code runs inside the agent sandbox, so it is untrusted: it holds
no credentials and never reaches the bus directly.
"""

from agentmesh.contract.conversation import CustomKind as CustomKind
from agentmesh.contract.conversation import Kind as Kind
from agentmesh.contract.conversation import MessageKind as MessageKind
from agentmesh.contract.conversation import Status as Status
from agentmesh.contract.protocol import Reason as Reason
from agentmesh.contract.protocol import Refused as Refused
from agentmesh.contract.protocol import SendReceipt as SendReceipt
from agentmesh.contract.trace import MessageRef as MessageRef
from agentmesh.logs.context import correlation as correlation
from agentmesh.logs.context import current_correlation_id as current_correlation_id
from agentmesh.logs.context import current_delivery as current_delivery
