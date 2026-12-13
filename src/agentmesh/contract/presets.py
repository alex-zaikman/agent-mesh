"""Build common conversation rules."""

from __future__ import annotations

from agentmesh.contract.conversation import Conversation, Kind, Role


def notification() -> Conversation:
    return Conversation(
        name="notification", start=Kind.NOTICE, rules={}, end=(Kind.NOTICE,)
    )


def request_reply() -> Conversation:
    return Conversation(
        name="request_reply",
        start=Kind.REQUEST,
        rules={Kind.REQUEST: {Role.RESPONDER: (Kind.RESULT,)}},
        end=(Kind.RESULT,),
    )


def review(max_revisions: int = 2) -> Conversation:
    return Conversation(
        name="review",
        start=Kind.REQUEST,
        rules={
            Kind.REQUEST: {Role.RESPONDER: (Kind.RESULT,)},
            Kind.RESULT: {Role.REQUESTER: (Kind.ACCEPT, Kind.REVISION)},
            Kind.REVISION: {Role.RESPONDER: (Kind.RESULT,)},
        },
        end=(Kind.ACCEPT,),
        limits={Kind.REVISION: max_revisions},
    )


def collaboration(max_questions: int = 2, max_updates: int = 3) -> Conversation:
    work: dict[Role, tuple[Kind, ...]] = {
        Role.RESPONDER: (Kind.QUESTION, Kind.UPDATE, Kind.RESULT)
    }
    return Conversation(
        name="collaboration",
        start=Kind.REQUEST,
        rules={
            Kind.REQUEST: work,
            Kind.UPDATE: work,
            Kind.ANSWER: work,
            Kind.QUESTION: {Role.REQUESTER: (Kind.ANSWER,)},
        },
        end=(Kind.RESULT,),
        limits={Kind.QUESTION: max_questions, Kind.UPDATE: max_updates},
    )
