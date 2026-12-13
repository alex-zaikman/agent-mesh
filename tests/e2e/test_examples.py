"""Run the shipped examples through their command-line entry points."""

from __future__ import annotations

from tests.toolkit.examples import run_example


class TestExamples:
    def test_request_reply_prints_the_workers_response(self) -> None:
        assert (
            run_example("request_reply.py", "--message", "hello mesh") == "HELLO MESH\n"
        )

    def test_clarification_uses_the_last_question_and_the_result_closes_work(
        self,
    ) -> None:
        assert run_example("conversation_rules.py").splitlines() == [
            "requester [request] Write a greeting.  |  replies = question, update, result",
            "worker [question] Who is it for?  |  replies = answer",
            "requester [answer] Ada  |  replies = update, result",
            "worker [result] Hello, Ada!  |  replies = none",
            "requester [thanks] blocked (closed)",
        ]
