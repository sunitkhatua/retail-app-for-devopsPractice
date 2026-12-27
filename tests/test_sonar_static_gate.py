"""Regression tests for the early SonarQube quality gate."""

import io
import os
import unittest

from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from scripts import sonar_static_gate as gate


class SonarStaticGateTests(unittest.TestCase):

    def test_passing_gate(self):
        result = gate.evaluate_gate({
            "status": "OK",
            "conditions": [
                {
                    "metricKey": "new_security_rating",
                    "status": "OK",
                }
            ],
        })

        self.assertEqual(result, [])

    def test_coverage_failure_deferred(self):
        result = gate.evaluate_gate({
            "status": "ERROR",
            "conditions": [
                {
                    "metricKey": "new_coverage",
                    "status": "ERROR",
                },
                {
                    "metricKey": "coverage",
                    "status": "WARN",
                },
            ],
        })

        self.assertEqual(
            result,
            ["new_coverage", "coverage"],
        )

    def test_security_and_reliability_failures_blocked(self):
        for metric in (
            "new_security_rating",
            "new_reliability_rating",
            "new_maintainability_rating",
        ):
            with self.subTest(metric=metric):
                with self.assertRaisesRegex(
                    RuntimeError,
                    "Static quality gate failed",
                ):
                    gate.evaluate_gate({
                        "status": "ERROR",
                        "conditions": [
                            {
                                "metricKey": metric,
                                "status": "ERROR",
                            }
                        ],
                    })

    def test_coverage_cannot_hide_security_failure(self):
        with self.assertRaisesRegex(
            RuntimeError,
            "new_security_rating",
        ):
            gate.evaluate_gate({
                "status": "ERROR",
                "conditions": [
                    {
                        "metricKey": "new_coverage",
                        "status": "ERROR",
                    },
                    {
                        "metricKey": "new_security_rating",
                        "status": "ERROR",
                    },
                ],
            })

    def test_invalid_quality_gate_response(self):
        for response in (
            {"status": "NONE"},
            {"status": "OK"},
            {
                "status": "ERROR",
                "conditions": [],
            },
            {
                "status": "ERROR",
                "conditions": [
                    {
                        "metricKey": "new_security_rating",
                        "status": "UNKNOWN",
                    }
                ],
            },
        ):
            with self.subTest(response=response):
                with self.assertRaises(RuntimeError):
                    gate.evaluate_gate(response)

    @patch.object(gate.http.client, "HTTPSConnection")
    def test_sonar_api_success(self, mock_connection):
        connection = mock_connection.return_value
        response = Mock(status=200)

        response.read.return_value = (
            b'{"task": {"status": "SUCCESS"}}'
        )

        connection.getresponse.return_value = response

        result = gate.sonar_api(
            "dummy-test-token",
            "ce/task",
            id="test-task",
        )

        self.assertEqual(
            result,
            {"task": {"status": "SUCCESS"}},
        )

        connection.request.assert_called_once_with(
            "GET",
            "/api/ce/task?id=test-task",
            headers={
                "Authorization": "Bearer dummy-test-token",
                "Accept": "application/json",
            },
        )

        connection.close.assert_called_once()

    @patch.object(gate.http.client, "HTTPSConnection")
    def test_sonar_api_http_failure(self, mock_connection):
        connection = mock_connection.return_value

        connection.getresponse.return_value = Mock(
            status=401
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "HTTP 401",
        ):
            gate.sonar_api(
                "dummy-test-token",
                "ce/task",
                id="test-task",
            )

        connection.close.assert_called_once()

    def test_read_analysis_metadata(self):
        with TemporaryDirectory() as directory:
            report = Path(directory) / "report-task.txt"

            report.write_text(
                f"projectKey={gate.PROJECT_KEY}\n"
                "ceTaskId=test-task\n",
                encoding="utf-8",
            )

            with patch.object(
                gate,
                "Path",
                return_value=report,
            ):
                self.assertEqual(
                    gate.read_task_id(),
                    "test-task",
                )

    def test_missing_analysis_metadata(self):
        with TemporaryDirectory() as directory:
            report = Path(directory) / "missing.txt"

            with patch.object(
                gate,
                "Path",
                return_value=report,
            ):
                with self.assertRaisesRegex(
                    RuntimeError,
                    "metadata not found",
                ):
                    gate.read_task_id()

    def test_invalid_analysis_metadata(self):
        with TemporaryDirectory() as directory:
            report = Path(directory) / "report-task.txt"

            for content in (
                "projectKey=wrong-project\nceTaskId=test-task\n",
                f"projectKey={gate.PROJECT_KEY}\n",
            ):
                with self.subTest(content=content):
                    report.write_text(
                        content,
                        encoding="utf-8",
                    )

                    with patch.object(
                        gate,
                        "Path",
                        return_value=report,
                    ):
                        with self.assertRaises(RuntimeError):
                            gate.read_task_id()

    @patch.object(gate.time, "sleep")
    @patch.object(gate, "sonar_api")
    def test_wait_for_successful_analysis(
        self,
        sonar_api,
        sleep,
    ):
        sonar_api.side_effect = [
            {"task": {"status": "PENDING"}},
            {"task": {"status": "IN_PROGRESS"}},
            {
                "task": {
                    "status": "SUCCESS",
                    "analysisId": "analysis-123",
                }
            },
        ]

        result = gate.wait_for_analysis(
            "dummy-test-token",
            "task-123",
        )

        self.assertEqual(result, "analysis-123")
        self.assertEqual(sleep.call_count, 2)

    @patch.object(gate, "sonar_api")
    def test_failed_analysis(self, sonar_api):
        for task in (
            {"status": "FAILED"},
            {"status": "CANCELED"},
            {"status": "SUCCESS"},
        ):
            with self.subTest(task=task):
                sonar_api.return_value = {
                    "task": task,
                }

                with self.assertRaises(RuntimeError):
                    gate.wait_for_analysis(
                        "dummy-test-token",
                        "task-123",
                    )

    @patch.object(
        gate.time,
        "monotonic",
        side_effect=[0, 301],
    )
    def test_analysis_timeout(self, monotonic):
        with self.assertRaisesRegex(
            RuntimeError,
            "Timed out",
        ):
            gate.wait_for_analysis(
                "dummy-test-token",
                "task-123",
            )

    def test_missing_sonar_token(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(
                RuntimeError,
                "SONAR_TOKEN is not configured",
            ):
                gate.main()

    @patch.object(gate, "sonar_api")
    @patch.object(gate, "wait_for_analysis")
    @patch.object(gate, "read_task_id")
    def test_main_success(
        self,
        read_task_id,
        wait_for_analysis,
        sonar_api,
    ):
        read_task_id.return_value = "task-123"
        wait_for_analysis.return_value = "analysis-123"

        sonar_api.return_value = {
            "projectStatus": {
                "status": "ERROR",
                "conditions": [
                    {
                        "metricKey": "new_coverage",
                        "status": "ERROR",
                    }
                ],
            }
        }

        output = io.StringIO()

        with patch.dict(
            os.environ,
            {"SONAR_TOKEN": "dummy-test-token"},
        ):
            with redirect_stdout(output):
                gate.main()

        self.assertIn(
            "Deferred until final coverage analysis",
            output.getvalue(),
        )

        self.assertIn(
            "EARLY STATIC QUALITY GATE PASSED",
            output.getvalue(),
        )


if __name__ == "__main__":
    unittest.main()
